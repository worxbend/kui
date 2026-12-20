package kui.gateway.application.capability

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Clock, Deferred, Outcome, Poll, Ref, Resource}
import cats.effect.std.{Random, Semaphore, Supervisor}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.contracts.capability.{CapabilityKey, ClusterCapability, ReasonCode}
import kui.contracts.health.ReadinessReport
import kui.gateway.application.client.{CallContext, ServiceClient, ServiceClients}
import kui.http.health.HealthEndpoints
import kui.http.upstream.UpstreamClient
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{CorrelationId, ServiceId}
import kui.security.Principal

/** Forces one service to be re-checked right now. */
trait Trigger[F[_]] {

  /** Polls the service and returns once the registry has been updated, so a UI that awaits this and then
    * reads the state cannot read a stale one.
    */
  def probe(service: ServiceId): F[Unit]
}

/** One fiber per configured service, each asking "are you ready, and what can you do?" every interval.
  *
  * This is how the registry learns the truth by itself. Nobody has to press refresh and nobody has to report
  * an outage: a service that dies is noticed within one interval, and a service that recovers is noticed on
  * the next successful poll.
  */
object ReadinessPoller {

  /** No poll may take longer than this, whatever the interval is.
    *
    * A readiness check that has not answered in five seconds has answered: the service is not healthy.
    * Waiting the full interval instead would mean a hung service was reported one interval late, and the
    * fiber would spend its whole life inside a call that is never coming back.
    */
  val MaxPollTimeout: FiniteDuration = 5.seconds

  /** At most one warning per service per minute.
    *
    * A service that is down fails every poll. At one line per failure and a ten-second interval that is 360
    * identical lines an hour per service, which buries every other line in the log — the classic way an
    * incident makes its own diagnosis harder.
    */
  val WarnEvery: FiniteDuration = 1.minute

  /** No telemetry parameter, deliberately. Every readiness call goes out through the same `ServiceClient` as
    * any other call, so OBS-002's `kui.upstream.duration` already records it with `upstream = <serviceId>`. A
    * poller-specific metric would measure the same calls a second time under a second name, and an operator
    * comparing the two would find them disagreeing at the edges.
    */
  def resource[F[_]: Async](
      clients: ServiceClients[F],
      signals: CapabilitySignals[F],
      interval: FiniteDuration,
      logger: StructuredLogger[F]
  ): Resource[F, Trigger[F]] =
    for {
      supervisor <- Supervisor[F](await = false)
      random <- Resource.eval(Random.scalaUtilRandom[F])
      pollers <- Resource.eval(clients.all.traverse(pollerFor(_, signals, interval, logger)))
      byService = pollers.map(poller => poller.service -> poller).toMap
      _ <- Resource.eval(pollers.traverse_(poller => start(poller, supervisor, random, interval)))
    } yield new Trigger[F] {
      // A probe for a service this deployment does not have is not an error. The registry answers
      // `NotConfigured` for it either way, and making the retry button throw would be worse than making
      // it do nothing.
      def probe(service: ServiceId): F[Unit] =
        byService.get(service).traverse_(_.pollNow)
    }

  private def start[F[_]: Async](
      poller: ServicePoller[F],
      supervisor: Supervisor[F],
      random: Random[F],
      interval: FiniteDuration
  ): F[Unit] = {
    val effectiveInterval = if interval > Duration.Zero then interval else Duration.Zero
    val jitterBoundMillis = effectiveInterval.toMillis
    val initialDelay: F[Unit] =
      if jitterBoundMillis <= 0L then Async[F].unit
      else
        random
          .betweenLong(0L, jitterBoundMillis)
          .flatMap(offset =>
            Async[F].sleep(FiniteDuration(offset, java.util.concurrent.TimeUnit.MILLISECONDS))
          )

    supervisor
      .supervise(
        // Jitter. Eleven services polled on the same tick means eleven simultaneous requests every ten
        // seconds forever, which is a self-inflicted load spike with a period; spreading the first poll
        // across the interval turns it into a steady trickle.
        initialDelay *> poller.loop(effectiveInterval)
      )
      .void
  }

  private def pollerFor[F[_]: Async](
      client: ServiceClient[F],
      signals: CapabilitySignals[F],
      interval: FiniteDuration,
      logger: StructuredLogger[F]
  ): F[ServicePoller[F]] =
    for {
      window <- Ref.of[F, LatencyWindow](LatencyWindow.empty())
      lastWarn <- Ref.of[F, Option[FiniteDuration]](None)
      inFlight <- Semaphore[F](1)
      queued <- Ref.of[F, Option[Deferred[F, ProbeResult]]](None)
    } yield new ServicePoller[F](client, signals, interval, logger, window, lastWarn, inFlight, queued)

  /** What a probe that others joined ended with: the poll's outcome, or `None` when the probe that would have
    * run it was cancelled first and the callers who joined it have to ask again.
    */
  private type ProbeResult = Option[Either[Throwable, Unit]]

  /** Turns a failed poll into the reason code the user will read.
    *
    * The mapping is by error case rather than by HTTP status because the two are not the same question: a
    * timeout and a refused connection are both "unreachable" on the wire and mean different things to whoever
    * has to fix it.
    */
  def reasonOf(error: KuiError): ReasonCode =
    error match {
      case other if other.code == ErrorCode.Unsupported => ReasonCode.NotConfigured
      case other => CapabilitySignals.reasonOf(other)
    }

  /** The gateway polls on nobody's behalf, so the call carries the anonymous principal. The health and
    * capability endpoints are unauthenticated by design, so there is nothing to sign.
    */
  private def pollContext(correlationId: CorrelationId): CallContext =
    CallContext(Principal.Anonymous, correlationId, None)

  final private class ServicePoller[F[_]: Async](
      client: ServiceClient[F],
      signals: CapabilitySignals[F],
      interval: FiniteDuration,
      logger: StructuredLogger[F],
      window: Ref[F, LatencyWindow],
      lastWarn: Ref[F, Option[FiniteDuration]],
      inFlight: Semaphore[F],
      queued: Ref[F, Option[Deferred[F, ProbeResult]]]
  ) {

    val service: ServiceId = client.service

    /** The scheduled loop. A tick that finds a poll already running skips rather than queueing, so a service
      * slower than the interval is polled once at a time instead of accumulating a backlog of calls that will
      * all time out together.
      */
    def loop(every: FiniteDuration): F[Unit] = {
      val sleepFor = if every > Duration.Zero then every else Duration.Zero
      (pollIfFree.recoverWith { case NonFatal(_) => Async[F].unit } *> Async[F].sleep(sleepFor)).foreverM
    }

    /** Waits for any poll in flight, then polls. Used by `probeNow`, whose caller is a person who just
      * pressed a button and is entitled to a fresh answer rather than a skipped tick.
      *
      * ==Callers who arrive together share one poll==
      *
      * "A fresh answer" means a poll that *started after the caller asked*, and that is all it means. So
      * every caller who arrives while a poll is in flight joins one queued probe, which runs as soon as the
      * permit is free and answers all of them; it stops admitting callers the moment it starts, so a caller
      * arriving after that queues the next one and is never handed a poll that began before it asked.
      *
      * Without this, each press queued a poll of its own behind the last, so a hundred concurrent presses —
      * or one script — meant a hundred sequential round trips to the upstream, each holding every later
      * caller's request open. With it, any number of concurrent presses cost at most the poll in flight plus
      * one more.
      */
    def pollNow: F[Unit] =
      Async[F]
        .uncancelable { pollCancel =>
          Deferred[F, ProbeResult].flatMap { mine =>
            queued
              .modify {
                case Some(waiting) => (Some(waiting), Left(waiting))
                case None => (Some(mine), Right(mine))
              }
              .flatMap {
                case Left(waiting) => pollCancel(waiting.get)
                case Right(owned) => lead(owned, pollCancel).as(Some(Right(())): ProbeResult)
              }
          }
        }
        .flatMap {
          case Some(result) => Async[F].fromEither(result)
          case None => pollNow
        }

    /** Runs the queued probe: waits for the poll in flight, closes the queue, polls, and hands every caller
      * who joined the same outcome. The queue is closed again on every exit, so a cancelled or failed probe
      * can never leave later callers waiting on a result that is not coming.
      */
    private def lead(mine: Deferred[F, ProbeResult], pollCancel: Poll[F]): F[Unit] =
      pollCancel(inFlight.permit.use(_ => close(mine) *> poll))
        .guaranteeCase { outcome =>
          val result: ProbeResult = outcome match {
            case Outcome.Succeeded(_) => Some(Right(()))
            case Outcome.Errored(error) => Some(Left(error))
            case Outcome.Canceled() => None
          }
          close(mine) *> mine.complete(result).void
        }

    /** Stops `probe` admitting callers, if it is still the one that is admitting them. */
    private def close(probe: Deferred[F, ProbeResult]): F[Unit] =
      queued.update {
        case Some(current) if current eq probe => None
        case other => other
      }

    private def pollIfFree: F[Unit] =
      inFlight.tryPermit.use {
        case true => poll
        case false => Async[F].unit
      }

    private val budget: FiniteDuration = interval.max(Duration.Zero).min(MaxPollTimeout)

    private def poll: F[Unit] =
      for {
        correlationId <- kui.observability.Correlation.newRandom[F]
        context = pollContext(correlationId)
        startedAt <- Clock[F].monotonic
        readiness <- timed(client.callPublic(HealthEndpoints.ready, ())(context))
        endedAt <- Clock[F].monotonic
        // Record duration only for responses that actually arrived; recording timeout or transport-failure
        // durations into the sliding p95 window keeps a recovered service falsely Degraded for minutes.
        latency <-
          if readiness.isRight then window.updateAndGet(_.record(endedAt - startedAt)).map(_.p95)
          else window.get.map(_.p95)
        // Skip /capabilities when /health/ready already failed: calling it would double the failure budget
        // past MaxPollTimeout and burn an extra consecutive failure on the upstream's circuit breaker.
        capabilities <- readiness match {
          case Right(_) => timed(client.callPublic(HealthEndpoints.capabilities, ())(context))
          case Left(error) => Async[F].pure(Left(error))
        }
        _ <- apply(readiness, capabilities, latency)
        _ <- warnOnFailure(readiness, capabilities)
      } yield ()

    /** Every poll has its own deadline, and a poll that misses it is a failure rather than a hang. */
    private def timed[A](call: F[Either[KuiError, A]]): F[Either[KuiError, A]] =
      call
        .timeoutTo(
          budget,
          Async[F]
            .pure(Left(InfrastructureError.Timeout(service.value, budget.toMillis)): Either[KuiError, A])
        )
        // A poll must never take the poller down with it. An exception here would kill the fiber and the
        // service would stay at whatever state it was last reported as, for ever, with nothing saying so.
        .handleError(error =>
          Left(
            InfrastructureError.Unreachable(service.value, UpstreamClient.safeFailureCause(error))
          )
        )

    /** Folds the two answers into the inputs.
      *
      * Readiness wins over the capability report: a service that says it is not ready must not receive
      * traffic, whatever else it claims about itself. When readiness succeeds but the capability call fails,
      * the previous capability payload is kept rather than cleared — losing it would turn a momentary blip
      * into "this service can do nothing", which is a much stronger claim than the evidence supports.
      */
    private def apply(
        readiness: Either[KuiError, ReadinessReport],
        capabilities: Either[KuiError, kui.contracts.capability.ServiceCapabilities],
        latency: Option[FiniteDuration]
    ): F[Unit] =
      signals.updateBatch { (current, now) =>
        val signal = readiness match {
          case Left(error) => ReadinessSignal.NotReady(reasonOf(error), error.message, now)
          case Right(report) if !report.ready =>
            ReadinessSignal.NotReady(ReasonCode.UpstreamUnavailable, notReadyMessage(report), now)
          case Right(_) => ReadinessSignal.Ready
        }

        val serviceKey = CapabilityKey(service, None)
        val serviceUpdate: (CapabilityKey, CapabilityInputs => CapabilityInputs) =
          serviceKey -> { inputs =>
            inputs.copy(
              readiness = Some(signal),
              serviceReport = capabilities.toOption
                .map(reported => summarise(reported))
                .orElse(inputs.serviceReport),
              p95 = latency
            )
          }

        // Whether or not the capability call answered, the readiness verdict reaches every cluster key
        // this service has: a service that cannot answer cannot vouch for any of its clusters, and a
        // sidebar showing three healthy clusters belonging to a service that is not there is a lie.
        val clusterUpdates = capabilities.toOption match {
          case Some(reported) => perCluster(current, reported, signal, latency)
          case None => carryReadiness(current, signal, latency)
        }

        serviceUpdate :: clusterUpdates
      }

    /** What the service says about itself, as opposed to about its clusters.
      *
      * **It no longer takes the worst of the clusters, and that is a behaviour change.** The M0 version
      * folded every cluster into one verdict and reported `unavailable` if any single one was; combined with
      * the capability fold, one unreachable Kafka cluster dimmed the cluster feature for every user of every
      * other cluster - the exact failure DEVPLAN D4 forbids and the reason ADR-039 §6 is worded the way it
      * is. The service's own status now comes from its readiness and its circuit; each cluster's status lives
      * on that cluster's key.
      *
      * `configured` still reflects whether the service has any cluster at all, because a service with none
      * genuinely has nothing cluster-scoped to offer, and `features` is the union: a feature any cluster
      * supports is a feature the service can perform.
      */
    private def summarise(
        reported: kui.contracts.capability.ServiceCapabilities
    ): ClusterCapability =
      ClusterCapability(
        // A service that reports no clusters at all is still configured *as a service*: the M0 rule, kept.
        // A KUI nobody has configured a cluster in has a perfectly working cluster service, and reporting
        // it as not configured would grey the feature out on a deployment where nothing is wrong.
        configured = reported.clusters.isEmpty || reported.clusters.values.exists(_.configured),
        features = reported.clusters.values.toList.flatMap(_.features).distinct.sorted,
        status = CapabilityFold.Status.Available
      )

    /** One key per cluster the service reported, and a retirement for every cluster it stopped reporting.
      *
      * A service that cannot answer cannot vouch for any of its clusters, so its readiness signal is written
      * to every cluster key as well: the alternative is a sidebar showing three healthy clusters belonging to
      * a service that is not there. Newly discovered cluster keys also inherit the service key's current
      * circuit state atomically inside `CapabilitySignals.updateBatch`.
      */
    private def perCluster(
        current: Map[CapabilityKey, CapabilityInputs],
        reported: kui.contracts.capability.ServiceCapabilities,
        signal: ReadinessSignal,
        latency: Option[FiniteDuration]
    ): List[(CapabilityKey, CapabilityInputs => CapabilityInputs)] = {
      val updates = List.newBuilder[(CapabilityKey, CapabilityInputs => CapabilityInputs)]
      val liveIds = reported.clusters.keySet

      reported.clusters.foreach { case (id, capability) =>
        val key = CapabilityKey(service, Some(id))
        updates += key -> (_.copy(readiness = Some(signal), serviceReport = Some(capability), p95 = latency))
      }

      // Anything this service used to report and no longer does. Reported as not configured rather than
      // dropped: ADR-032 is explicit that "not configured" is not a failure, and the switcher greys such
      // a cluster with no error styling instead of leaving it looking broken for ever.
      val retiredReport = Some(
        ClusterCapability(configured = false, Nil, CapabilityFold.Status.NotConfigured)
      )
      current.keysIterator.foreach { key =>
        if key.service == service then
          key.cluster match {
            case Some(id) if !liveIds.contains(id) =>
              updates += key -> (_.copy(serviceReport = retiredReport))
            case _ => ()
          }
      }

      updates.result()
    }

    /** The readiness verdict, onto every cluster key already known, leaving each one's last payload alone.
      *
      * Keeping the payload is the existing rule applied per key: losing it would turn a momentary blip into
      * "this service can do nothing for any cluster", which is a much stronger claim than the evidence
      * supports.
      */
    private def carryReadiness(
        current: Map[CapabilityKey, CapabilityInputs],
        signal: ReadinessSignal,
        latency: Option[FiniteDuration]
    ): List[(CapabilityKey, CapabilityInputs => CapabilityInputs)] = {
      val updates = List.newBuilder[(CapabilityKey, CapabilityInputs => CapabilityInputs)]
      current.keysIterator.foreach { key =>
        if key.service == service && key.cluster.isDefined then
          updates += key -> (_.copy(readiness = Some(signal), p95 = latency))
      }
      updates.result()
    }

    private def notReadyMessage(report: ReadinessReport): String = {
      val failed = report.checks.filterNot(_.healthy).map(_.name)
      if failed.isEmpty then "the service reports itself not ready"
      else s"the service reports these checks failing: ${failed.mkString(", ")}"
    }

    private def warnOnFailure(
        readiness: Either[KuiError, ?],
        capabilities: Either[KuiError, ?]
    ): F[Unit] =
      readiness.left.toOption.orElse(capabilities.left.toOption).traverse_(rateLimitedWarn)

    private def rateLimitedWarn(error: KuiError): F[Unit] =
      Clock[F].monotonic.flatMap { now =>
        lastWarn
          .modify {
            case Some(at) if now - at < WarnEvery => (Some(at), false)
            case _ => (Some(now), true)
          }
          .flatMap {
            case false => Async[F].unit
            case true =>
              Async[F]
                .defer(
                  logger.warn(
                    Map(
                      kui.observability.MetricNames.Attr.Service -> service.value,
                      kui.observability.MetricNames.Attr.Reason -> error.code.wire
                    )
                  )(s"the readiness poll of ${service.value} failed: ${error.message}")
                )
                .recover { case NonFatal(_) => () }
          }
      }
  }
}
