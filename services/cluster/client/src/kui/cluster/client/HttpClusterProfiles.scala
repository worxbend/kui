package kui.cluster.client

import java.time.Instant
import java.util.Locale
import java.util.concurrent.CancellationException

import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Clock, Outcome, Poll, Ref, Resource}
import cats.effect.std.Semaphore
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.{Counter, Meter, UpDownCounter}
import org.typelevel.otel4s.{Attribute, Attributes}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.model.{StatusCode, Uri}
import sttp.tapir.client.sttp4.SttpClientInterpreter

import kui.cluster.contract.dto.{ClusterProfileDto, ClustersResponse, ProfileResult}
import kui.cluster.contract.{ClusterEndpoints, ProfileEndpoints}
import kui.contracts.ErrorEnvelope.given
import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.http.sse.SseWire
import kui.http.upstream.UpstreamClient
import kui.kernel.error.{ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, UserName}
import kui.observability.{MetricNames, Telemetry, UpstreamInstrumentation}
import kui.security.{PrincipalClaims, PrincipalCodec, PrincipalKind, RequestDigest, SignedPrincipal}

/** The HTTP implementation of [[ClusterProfiles]]: the one consumer of the cluster service's profile contract
  * (ADR-046).
  *
  * ==The five behaviours, and why each is here==
  *
  *   1. **On start** it fetches the cluster list and each profile. A total failure is *not* fatal: the
  *      resource still becomes available, with no profiles and a recorded error, and the consuming service
  *      starts `Degraded`. A service that refused to start because the cluster service was briefly down would
  *      turn one outage into two, and would make container boot order a correctness requirement.
  *   2. **In steady state** it holds the change subscription. A version bump refetches exactly the named
  *      cluster, with `If-None-Match`, and a 304 fires no change at all — a consumer rebuilding its Kafka
  *      clients because a scrape re-serialised an unchanged profile is expensive and pointless.
  *   3. **As a fallback** it re-reads the list every `pollInterval`. This is what covers a stream that died
  *      without either end noticing, which is what a middlebox dropping an idle socket looks like: exactly
  *      like a quiet cluster.
  *   4. **On disconnect** it reconnects with capped exponential backoff and jitter, and logs one WARN per
  *      disconnect rather than one per attempt — a log line per attempt turns a two-hour outage into
  *      thousands of identical lines that bury the one that mattered.
  *   5. **On removal** — a cluster absent from a *successful* listing — it drops the profile and fires
  *      `Removed`. A **failed** listing never does, because "I cannot see the list" is not "the cluster was
  *      deleted", and treating the two alike tears down every Kafka client in the process during a blip.
  *
  * ==Why the fallback poll re-fetches conditionally rather than comparing versions from the list==
  *
  * The cluster list is the browser-facing row shape and carries no store version — deliberately, because a
  * store-internal counter has no business on a dashboard. So the poll learns the *set* of clusters from the
  * list and asks each profile whether it has changed, with the `ETag` it already holds. An unchanged profile
  * costs one 304 and no body, which is precisely what the conditional request exists for.
  */
object HttpClusterProfiles {

  /** How long a minted token is valid. Seconds, because it is spent immediately on the call it was minted
    * for; the only thing it has to survive is clock skew between two processes.
    */
  val TokenLifetimeSeconds: Long = 30L

  /** Upper bound in bytes on a single JSON response read from the cluster service (`listClusters` or
    * `fetchProfile`), protecting memory against malformed or hostile oversized payloads.
    */
  val MaxResponseBytes: Long = 4L * 1024L * 1024L

  /** Builds the client and starts its two fibers.
    *
    * @param principals
    *   how this service signs its own internal calls. A codec rather than a pre-minted token, because ADR-020
    *   binds a token to one method and one path: a single `SignedPrincipal` could authorise exactly one
    *   request, so a client that held one would work for the first fetch and be refused for every fetch after
    *   it
    * @param identity
    *   the account this service calls as, recorded as the `sub` claim and hashed into the cluster service's
    *   log lines
    */
  def resource[F[_]: Async](
      baseUri: Uri,
      backend: StreamBackend[F, Fs2Streams[F]],
      principals: PrincipalCodec[F],
      identity: UserName,
      config: ClusterProfilesConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, ClusterProfiles[F]] =
    for {
      metrics <- Resource.eval(ProfileMetrics.of[F](telemetry))
      state <- Resource.eval(Ref.of[F, State[F]](State.empty[F]))
      refreshGate <- Resource.eval(Semaphore[F](1L))
      client = new Impl[F](
        baseUri,
        backend,
        principals,
        identity,
        config,
        state,
        metrics,
        logger,
        refreshGate
      )
      // The first fetch runs inside acquisition rather than in a fiber, so that a service which comes up
      // against a healthy cluster service has its profiles before it serves its first request. Its
      // failure is recorded and swallowed: see behaviour 1 above.
      _ <- Resource.eval(client.safeRefreshAll)
      // `background` is the cancellation path, and it is the reason it is spelled this way rather than
      // with `start`: releasing the resource cancels both fibers and waits for them, so after release
      // nothing is running and no request is in flight. `releasingTheClientLeavesNothingRunning`
      // asserts that rather than trusting it.
      _ <- client.pollLoop.compile.drain.background
      _ <- client.subscriptionLoop.background
    } yield client

  /** The two instruments ADR-046's operational question needs.
    *
    * "Is this service being told about changes, or is it polling because the stream is broken?" looks
    * identical in a latency graph and completely different here.
    */
  final private class ProfileMetrics[F[_]](
      val fetches: Counter[F, Long],
      val subscribed: UpDownCounter[F, Long]
  )

  private object ProfileMetrics {
    private def noop[F[_]: Async]: F[ProfileMetrics[F]] = {
      val meter = Meter.noop[F]
      for {
        fetches <- meter.counter[Long](MetricNames.ClusterProfileFetch).create
        subscribed <- meter.upDownCounter[Long](MetricNames.ClusterProfileSubscribed).create
      } yield new ProfileMetrics[F](fetches, subscribed)
    }

    def of[F[_]: Async](telemetry: Telemetry[F]): F[ProfileMetrics[F]] =
      Async[F]
        .defer(
          telemetry.meter("kui.cluster.client").flatMap { meter =>
            for {
              fetches <- meter
                .counter[Long](MetricNames.ClusterProfileFetch)
                .withDescription("Cluster profile fetches, by outcome")
                .create
              subscribed <- meter
                .upDownCounter[Long](MetricNames.ClusterProfileSubscribed)
                .withDescription("Whether the cluster change subscription is open")
                .create
            } yield new ProfileMetrics[F](fetches, subscribed)
          }
        )
        .recoverWith { case NonFatal(_) => noop[F] }
  }

  /** Everything the client knows, in one `Ref`.
    *
    * One cell rather than several, because the invariants are *between* the fields: a profile and the ETag
    * that describes it must move together, and a failure that clears `failingSince` must also set
    * `lastSuccessAt`. Two `Ref`s would let a reader see half an update.
    */
  final private case class State[F[_]](
      profiles: Map[ClusterId, ClusterProfile],
      etags: Map[ClusterId, String],
      failedClusters: Map[ClusterId, KuiError],
      listFailed: Option[KuiError],
      handlers: Map[Long, ProfileChange => F[Unit]],
      nextHandler: Long,
      health: ProfileClientHealth,
      /** Whether the current disconnection has already been logged. See behaviour 4. */
      disconnectLogged: Boolean
  )

  private object State {
    def empty[F[_]]: State[F] =
      State[F](
        Map.empty,
        Map.empty,
        Map.empty,
        None,
        Map.empty,
        0L,
        ProfileClientHealth.initial,
        disconnectLogged = false
      )
  }

  final private class Impl[F[_]: Async](
      baseUri: Uri,
      backend: StreamBackend[F, Fs2Streams[F]],
      principals: PrincipalCodec[F],
      identity: UserName,
      config: ClusterProfilesConfig,
      state: Ref[F, State[F]],
      metrics: ProfileMetrics[F],
      logger: StructuredLogger[F],
      refreshGate: Semaphore[F]
  ) extends ClusterProfiles[F] {

    private val interpreter: SttpClientInterpreter = SttpClientInterpreter()

    /** The path the change stream is served on.
      *
      * Composed from the contract's own segment constants rather than written as a literal: the endpoint
      * value itself lives in the service's `api` layer (it needs fs2 to describe a byte stream) and rule A11
      * keeps that layer out of this module. Composing from the shared constants is what stops the two sides
      * from spelling the path differently.
      */
    private val streamPath: List[String] =
      List("internal", "v1", ClusterEndpoints.ClustersSegment, ProfileEndpoints.StreamSegment)

    def all: F[Map[ClusterId, ClusterProfile]] = state.get.map(_.profiles)

    def get(id: ClusterId): F[Option[ClusterProfile]] = state.get.map(_.profiles.get(id))

    def health: F[ProfileClientHealth] = state.get.map(_.health)

    def onChange(handler: ProfileChange => F[Unit]): F[F[Unit]] =
      state
        .modify { current =>
          val id = current.nextHandler
          (
            current.copy(handlers = current.handlers.updated(id, handler), nextHandler = id + 1L),
            id
          )
        }
        .map(id => state.update(current => current.copy(handlers = current.handlers.removed(id))))

    // -------------------------------------------------------------------------------------------
    // Fetching
    // -------------------------------------------------------------------------------------------

    /** Re-read the whole set: which clusters exist, and whether each one's profile has moved. */
    def refreshAll: F[Unit] =
      refreshGate.permit.use(_ => refreshAllLocked)

    private def safeLog(effect: => F[Unit]): F[Unit] =
      Async[F].defer(effect).recover { case NonFatal(_) => () }

    private def safeMetric(effect: => F[Unit]): F[Unit] =
      Async[F].defer(effect).recover { case NonFatal(_) => () }

    /** Runs [[refreshAll]] without allowing an unexpected raised failure to abort startup or the poll loop,
      * recording a list failure and logging a sanitized warning if one escapes.
      */
    def safeRefreshAll: F[Unit] =
      refreshAll.handleErrorWith { failure =>
        val error = unreachable(failure)
        recordListFailure(error) *>
          safeLog(
            logger.warn(Map("reason" -> UpstreamClient.safeFailureCause(failure)))(
              "cluster profile refresh raised an unexpected error; keeping the last known set"
            )
          )
      }

    private def refreshAllLocked: F[Unit] =
      listClusters.flatMap {
        case Left(error) =>
          // No removals on a failed listing. This is behaviour 5, and it is the assertion that stops a
          // network blip from tearing down every Kafka client in the process.
          recordListFailure(error) *> safeLog(
            logger.debug(
              Map("error" -> error.message)
            )("the cluster list could not be read; keeping the last known set")
          )
        case Right(ids) =>
          for {
            _ <- ids.toList.sortBy(_.value).traverse_(refreshOne)
            _ <- forgetMissing(ids)
            _ <- recordListSuccess
          } yield ()
      }

    /** Re-read one cluster's profile, conditionally. A 304 changes nothing and fires nothing. */
    def refreshOne(id: ClusterId): F[Unit] =
      state.get.map(_.etags.get(id)).flatMap(refreshProfile(id, _))

    private def refreshProfile(id: ClusterId, etag: Option[String]): F[Unit] =
      fetchProfile(id, etag).flatMap {
        case Left(error) if error.code == ErrorCode.ClusterNotFound =>
          // Authoritative 404 KUI-CLUSTER-NOT-FOUND from the cluster service: evict the deleted profile
          // immediately without degrading service health. Non-envelope proxy 404s decode as
          // `UpstreamUnavailable` and stay in the generic failure path below.
          countFetch("not_found") *> recordClusterSuccess(id) *> forget(id)

        case Left(error) =>
          countFetch("failed") *> recordClusterFailure(id, error) *> safeLog(
            logger.debug(
              Map("cluster" -> id.value, "error" -> error.message)
            )("a cluster profile could not be read; keeping the last known one")
          )

        case Right(ProfileResult.NotModified(_)) =>
          countFetch("not_modified") *> recordClusterSuccess(id)

        case Right(ProfileResult.Current(etag, dto)) =>
          countFetch("current") *> recordClusterSuccess(id) *> applyProfile(etag, dto)
      }

    /** Installs a freshly fetched profile and fires `Updated` when its effective settings or version moved.
      *
      * A recreated profile can reuse the same store version. Compare the decoded settings as well, not the
      * wire document (whose timestamp and field order are irrelevant), so this also detects that reset.
      */
    private def applyProfile(etag: String, dto: ClusterProfileDto): F[Unit] = {
      val profile = ClusterProfile(
        id = dto.id,
        name = dto.name,
        readOnly = dto.readOnly,
        connection = ClusterProfileDto.connectionOf(dto),
        version = dto.version
      )

      state
        .modify { current =>
          val previous = current.profiles.get(profile.id)
          val updated = current.copy(
            profiles = current.profiles.updated(profile.id, profile),
            etags = current.etags.updated(profile.id, etag)
          )
          (updated, previous)
        }
        .flatMap {
          case Some(previous) if previous == profile => Async[F].unit
          case previous =>
            safeLog(
              logger.info(
                Map(
                  "cluster" -> profile.id.value,
                  "from" -> previous.fold("none")(_.version.toString),
                  "to" -> profile.version.toString
                )
              )("a cluster profile changed; dependent clients will be rebuilt")
            ) *>
              // Never the profile itself. Its credentials are `Secret` and would redact themselves, but
              // a wall of redacted text is not a log line anybody reads.
              fire(ProfileChange.Updated(profile.id, previous.map(_.version), profile.version))
        }
    }

    /** Drops every cluster the (successful) listing did not mention. */
    private def forgetMissing(present: Set[ClusterId]): F[Unit] =
      state
        .modify { current =>
          val gone = current.profiles.keySet.diff(present)
          val updated = current.copy(
            profiles = current.profiles.removedAll(gone),
            etags = current.etags.removedAll(gone),
            failedClusters = current.failedClusters.view.filterKeys(present.contains).toMap
          )
          (updated, gone.toList.sortBy(_.value))
        }
        .flatMap(_.traverse_(id => fire(ProfileChange.Removed(id))))

    /** A removal event is an invalidation, not proof of current absence. Events can arrive after a newer
      * fetch or a recreation, whose store version can restart at one.
      */
    private def revalidateRemoval(id: ClusterId): F[Unit] =
      listClusters.flatMap {
        case Left(error) =>
          recordListFailure(error) *> safeLog(
            logger.debug(
              Map("cluster" -> id.value, "error" -> error.message)
            )("a cluster removal could not be verified; keeping the last known profile")
          )
        // A version-only ETag may belong to an earlier incarnation. An unconditional fetch is necessary
        // even when the version in the delayed event is older than our cache.
        case Right(ids) if ids.contains(id) =>
          refreshProfile(id, None) *> recordListSuccess
        case Right(_) =>
          recordClusterSuccess(id) *> recordListSuccess *> forget(id)
      }

    /** Drops one cluster after the current listing confirms its absence. */
    private def forget(id: ClusterId): F[Unit] =
      state
        .modify(current =>
          (
            current.copy(
              profiles = current.profiles.removed(id),
              etags = current.etags.removed(id),
              failedClusters = current.failedClusters.removed(id)
            ),
            current.profiles.contains(id)
          )
        )
        .flatMap(existed => Async[F].whenA(existed)(fire(ProfileChange.Removed(id))))

    // -------------------------------------------------------------------------------------------
    // The two fibers
    // -------------------------------------------------------------------------------------------

    /** The fallback poll. `awakeEvery` and not `fixedRate`: a poll that fell behind must not then run a burst
      * of catch-up polls against a service that is already struggling.
      */
    def pollLoop: Stream[F, Unit] =
      Stream.awakeEvery[F](config.pollInterval).evalMap(_ => safeRefreshAll)

    /** The change subscription, with its reconnect policy. */
    def subscriptionLoop: F[Unit] = connect(attempt = 1)

    /** One connection attempt, then the next.
      *
      * `opened` records whether this attempt got as far as a live stream. It decides whether the backoff
      * resets — a connection that ran for an hour and then dropped should be retried immediately, not after
      * the thirty seconds the *previous* outage had backed off to. The `subscribed` health flag and
      * `kui.cluster.profile.subscribed` gauge are bracketed inside [[events]] so they unwind on normal EOF,
      * stream failure, and resource cancellation alike.
      */
    private def connect(attempt: Int): F[Unit] =
      Ref.of[F, Boolean](false).flatMap { opened =>
        events(opened).evalMap(handle).compile.drain.attempt.flatMap { outcome =>
          for {
            wasOpen <- opened.get
            _ <- noteDisconnect(outcome.fold(failure => failure, _ => EndOfStream))
            next = if wasOpen then 1 else attempt
            delay <- jittered(config.backoffFor(next))
            _ <- Async[F].sleep(delay)
            _ <- connect(next + 1)
          } yield ()
        }
      }

    /** One WARN per disconnect, not one per attempt (behaviour 4). */
    private def noteDisconnect(cause: Throwable): F[Unit] = {
      val reason = cause match {
        case EndOfStream => cause.getMessage
        case status: UnexpectedStreamStatus => status.getMessage
        case contentType: UnexpectedStreamContentType => contentType.getMessage
        case timeout: StreamOpenTimeout => timeout.getMessage
        case other => UpstreamClient.safeFailureCause(other)
      }

      state
        .modify(current => (current.copy(disconnectLogged = true), current.disconnectLogged))
        .flatMap(alreadyLogged =>
          Async[F].unlessA(alreadyLogged)(
            safeLog(
              logger.warn(Map("reason" -> reason))(
                "the cluster change stream closed; falling back to polling until it reconnects"
              )
            )
          )
        )
    }

    private def subscribed(open: Boolean): F[Unit] =
      Async[F].uncancelable { _ =>
        state.update(current =>
          current.copy(
            health = current.health.copy(subscribed = open),
            disconnectLogged = if open then false else current.disconnectLogged
          )
        ) *> safeMetric(metrics.subscribed.add(if open then 1L else -1L))
      }

    private def handle(event: kui.http.sse.SseEvent): F[Unit] =
      refreshGate.permit.use(_ => handleLocked(event))

    private def handleLocked(event: kui.http.sse.SseEvent): F[Unit] =
      ProfileSubscription.instructionFor(event) match {
        case ProfileSubscription.Instruction.Refetch(change) => refreshOne(change.id)
        case ProfileSubscription.Instruction.Forget(change) => revalidateRemoval(change.id)
        case ProfileSubscription.Instruction.Ignored(reason) =>
          safeLog(logger.debug(Map("reason" -> reason))("ignoring a cluster stream event"))
      }

    // -------------------------------------------------------------------------------------------
    // Transport
    // -------------------------------------------------------------------------------------------

    private def listClusters: F[Either[KuiError, Set[ClusterId]]] = {
      val shape =
        interpreter.toSecureRequest(ClusterEndpoints.listClusters, Some(baseUri)).apply(Placeholder).apply(())
      sendSigned(shape.method, shape.uri, Nil, listAnswer)
    }

    private def listAnswer(response: Response[String]): Either[KuiError, Set[ClusterId]] =
      if UpstreamClient.exceedsUtf8ByteLimit(response.body, MaxResponseBytes) then Left(responseLimitError)
      else
        response.code.code match {
          case 200 =>
            io.circe.parser
              .parse(response.body)
              .flatMap(_.as[ClustersResponse])
              .fold(
                _ =>
                  Left(
                    InfrastructureError.Unreachable(ServiceName, "the cluster list could not be decoded")
                  ),
                clusters => Right(clusters.items.map(_.id).toSet)
              )
          case status => Left(decodeErrorEnvelope(status, response.body))
        }

    /** Fetches one profile, conditionally.
      *
      * ==Why this one request is built by hand==
      *
      * Every other call here goes through Tapir's client interpreter over the endpoint value, which is the
      * right default: the client then cannot disagree with the contract about a path or a body. This one
      * cannot. The endpoint models its two answers as a `oneOf` of 200-with-a-body and 304-without-one, and
      * Tapir's generated client cannot decode the 304 half: it attempts a body decode against an empty
      * payload and fails with "Cannot decode from: ". A client that treated every 304 as a transport failure
      * would report a permanently `Degraded` service that is in fact working perfectly — which is precisely
      * the seam this milestone exists to catch, found by driving the two sides against each other rather than
      * by reading either one.
      *
      * So the request is assembled here and the answer is interpreted here — but the *decoder* is still the
      * contract's own, and the ETag is still built by the contract's own `etagOf`, so the two sides cannot
      * disagree about the shape or about the tag. `ProfileDecodingSuite` holds that decoder against recorded
      * bytes from the producing side.
      */
    private def fetchProfile(
        id: ClusterId,
        etag: Option[String]
    ): F[Either[KuiError, ProfileResult]] = {
      val uri = baseUri.addPath(profilePath(id))
      val extraHeaders = etag.map(sttp.model.Header(ProfileEndpoints.IfNoneMatchHeader, _)).toList
      sendSigned(sttp.model.Method.GET, uri, extraHeaders, profileAnswer(id, etag.isDefined, _))
    }

    private def sendSigned[A](
        method: sttp.model.Method,
        uri: Uri,
        extraHeaders: List[sttp.model.Header],
        decode: Response[String] => Either[KuiError, A]
    ): F[Either[KuiError, A]] = {
      val sent =
        Async[F].defer(sign(method.method, pathOf(uri))).attempt.flatMap {
          case Left(failure) =>
            safeLog(
              logger.warn(Map("reason" -> UpstreamClient.safeFailureCause(failure)))(
                "could not sign cluster profile request"
              )
            ).as(Left(unreachable(failure)))
          case Right(token) =>
            Async[F]
              .defer(
                basicRequest
                  .method(method, uri)
                  .header(KuiEndpoint.PrincipalHeader, token.value)
                  .headers(extraHeaders*)
                  .followRedirects(false)
                  .maxResponseBodyLength(MaxResponseBytes)
                  .response(asStringAlways)
                  .readTimeout(config.requestTimeout)
                  .send(backend)
              )
              .attempt
              .map {
                case Left(failure) => Left(unreachable(failure))
                case Right(response) => decode(response)
              }
        }

      Async[F].timeoutTo(
        sent,
        config.requestTimeout,
        Async[F].pure(Left(requestTimeoutError))
      )
    }

    private def profileAnswer(
        expectedId: ClusterId,
        conditional: Boolean,
        response: Response[String]
    ): Either[KuiError, ProfileResult] =
      if UpstreamClient.exceedsUtf8ByteLimit(response.body, MaxResponseBytes) then Left(responseLimitError)
      else {
        val tag = response.header(ProfileEndpoints.ETagHeader)

        response.code.code match {
          case 304 if conditional =>
            // A 304 with no ETag is a proxy that stripped it. The caller's copy is still current — that is
            // what the status means — so the tag it already holds stands.
            Right(ProfileResult.NotModified(tag.getOrElse("")))
          case 304 =>
            Left(
              InfrastructureError.Unreachable(
                ServiceName,
                "received 304 Not Modified for an unconditional profile request"
              )
            )
          case 200 =>
            io.circe.parser
              .parse(response.body)
              .flatMap(_.as[ClusterProfileDto])
              .fold(
                _ =>
                  Left(
                    InfrastructureError.Unreachable(ServiceName, "the profile could not be decoded")
                  ),
                dto =>
                  if dto.id != expectedId then
                    Left(
                      InfrastructureError.Unreachable(
                        ServiceName,
                        "the profile response id did not match the requested cluster"
                      )
                    )
                  else
                    // The tag the service sent, and only as a fallback the one derived from the body's own
                    // version — the two always agree, and `theBodyVersionAndTheETagAgree` on the producing
                    // side is what keeps them agreeing.
                    Right(ProfileResult.Current(tag.getOrElse(ClusterProfileDto.etagOf(dto.version)), dto))
              )
          case status => Left(decodeErrorEnvelope(status, response.body))
        }
      }

    private def decodeErrorEnvelope(status: Int, body: String): KuiError =
      io.circe.parser
        .parse(body)
        .flatMap(_.as[ErrorEnvelope])
        .fold(
          _ => InfrastructureError.Upstream(ServiceName, status),
          errorFromEnvelope(status, _)
        )

    private def profilePath(id: ClusterId): List[String] =
      List("internal", "v1", ClusterEndpoints.ClustersSegment, id.value, ProfileEndpoints.ProfileSegment)

    private def errorFromEnvelope(status: Int, envelope: ErrorEnvelope): KuiError =
      ErrorEnvelope
        .codeOf(envelope)
        .fold[KuiError](InfrastructureError.Upstream(ServiceName, status))(code =>
          KuiError.remote(
            code,
            envelope.message,
            envelope.details.map(detail => FieldError(detail.field, detail.restrictions))
          )
        )

    /** The change stream, as parsed events. Opened once per connection attempt.
      *
      * `opened` is set — and the client counted as subscribed — only once the far side has answered with HTTP
      * 200 and an SSE-compatible content type, not when the request was built or when a proxy returned a 204
      * or HTML error page. Header open is bounded by `config.requestTimeout` while the live event body runs
      * unbounded.
      */
    private def events(opened: Ref[F, Boolean]): Stream[F, kui.http.sse.SseEvent] = {
      val uri = baseUri.addPath(streamPath)

      Stream
        .eval(sign("GET", pathOf(uri)))
        .flatMap { token =>
          val openStreamResource =
            Resource.makeFull[F, (Response[Stream[F, Byte]], Ref[F, Boolean])] { poll =>
              Ref.of[F, Boolean](false).flatMap { bodyEntered =>
                openStreamResponse(poll, uri, token).map(response => (response, bodyEntered))
              }
            } { case (response, bodyEntered) =>
              bodyEntered.get.flatMap { entered =>
                if entered then Async[F].unit
                else releaseUnenteredBody(response.body)
              }
            }

          Stream
            .resource(openStreamResource)
            .flatMap { case (response, bodyEntered) =>
              if isValidEventStream(response) then
                Stream
                  .bracket(
                    Async[F].uncancelable { _ =>
                      opened.set(true) *> subscribed(true)
                    }
                  )(_ => subscribed(false))
                  .flatMap { _ =>
                    response.body
                      .onFinalize(bodyEntered.set(true))
                      .through(SseWire.parseBounded())
                  }
              else
                Stream.eval(drainUnexpectedBody(response.body, bodyEntered)) >>
                  Stream.raiseError[F](unexpectedStreamError(response))
            }
        }
    }

    private def openStreamResponse(
        poll: Poll[F],
        uri: Uri,
        token: SignedPrincipal
    ): F[Response[Stream[F, Byte]]] = {
      val send = basicRequest
        .get(uri)
        .header(KuiEndpoint.PrincipalHeader, token.value)
        .header("Accept", "text/event-stream")
        .header("Cache-Control", "no-cache")
        .header("Connection", "close")
        .followRedirects(false)
        .readTimeout(config.requestTimeout)
        .response(asStreamAlwaysUnsafe(Fs2Streams[F]))
        .send(backend)

      Async[F]
        .start(Async[F].defer(send))
        .flatMap { sendFiber =>
          def cleanupSend: F[Unit] =
            sendFiber.cancel *> sendFiber.join.flatMap {
              case Outcome.Succeeded(fa) => fa.flatMap(response => releaseUnenteredBody(response.body))
              case Outcome.Errored(_) | Outcome.Canceled() => Async[F].unit
            }

          poll(Async[F].racePair(sendFiber.join, Async[F].sleep(config.requestTimeout)))
            .onCancel(cleanupSend)
            .flatMap {
              case Left((joinOutcome, timerFiber)) =>
                timerFiber.cancel *> (joinOutcome match {
                  case Outcome.Succeeded(fa) =>
                    fa.flatMap {
                      case Outcome.Succeeded(fb) => fb
                      case Outcome.Errored(error) => Async[F].raiseError(error)
                      case Outcome.Canceled() =>
                        Async[F].raiseError(new CancellationException("stream open canceled"))
                    }
                  case Outcome.Errored(error) => Async[F].raiseError(error)
                  case Outcome.Canceled() =>
                    Async[F].raiseError(new CancellationException("stream open canceled"))
                })
              case Right((joinFiber, _)) =>
                joinFiber.cancel *> cleanupSend *> Async[F].raiseError(
                  StreamOpenTimeout(config.requestTimeout)
                )
            }
        }
        .adaptError {
          case timeout: StreamOpenTimeout => timeout
          case error if UpstreamInstrumentation.isTimeoutCause(error) =>
            StreamOpenTimeout(config.requestTimeout)
        }
    }

    private def isValidEventStream(response: Response[?]): Boolean =
      response.code == StatusCode.Ok &&
        response.contentType.exists { raw =>
          val mediaType = raw.takeWhile(_ != ';').trim.toLowerCase(Locale.ROOT)
          mediaType == "text/event-stream"
        }

    private def unexpectedStreamError(response: Response[?]): Throwable =
      if response.code != StatusCode.Ok then UnexpectedStreamStatus(response.code.code)
      else {
        val mediaType = response.contentType
          .map(_.takeWhile(_ != ';').trim.take(64))
          .filter(_.nonEmpty)
          .getOrElse("missing")
        UnexpectedStreamContentType(mediaType)
      }

    /** Drains an unexpected or non-200 stream response cancelably within `MaxResponseBytes` and
      * `config.requestTimeout`, preventing stalled 502/503 bodies from hanging reconnection or shutdown.
      */
    private def drainUnexpectedBody(body: Stream[F, Byte], bodyEntered: Ref[F, Boolean]): F[Unit] =
      Async[F]
        .timeoutTo(
          body.onFinalize(bodyEntered.set(true)).take(MaxResponseBytes).compile.drain,
          config.requestTimeout,
          Async[F].unit
        )
        .attempt
        .void

    private def releaseUnenteredBody(body: Stream[F, Byte]): F[Unit] =
      HttpClusterProfiles.releaseUnenteredBody[F](body)

    private def sign(method: String, path: String): F[SignedPrincipal] =
      Clock[F].realTimeInstant.flatMap(now =>
        principals.sign(
          PrincipalClaims(
            subject = identity,
            roles = Set.empty,
            // A machine, not a person: this is one KUI process calling another, and an audit line that
            // named a human for it would be a lie. `System` and not `Bearer`, because it is KUI itself and
            // the cluster service admits exactly this kind on its profile-distribution routes: with
            // enterprise RBAC and no default role, a role-less `Bearer` was refused every cluster, and
            // every consuming service silently saw none. The gateway never forwards a `System` principal.
            kind = PrincipalKind.System,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(TokenLifetimeSeconds),
            audience = ProfileEndpoints.Audience,
            requestDigest = RequestDigest.ofRequestLine(method, path)
          )
        )
      )

    /** The path exactly as the far side sees it when it computes the digest. */
    private def pathOf(uri: Uri): String = uri.path.mkString("/", "/", "")

    // -------------------------------------------------------------------------------------------
    // Health, handlers and jitter
    // -------------------------------------------------------------------------------------------

    private def recordListSuccess: F[Unit] =
      updateHealth((current, now) => applySuccessHealth(current.copy(listFailed = None), now))

    private def recordClusterSuccess(id: ClusterId): F[Unit] =
      updateHealth((current, now) =>
        applySuccessHealth(current.copy(failedClusters = current.failedClusters.removed(id)), now)
      )

    /** `failingSince` is sticky: it is set on the first failure of a run and left alone by every failure
      * after it, because the question it answers is "how long has this been broken".
      */
    private def recordListFailure(error: KuiError): F[Unit] =
      updateHealth((current, now) => applyFailureHealth(current.copy(listFailed = Some(error)), error, now))

    private def recordClusterFailure(id: ClusterId, error: KuiError): F[Unit] =
      updateHealth((current, now) =>
        applyFailureHealth(
          current.copy(failedClusters = current.failedClusters.updated(id, error)),
          error,
          now
        )
      )

    private def updateHealth(f: (State[F], Instant) => State[F]): F[Unit] =
      Clock[F].realTimeInstant.flatMap(now => state.update(current => f(current, now)))

    private def applySuccessHealth(updated: State[F], now: Instant): State[F] = {
      val remaining = activeError(updated.listFailed, updated.failedClusters, updated.health.lastError)
      updated.copy(
        health = remaining match {
          case None =>
            updated.health.copy(lastSuccessAt = Some(now), lastError = None, failingSince = None)
          case Some(error) =>
            updated.health.copy(
              lastSuccessAt = Some(now),
              lastError = Some(error),
              failingSince = updated.health.failingSince.orElse(Some(now))
            )
        }
      )
    }

    private def applyFailureHealth(updated: State[F], error: KuiError, now: Instant): State[F] =
      updated.copy(
        health = updated.health.copy(
          lastError = Some(error),
          failingSince = updated.health.failingSince.orElse(Some(now))
        )
      )

    private def activeError(
        listFailed: Option[KuiError],
        failedClusters: Map[ClusterId, KuiError],
        currentLastError: Option[KuiError]
    ): Option[KuiError] = {
      val active = listFailed.toList ++ failedClusters.toList.sortBy(_._1.value).map(_._2)
      currentLastError.filter(active.contains).orElse(active.headOption)
    }

    /** A consumer's bad callback degrades that consumer, not this client and not the other handlers. */
    private def fire(change: ProfileChange): F[Unit] =
      state.get
        .map(_.handlers.values.toList)
        .flatMap(_.traverse_ { handler =>
          Async[F]
            .defer(handler(change))
            .handleErrorWith {
              case NonFatal(failure) =>
                safeLog(
                  logger.warn(failure)(
                    "a cluster profile change handler failed; the subscription is unaffected"
                  )
                )
              case fatal => Async[F].raiseError(fatal)
            }
        })

    /** Up to a fifth of the delay, added, derived from the monotonic clock.
      *
      * Jitter matters because every consuming service reconnects to the same cluster service, and a restart
      * of it would otherwise be met by all of them at the same instant, for ever. Derived from the clock
      * rather than from a random source so that a suite on a virtual clock still gets a deterministic answer
      * while two real processes still get different ones.
      */
    private def jittered(base: FiniteDuration): F[FiniteDuration] =
      Clock[F].monotonic.map { now =>
        val spread = base.toMillis / 5L
        if spread <= 0L then base else (base.toMillis + math.floorMod(now.toNanos, spread)).millis
      }

    private def countFetch(outcome: String): F[Unit] =
      safeMetric(metrics.fetches.inc(Attributes(Attribute(MetricNames.Attr.Outcome, outcome))))

    private def unreachable(failure: Throwable): KuiError =
      if UpstreamClient.isResponseLimitCause(failure) || UpstreamClient.isResponseLimitFailure(failure) then
        responseLimitError
      else if UpstreamInstrumentation.isTimeoutCause(failure) then requestTimeoutError
      else InfrastructureError.Unreachable(ServiceName, UpstreamClient.safeFailureCause(failure))

    private def requestTimeoutError: KuiError =
      InfrastructureError.Timeout(ServiceName, config.requestTimeout.toMillis)

    private val responseLimitError: KuiError =
      InfrastructureError.Unreachable(ServiceName, "response exceeded its configured size limit")
  }

  /** What this client calls the far side in an error message and on a metric. */
  private val ServiceName: String = "cluster"

  /** Ends a subscription that closed cleanly — the far side finished the stream rather than failing it. It is
    * still a disconnect from this side's point of view, and it still means a reconnect.
    */
  private val EndOfStream: Throwable = new RuntimeException("the stream ended")

  /** Raised when the SSE endpoint responds with a non-200 HTTP status so `connect` keeps `wasOpen = false`,
    * preserves exponential backoff, and logs a single warning per outage.
    */
  final private case class UnexpectedStreamStatus(status: Int)
      extends RuntimeException(s"the cluster change stream answered HTTP $status")
      with scala.util.control.NoStackTrace

  /** Raised when the SSE endpoint responds with HTTP 200 but a non-SSE content type (for example an HTML
    * proxy error page) so `connect` keeps `wasOpen = false` and preserves exponential backoff.
    */
  final private case class UnexpectedStreamContentType(contentType: String)
      extends RuntimeException(s"the cluster change stream answered with content-type '$contentType'")
      with scala.util.control.NoStackTrace

  /** Raised when opening the SSE response headers exceeds `config.requestTimeout`. */
  final private case class StreamOpenTimeout(timeout: FiniteDuration)
      extends RuntimeException(s"opening the cluster change stream timed out after $timeout")
      with scala.util.control.NoStackTrace

  /** Bounded grace window for closing an unconsumed unsafe streaming response body before abandoning reads.
    */
  private val CloseUnconsumedTimeout: FiniteDuration = 100.milliseconds

  /** Enters and closes a streaming response body whose normal consumer was never entered (for example because
    * timeout or cancellation landed right as `send(backend)` returned) so its underlying transport slot is
    * released without hanging on an infinite SSE stream.
    */
  private[client] def releaseUnenteredBody[F[_]: Async](body: Stream[F, Byte]): F[Unit] =
    Async[F]
      .defer(body.take(1).compile.drain)
      .timeoutTo(CloseUnconsumedTimeout, Async[F].unit)
      .attempt
      .void

  /** The token used only to shape the request that is about to be signed. It never leaves the process. */
  private val Placeholder: SignedPrincipal = SignedPrincipal.unsafe("unsigned")
}
