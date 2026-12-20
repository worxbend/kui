package kui.gateway.application.capability

import java.time.Instant

import cats.effect.kernel.{Async, Clock, Ref}
import cats.effect.std.Semaphore
import cats.syntax.all.*

import kui.contracts.capability.{CapabilityKey, ReasonCode}
import kui.kernel.ServiceId
import kui.kernel.error.{ApplicationError, DomainError, InfrastructureError, KuiError}

/** Where the four raw inputs of the fold are kept between observations.
  *
  * The poller learns about readiness and latency; the circuit feed learns about breakers; each arrives on its
  * own schedule and knows nothing about the other. The fold, though, is a function of *all four* at once
  * (ADR-039 §1) — that is what makes it decidable as a table rather than as a sequence of patches. This is
  * the small piece of state that reconciles the two: each source updates the field it knows about, and every
  * update refolds everything and reports the result.
  *
  * Keeping it here rather than inside the registry is deliberate. The registry's job is publishing
  * transitions and it should not care where a state came from; a future input — a maintenance flag, a health
  * signal a service pushes — is added to `CapabilityInputs` and to this class, and the registry does not
  * change.
  */
final class CapabilitySignals[F[_]: Async] private (
    config: RegistryConfig,
    registry: CapabilityRegistry[F],
    store: Ref[F, Map[CapabilityKey, CapabilityInputs]],
    lock: Semaphore[F]
) {

  /** Applies one observation, refolds, and reports the result.
    *
    * Keyed by `(service, cluster)` rather than by service alone. The service-wide key is
    * `CapabilityKey(service, None)`, and it is the one a transport failure and a circuit breaker write to: a
    * connection that could not be made says something about the service, never about one of its clusters.
    * What a service reports *about* one cluster is content of a healthy answer, and belongs on that cluster's
    * key.
    *
    * The distinction is the whole reason this signature changed. Folding a cluster's state into the service's
    * meant one unreachable Kafka cluster dimmed the cluster feature for everybody, which is exactly the
    * failure DEVPLAN D4 and ADR-039 §6 exist to prevent.
    *
    * Serialized by `lock` so concurrent writers (readiness polls, circuit transitions, and request-path
    * transport failures) cannot interleave between updating `store`, folding against `registry.snapshot`, and
    * committing to `registry.report` — preventing a stale fold from overwriting a newer committed state.
    */
  def update(key: CapabilityKey)(observe: CapabilityInputs => CapabilityInputs): F[Unit] =
    updateKeys(_ => List(key))(observe)

  /** The service-wide key of one service, for the callers that only ever mean that one. */
  def updateService(service: ServiceId)(observe: CapabilityInputs => CapabilityInputs): F[Unit] =
    update(CapabilityKey(service, None))(observe)

  /** Applies `observe` atomically to `CapabilityKey(service, None)` and every already-known
    * `CapabilityKey(service, Some(_))` for `service` under a single lock acquisition, refolding and reporting
    * each key.
    *
    * Never invents unknown cluster keys, and relies on `CapabilityFold.fold` to keep `NotConfigured`
    * precedence intact on retired cluster entries. Used by service-wide health signals (circuit transitions
    * and request-path transport failures) so per-cluster keys do not remain falsely `Available` while the
    * owning service is unreachable or its breaker is open.
    */
  def updateServiceScope(service: ServiceId)(observe: CapabilityInputs => CapabilityInputs): F[Unit] =
    updateKeys { current =>
      val serviceKey = CapabilityKey(service, None)
      val clusterKeys = current.keySet
        .filter(key => key.service == service && key.cluster.isDefined)
        .toList
        .sortBy(_.cluster.map(_.value).getOrElse(""))
      serviceKey :: clusterKeys
    }(observe)

  private def updateKeys(
      select: Map[CapabilityKey, CapabilityInputs] => List[CapabilityKey]
  )(observe: CapabilityInputs => CapabilityInputs): F[Unit] =
    updateBatch((current, _) => select(current).map(key => key -> observe))

  /** Atomically applies heterogeneous per-key updates under a single lock acquisition, a single
    * `store.modify`, and a single `Clock.realTimeInstant` read, refolding and reporting each updated key
    * through O(1) `registry.state(key)` lookups instead of cloning the full registry snapshot.
    */
  private[capability] def updateBatch(
      plan: (
          Map[CapabilityKey, CapabilityInputs],
          Instant
      ) => List[(CapabilityKey, CapabilityInputs => CapabilityInputs)]
  ): F[Unit] =
    lock.permit.surround {
      Async[F].uncancelable { _ =>
        for {
          now <- Clock[F].realTimeInstant
          updated <- store.modify { current =>
            val updates = plan(current, now)
            val targets = List.newBuilder[CapabilityKey]
            var next = current
            var remaining = updates
            while remaining.nonEmpty do {
              val entry = remaining.head
              val key = entry._1
              val observe = entry._2
              val base = next.getOrElse(key, initialInputs(next, key))
              next = next.updated(key, observe(base))
              targets += key
              remaining = remaining.tail
            }
            (next, (targets.result(), next))
          }
          _ <- updated._1.traverse_ { key =>
            val current = updated._2.getOrElse(key, CapabilityInputs.unknown)
            registry.state(key).flatMap { previous =>
              val folded = CapabilityFold.fold(
                Some(previous),
                current,
                now,
                config.degradedP95Threshold
              )
              // The name travels with the state because the registry is where the browser reads both. A
              // cluster key's name is the display name the owning service reported for it; a service-wide key
              // has none.
              registry.report(
                key,
                folded,
                current.serviceReport.flatMap(_.name)
              )
            }
          }
        } yield ()
      }
    }

  /** Initial inputs for a key not yet present in `store`.
    *
    * A newly discovered per-cluster key inherits its owning service key's current circuit state so a cluster
    * first observed while the service breaker is open is never reported `Available`.
    */
  private def initialInputs(
      current: Map[CapabilityKey, CapabilityInputs],
      key: CapabilityKey
  ): CapabilityInputs =
    key.cluster match {
      case Some(_) =>
        CapabilityInputs.unknown.copy(
          circuit = current.get(CapabilityKey(key.service, None)).flatMap(_.circuit)
        )
      case None => CapabilityInputs.unknown
    }

  /** Reports a transport failure for `service`, dimming its service-wide and known per-cluster capabilities
    * (ADR-039 §6).
    *
    * Non-infrastructure errors (such as 404, 403 or validation failures) are ignored: they describe the
    * caller's request rather than the upstream service's health, and reporting them would let a single bad
    * request dim a feature for every user.
    */
  def reportTransportFailure(service: ServiceId, error: KuiError): F[Unit] =
    error match {
      case infrastructure: InfrastructureError =>
        val reason = CapabilitySignals.reasonOf(infrastructure)
        updateBatch { (current, now) =>
          val observe: CapabilityInputs => CapabilityInputs =
            _.copy(readiness = Some(ReadinessSignal.NotReady(reason, infrastructure.message, now)))
          val serviceKey = CapabilityKey(service, None)
          val clusterKeys = current.keySet
            .filter(key => key.service == service && key.cluster.isDefined)
            .toList
            .sortBy(_.cluster.map(_.value).getOrElse(""))
          (serviceKey :: clusterKeys).map(key => key -> observe)
        }
      case _ => Async[F].unit
    }

  /** What is currently known about one key. Used by tests and by `probeNow`'s caller. */
  def inputs(key: CapabilityKey): F[CapabilityInputs] =
    store.get.map(_.getOrElse(key, CapabilityInputs.unknown))

  /** Every key currently known for one service: the service key, plus one per cluster it last reported.
    *
    * The poller reads it to retire a cluster that has disappeared from configuration. A cluster removed by an
    * operator must stop appearing in the switcher; leaving its last state behind is how a deleted cluster
    * stays on screen until someone restarts the gateway.
    */
  def keysOf(service: ServiceId): F[Set[CapabilityKey]] =
    store.get.map(_.keySet.filter(_.service == service))
}

object CapabilitySignals {

  /** Maps a transport failure to the capability [[ReasonCode]] shown to operators, classified by failure case
    * rather than by HTTP status or error code, while preserving upstream timeout and auth reasons carried in
    * [[InfrastructureError.Remote]].
    *
    * Exhaustive over the sealed [[KuiError]] hierarchy with no wildcard so adding a new error case is checked
    * at compile time (`-Werror`).
    */
  def reasonOf(error: KuiError): ReasonCode = error match {
    case InfrastructureError.CircuitOpen(_, _) => ReasonCode.CircuitOpen
    case InfrastructureError.Timeout(_, _) => ReasonCode.UpstreamTimeout
    case InfrastructureError.AuthFailed(_) => ReasonCode.UpstreamAuth
    case InfrastructureError.Remote(code, _, _) =>
      ReasonCode.ofCode(code) match {
        case ReasonCode.Unknown => ReasonCode.UpstreamUnavailable
        case known => known
      }
    case InfrastructureError.Unreachable(_, _) | InfrastructureError.Upstream(_, _) |
        InfrastructureError.SerdeUnavailable(_, _) =>
      ReasonCode.UpstreamUnavailable
    case _: DomainError | _: ApplicationError =>
      ReasonCode.UpstreamUnavailable
  }

  def make[F[_]: Async](
      config: RegistryConfig,
      registry: CapabilityRegistry[F],
      services: List[ServiceId]
  ): F[CapabilitySignals[F]] =
    for {
      store <- Ref.of[F, Map[CapabilityKey, CapabilityInputs]](
        services.map(service => CapabilityKey(service, None) -> CapabilityInputs.unknown).toMap
      )
      lock <- Semaphore[F](1)
      signals = new CapabilitySignals[F](config, registry, store, lock)
      // Every configured service is reported before the first poll runs, as degraded-and-starting. A
      // service that is missing from the snapshot and one that is present but not yet checked look
      // identical to a browser, and the second is the truth: the gateway knows about it and has not
      // asked it anything yet.
      _ <- signals.updateBatch { (_, _) =>
        services.map(service => CapabilityKey(service, None) -> identity[CapabilityInputs])
      }
    } yield signals
}
