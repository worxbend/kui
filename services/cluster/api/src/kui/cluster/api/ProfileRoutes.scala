package kui.cluster.api

import java.time.Instant

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import fs2.Stream
import io.circe.syntax.*
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Counter
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint

import kui.cluster.application.{ClusterRegistry, RegistrySnapshot}
import kui.cluster.contract.ProfileEndpoints
import kui.cluster.contract.dto.{ClusterChangeDto, ProfileResult}
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.{Sse, SseConfig, SseEvent}
import kui.kernel.error.{ApplicationError, KuiError}
import kui.observability.{ContextKeys, Correlation, Telemetry}
import kui.security.{PrincipalCodec, PrincipalKind}

/** How another KUI service reads a cluster's settings, and how it hears that they changed.
  *
  * The two routes are one mechanism. A consumer fetches a profile, keeps it with its `ETag`, subscribes to
  * the stream, and re-fetches whenever it sees a version it does not hold — polling the profile every sixty
  * seconds as a fallback, so a dropped frame costs a poll interval of staleness rather than a client built
  * from settings an operator has revoked.
  */
object ProfileRoutes {

  def apply[F[_]: Async](
      registry: ClusterRegistry[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      guard: RbacGuard[F],
      sse: SseConfig = SseConfig.default
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    make[F](registry, principals, rejections, logger, guard)(source =>
      Sse.stream(source, sse, ClusterStreamEndpoint.EventName, telemetry, logger)
    )

  /** Same as [[apply]], reusing pre-allocated [[Sse.Instruments]] across change-stream connections instead of
    * re-registering OpenTelemetry instruments on every request.
    */
  def apply[F[_]: Async](
      registry: ClusterRegistry[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    apply[F](registry, principals, rejections, instruments, logger, guard, SseConfig.default)

  /** Same as [[apply]], reusing pre-allocated [[Sse.Instruments]] with an explicit [[SseConfig]]. */
  def apply[F[_]: Async](
      registry: ClusterRegistry[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      guard: RbacGuard[F],
      sse: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    make[F](registry, principals, rejections, logger, guard)(source =>
      Sse.stream(source, sse, ClusterStreamEndpoint.EventName, instruments, logger)
    )

  private def make[F[_]: Async](
      registry: ClusterRegistry[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  )(wrap: Stream[F, SseEvent] => Stream[F, SseEvent]): List[ServerEndpoint[Fs2Streams[F], F]] = {
    // KUI's own profile distribution (`HttpClusterProfiles`, as a `System` principal) reads both routes
    // whatever the deployment's roles say; every human caller still meets `guard` in full.
    val admitting = SystemProfileAccess.admitting[F](guard)

    List(
      profileRoute[F](registry, principals, rejections, logger, admitting),
      streamRoute[F](registry, principals, rejections, logger, admitting, wrap)
    )
  }

  /** `GET /internal/v1/clusters/{clusterId}/profile`.
    *
    * A 304 is recorded like any other answer — same span, same metric — because a caller that has silently
    * stopped receiving updates should still be visible as traffic rather than disappearing from the graphs
    * the moment it becomes efficient.
    */
  private def profileRoute[F[_]: Async](
      registry: ClusterRegistry[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  ): ServerEndpoint[Any, F] =
    ClusterApi.Securing[F](principals, rejections, logger, guard)(ProfileEndpoints.profile) { principal =>
      { case (id, ifNoneMatch) =>
        if principal.kind != PrincipalKind.System then
          logger
            .warn(
              Map(
                ContextKeys.UserId -> PrincipalVerification.hashedUserId(principal),
                "principal.kind" -> principal.kind.wire,
                ContextKeys.ClusterId -> id.value
              )
            )("refused non-system principal reading resolved cluster profile")
            .attempt
            .as(
              (ApplicationError.Forbidden(
                "reading resolved cluster profiles requires a system principal"
              ): KuiError).asLeft[ProfileResult]
            )
        else
          registry.resolve(id).flatMap {
            case Left(error) => error.asLeft[ProfileResult].pure[F]
            case Right(profile) =>
              val version = profile.version.value

              if ProfileResult.isCurrent(ifNoneMatch, version) then
                ProfileResult.notModified(version).asRight[KuiError].pure[F]
              else
                Clock[F].realTimeInstant
                  .map(now => ProfileResult.current(ClusterMapping.profile(profile, now)).asRight[KuiError])
          }
      }
    }

  /** `GET /internal/v1/clusters/stream`. */
  private def streamRoute[F[_]: Async](
      registry: ClusterRegistry[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F],
      wrap: Stream[F, SseEvent] => Stream[F, SseEvent]
  ): ServerEndpoint[Fs2Streams[F], F] =
    ClusterApi.Securing[F](principals, rejections, logger, guard).stream(ClusterStreamEndpoint.endpoint[F]) {
      principal => ctx => _ =>
        if principal.kind != PrincipalKind.System then
          logger
            .warn(
              Map(
                ContextKeys.UserId -> PrincipalVerification.hashedUserId(principal),
                "principal.kind" -> principal.kind.wire
              )
            )("refused non-system principal subscribing to cluster change stream")
            .attempt
            .as(
              (ApplicationError.Forbidden(
                "subscribing to the cluster change stream requires a system principal"
              ): KuiError).asLeft[Stream[F, Byte]]
            )
        else
          ctx.correlationId
            .fold(Correlation.newRandom[F])(_.pure[F])
            .map { correlationId =>
              // The logging form, under the same stream name as the stream's metrics, so a mid-stream failure
              // emits one terminal `error` event carrying the correlation id and logs the cause once under
              // that id without exposing it on the wire (ADR-034, ADR-035).
              val source = Sse.withErrorEvent(
                visibleChanges[F](registry, principal, guard),
                correlationId,
                logger,
                ClusterStreamEndpoint.EventName
              )
              Sse.encode(wrap(source)).asRight[KuiError]
            }
    }

  private[api] def visibleChanges[F[_]: Async](
      registry: ClusterRegistry[F],
      principal: kui.security.Principal,
      guard: RbacGuard[F]
  ): Stream[F, SseEvent] =
    changeDtos[F](registry)
      .evalFilter(change => guard.isClusterVisible(principal, ProfileEndpoints.profile, change.id))
      .map(encodeChange)

  /** The registry's snapshots, as the differences between them.
    *
    * The registry publishes whole snapshots; a consumer wants to know what moved. Comparing consecutive
    * snapshots here rather than in every consumer means the comparison rule — a profile that changed, or a
    * cluster that disappeared — is written once. The first snapshot produces no events: it is the state a
    * consumer already fetched, not a change to it.
    */
  def changes[F[_]: Async](registry: ClusterRegistry[F]): Stream[F, SseEvent] =
    changeDtos[F](registry).map(encodeChange)

  /** What changed between two registry snapshots, in cluster id order.
    *
    * A removal is its own event rather than an absence for a consumer to infer: a cluster an operator deleted
    * must make every consumer drop its clients, and "I have heard nothing about it" is indistinguishable from
    * a healthy quiet cluster.
    */
  def diff(previous: RegistrySnapshot, current: RegistrySnapshot, at: Instant): List[SseEvent] =
    diffDtos(previous, current, at).map(encodeChange)

  private def changeDtos[F[_]: Async](registry: ClusterRegistry[F]): Stream[F, ClusterChangeDto] =
    registry.changes.zipWithPrevious
      .flatMap((previous, current) =>
        Stream
          .eval(Clock[F].realTimeInstant)
          .flatMap(now => Stream.emits(previous.toList.flatMap(diffDtos(_, current, now))))
      )

  private def diffDtos(
      previous: RegistrySnapshot,
      current: RegistrySnapshot,
      at: Instant
  ): List[ClusterChangeDto] = {
    val updated = current.profiles.toList.collect {
      case (id, profile) if !previous.profiles.get(id).contains(profile) =>
        ClusterChangeDto(id, profile.version.value, ClusterChangeDto.Updated, at)
    }

    val removed = previous.profiles.toList.collect {
      case (id, profile) if !current.profiles.contains(id) =>
        ClusterChangeDto(id, profile.version.value, ClusterChangeDto.Removed, at)
    }

    (updated ++ removed).sortBy(change => change.id.value)
  }

  private def encodeChange(change: ClusterChangeDto): SseEvent =
    SseEvent.data(ClusterStreamEndpoint.EventName, change.asJson)
}
