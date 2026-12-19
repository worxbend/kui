package kui.consumer.application

import java.nio.charset.StandardCharsets
import java.util.Base64

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.Temporal
import cats.syntax.all.*

import kui.consumer.domain.GroupSummary
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId}

/** Opaque to the client, meaningful to the server.
  *
  * `<clusterId>:<snapshotVersion>`, base64url'd. Not signed: it carries no authority, and the worst a forged
  * one can do is make the server send a full payload. That is deliberate — a token that needed the cursor key
  * would need key distribution for what is only a polling hint.
  *
  * A server-issued token rather than the browser's own `lastUpdate` timestamp, which is what the reference
  * product sends back. A client's clock is not a version: skew in one direction silently drops updates and in
  * the other replays them, and neither is visible to anyone (DEVPLAN §10 D9).
  */
opaque type LagToken = String

object LagToken {

  def of(cluster: ClusterId, version: Long): LagToken =
    Base64.getUrlEncoder.withoutPadding
      .encodeToString(s"${cluster.value}:$version".getBytes(StandardCharsets.UTF_8))

  def parse(raw: String): Option[(ClusterId, Long)] =
    scala.util
      .Try(new String(Base64.getUrlDecoder.decode(raw), StandardCharsets.UTF_8))
      .toOption
      .flatMap { decoded =>
        decoded.lastIndexOf(':') match {
          case -1 => None
          case at =>
            val (id, version) = (decoded.take(at), decoded.drop(at + 1))
            version.toLongOption.flatMap(v => ClusterId.from(id).toOption.map(_ -> v))
        }
      }

  def unsafe(raw: String): LagToken = raw

  extension (token: LagToken) def value: String = token

  given CanEqual[LagToken, LagToken] = CanEqual.derived
}

final case class LagUpdate(
    groupId: GroupId,
    totalLag: Option[Long],
    pace: Option[Double],
    state: GroupState,
    memberCount: Int
)

object LagUpdate {

  def of(summary: GroupSummary): LagUpdate =
    LagUpdate(summary.groupId, summary.totalLag, summary.pace, summary.state, summary.memberCount)

  given CanEqual[LagUpdate, LagUpdate] = CanEqual.derived
}

final case class LagPollView(
    changed: List[LagUpdate],
    /** Groups the caller asked about that are no longer on the cluster.
      *
      * Named, so the row is removed rather than frozen at its last value. The reference product freezes them,
      * which is why a deleted group lingers on its screen showing the lag it had when it died.
      */
    gone: List[GroupId],
    token: LagToken,
    /** How long the client should wait before asking again — the snapshot interval normally, and the
      * capability's `suggestedPollIntervalMs` when this service is degraded.
      */
    nextPollMs: Long,
    /** True when everything was sent because the token could not be used. The client resets its trend history
      * rather than drawing a line across a gap it cannot see.
      */
    full: Boolean
)

trait LagPollUseCase[F[_]] {

  /** `groups` empty means every group in the snapshot.
    *
    * An absent, unparseable, foreign or too-old token is answered with a full payload and a fresh token —
    * never with an error. A client that has been asleep must be able to resynchronise without special-casing
    * an error code, and a polling hint is not worth a failure mode.
    */
  def poll(
      cluster: ClusterId,
      groups: Set[GroupId],
      since: Option[String]
  ): F[Either[KuiError, LagPollView]]
}

object LagPollUseCase {

  val Operation: String = "kui.consumer.lag"

  def make[F[_]: Temporal](
      snapshots: GroupSnapshots[F],
      refreshInterval: FiniteDuration,
      degradedHint: F[Option[Long]]
  ): LagPollUseCase[F] =
    new LagPollUseCase[F] {

      def poll(
          cluster: ClusterId,
          groups: Set[GroupId],
          since: Option[String]
      ): F[Either[KuiError, LagPollView]] =
        snapshots.of(cluster).flatMap {
          case None =>
            ApplicationError
              .NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)
              .asLeft[LagPollView]
              .pure[F]

          case Some(cell) =>
            for {
              snapshot <- cell.get
              previous <- snapshots.previousOf(cluster)
              hint <- degradedHint
              current = snapshot.value.getOrElse(GroupSnapshot.empty(java.time.Instant.EPOCH))
              parsed = since.flatMap(LagToken.parse)
              // A token from another cluster, one more than a pass old, or one whose matching previous
              // snapshot is absent or concurrently shifted by a newer refresh is answered in full: the
              // one previous snapshot is all that is kept, and a client that has been away longer (or raced
              // a refresh) is better served by everything than by a delta computed against the wrong pass.
              usable =
                parsed.exists((id, version) => id == cluster && version == current.version - 1L) &&
                  previous.exists(_.version == current.version - 1L)
              caughtUp = parsed.exists((id, version) => id == cluster && version == current.version)
              (changed, gone) =
                if caughtUp then (Nil, Nil)
                else if usable then diff(previous, current, groups)
                else diff(None, current, groups)
            } yield LagPollView(
              changed = changed,
              gone = gone,
              token = LagToken.of(cluster, current.version),
              nextPollMs = hint.getOrElse(refreshInterval.toMillis),
              full = !usable && !caughtUp
            ).asRight[KuiError]
        }
    }

  /** The delta between two passes, restricted to the groups the caller asked about.
    *
    * Pure, so the rule is asserted directly rather than through a snapshot rig. A group is "changed" when any
    * of the four numbers on its row moved; a group present before and absent now is `gone`, which is what
    * lets a client remove the row instead of leaving it frozen.
    */
  def diff(
      previous: Option[GroupSnapshot],
      current: GroupSnapshot,
      groups: Set[GroupId]
  ): (List[LagUpdate], List[GroupId]) =
    previous match {
      case None =>
        val changed =
          if groups.isEmpty then current.summariesById.valuesIterator.map(LagUpdate.of).toList
          else groups.iterator.flatMap(current.summariesById.get).map(LagUpdate.of).toList

        (changed.sortBy(_.groupId.value), Nil)

      case Some(before) =>
        val currentById = current.summariesById
        val beforeById = before.summariesById

        if groups.isEmpty then {
          val changed = currentById.valuesIterator
            .collect {
              case curr if !beforeById.get(curr.groupId).exists(unchanged(_, curr)) => LagUpdate.of(curr)
            }
            .toList
            .sortBy(_.groupId.value)
          val gone = beforeById.keysIterator
            .filterNot(currentById.contains)
            .toList
            .sortBy(_.value)

          (changed, gone)
        } else {
          val changed = List.newBuilder[LagUpdate]
          val gone = List.newBuilder[GroupId]

          groups.foreach { id =>
            currentById.get(id) match {
              case Some(curr) =>
                if !beforeById.get(id).exists(unchanged(_, curr)) then {
                  val _ = changed.addOne(LagUpdate.of(curr))
                }
              case None =>
                if beforeById.contains(id) then {
                  val _ = gone.addOne(id)
                }
            }
          }

          (changed.result().sortBy(_.groupId.value), gone.result().sortBy(_.value))
        }
    }

  private def unchanged(before: GroupSummary, after: GroupSummary): Boolean =
    before.totalLag == after.totalLag &&
      before.pace == after.pace &&
      before.state == after.state &&
      before.memberCount == after.memberCount
}
