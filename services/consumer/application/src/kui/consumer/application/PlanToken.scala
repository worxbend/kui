package kui.consumer.application

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.Base64
import java.util.regex.Pattern
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import scala.concurrent.duration.Duration
import scala.util.control.NonFatal

import cats.effect.kernel.Sync
import cats.syntax.all.*

import kui.consumer.domain.{PlannedPartition, ResetPlan, ResetScope, ResetSpec}
import kui.kernel.error.{ApplicationError, KuiError}
import kui.kernel.group.ResetTarget
import kui.kernel.{ClusterId, GroupId, Offset, PartitionId, Secret, TopicName}

/** The token that says "apply exactly the offsets the operator was shown" (ADR-045).
  *
  * It authorises nothing an operator could not do anyway. What it prevents is applying a *different* set of
  * offsets from the ones on screen — because the client edited them, because the cluster moved underneath the
  * plan, or because a second tab planned something else five minutes ago. The apply endpoint takes only a
  * token and never a raw spec, so there is no path by which an unshown offset can be written.
  *
  * The wire form is `base64url(payload) "." base64url(HMAC-SHA256(payload))`, and the payload is a
  * hand-written delimited line rather than a derived encoding, for the same reason the browse cursor's is: it
  * is a compatibility surface, and a renamed field must not silently invalidate every token in flight.
  *
  * The signature is verified before the payload is parsed. A codec that parses first is one an attacker can
  * drive with a payload they never had to sign.
  */
trait PlanToken[F[_]] {

  def mint(cluster: ClusterId, plan: ResetPlan, expiresAt: Instant): F[String]

  /** `Left(KUI-VALIDATION)` for a bad signature, an expired token, or one minted for another cluster or
    * group.
    *
    * The three are deliberately not distinguished in the message: telling a caller which part of a forged
    * token was wrong is an oracle. The log line distinguishes them; the response does not.
    */
  def verify(cluster: ClusterId, group: GroupId, token: String, now: Instant): F[Either[KuiError, ResetPlan]]
}

object PlanToken {

  private val Algorithm: String = "HmacSHA256"
  private val VersionV1: String = "v1"
  private val VersionV2: String = "v2"
  private val Separator: Char = '.'
  private val Field: Char = '|'
  private val Entry: Char = ','
  private val Pair: Char = ':'
  private val SeparatorRegex: String = Pattern.quote(Separator.toString)
  private val FieldRegex: String = Pattern.quote(Field.toString)
  private val EntryRegex: String = Pattern.quote(Entry.toString)
  private val PairRegex: String = Pattern.quote(Pair.toString)

  /** Uses the existing cursor key (ADR-026): no new secret, and no new configuration for an operator to get
    * wrong. The two uses are separated by the payload's own version prefix and by the binding it carries.
    */
  def make[F[_]: Sync](key: Secret[Array[Byte]]): PlanToken[F] = new Impl[F](key)

  final private class Impl[F[_]: Sync](key: Secret[Array[Byte]]) extends PlanToken[F] {

    def mint(cluster: ClusterId, plan: ResetPlan, expiresAt: Instant): F[String] =
      Sync[F].delay {
        val payload = render(plan, cluster, expiresAt)
        val encoded = encode(payload.getBytes(StandardCharsets.UTF_8))
        s"$encoded$Separator${encode(sign(payload))}"
      }

    def verify(
        cluster: ClusterId,
        group: GroupId,
        token: String,
        now: Instant
    ): F[Either[KuiError, ResetPlan]] =
      Sync[F].delay {
        token.split(SeparatorRegex, -1) match {
          case Array(payloadPart, signaturePart) =>
            val payloadBytes = decode(payloadPart)
            val signature = decode(signaturePart)

            payloadBytes.zip(signature) match {
              case Some((bytes, mac)) =>
                val payload = new String(bytes, StandardCharsets.UTF_8)

                // Constant-time, and before any parsing.
                if !MessageDigest.isEqual(sign(payload), mac) then Left(invalid)
                else
                  parse(payload, cluster) match {
                    case Some((plan, expiresAt))
                        if plan.group == group && plan.scope.topic.value.nonEmpty && !now.isAfter(
                          expiresAt
                        ) =>
                      Right(plan)
                    case _ => Left(invalid)
                  }
              case None => Left(invalid)
            }

          case _ => Left(invalid)
        }
      }

    private def sign(payload: String): Array[Byte] = {
      val mac = Mac.getInstance(Algorithm)
      mac.init(new SecretKeySpec(key.value, Algorithm))
      mac.doFinal(payload.getBytes(StandardCharsets.UTF_8))
    }
  }

  private val invalid: KuiError =
    ApplicationError.Invalid(
      "the reset plan token is not valid; plan the reset again and confirm the plan it returns",
      Nil
    )

  private def encode(bytes: Array[Byte]): String = Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)

  private def encodeUtf8(raw: String): String = encode(raw.getBytes(StandardCharsets.UTF_8))

  private def decode(raw: String): Option[Array[Byte]] =
    try Some(Base64.getUrlDecoder.decode(raw))
    catch { case NonFatal(_) => None }

  private def decodeUtf8(raw: String): Option[String] =
    decode(raw).map(new String(_, StandardCharsets.UTF_8))

  /** The canonical rendering. Partitions are already sorted by the planner, and re-sorted here, because the
    * token is only as good as the guarantee that the same plan renders to the same bytes.
    *
    * v2 base64url-encodes identifier fields individually so legal group ids carrying `/` or `|` round-trip
    * losslessly while keeping cluster and group bindings unambiguous.
    */
  private def render(plan: ResetPlan, cluster: ClusterId, expiresAt: Instant): String = {
    val offsets = plan.partitions
      .sortBy(_.partition.partition.value)
      .map(one => s"${one.partition.partition.value}$Pair${one.proposed.value}")
      .mkString(Entry.toString)

    List(
      VersionV2,
      encodeUtf8(cluster.value),
      encodeUtf8(plan.group.value),
      encodeUtf8(plan.scope.topic.value),
      plan.spec.target.wire,
      offsets,
      expiresAt.toEpochMilli.toString
    ).mkString(Field.toString)
  }

  private def parse(payload: String, cluster: ClusterId): Option[(ResetPlan, Instant)] =
    // `split(String)` is a regex split and `|` is alternation, so the delimiter is quoted. Quoting
    // rather than using the `Char` overload keeps the `-1` limit, which is what preserves an empty
    // offsets field for a plan over no partitions.
    payload.split(FieldRegex, -1).toList match {
      case VersionV2 :: clusterEncoded :: groupEncoded :: topicEncoded :: target :: offsets :: expiry :: Nil =>
        for {
          tokenCluster <- decodeUtf8(clusterEncoded)
          _ <- Option.when(tokenCluster == cluster.value)(())
          groupRaw <- decodeUtf8(groupEncoded)
          group <- GroupId.from(groupRaw).toOption
          topicRaw <- decodeUtf8(topicEncoded)
          topicName <- TopicName.from(topicRaw).toOption
          spec <- specOf(target)
          expiresAt <- expiry.toLongOption.map(Instant.ofEpochMilli)
          planned <- parseOffsets(topicName, offsets)
        } yield (
          ResetPlan(
            group = group,
            scope = ResetScope(topicName, planned.map(_.partition).toSet),
            // The spec is carried by name only: what is applied is the offsets, and re-resolving a
            // spec at apply time is precisely the thing this token exists to prevent.
            spec = spec,
            partitions = planned,
            warnings = Nil,
            computedAt = Instant.EPOCH
          ),
          expiresAt
        )

      case VersionV1 :: qualified :: topic :: target :: offsets :: expiry :: Nil =>
        val prefix = s"${cluster.value}/"
        for {
          _ <- Option.when(qualified.startsWith(prefix))(())
          group <- GroupId.from(qualified.stripPrefix(prefix)).toOption
          topicName <- TopicName.from(topic).toOption
          spec <- specOf(target)
          expiresAt <- expiry.toLongOption.map(Instant.ofEpochMilli)
          planned <- parseOffsets(topicName, offsets)
        } yield (
          ResetPlan(
            group = group,
            scope = ResetScope(topicName, planned.map(_.partition).toSet),
            spec = spec,
            partitions = planned,
            warnings = Nil,
            computedAt = Instant.EPOCH
          ),
          expiresAt
        )

      case _ => None
    }

  private def parseOffsets(topic: TopicName, raw: String): Option[List[PlannedPartition]] =
    if raw.isEmpty then Some(Nil)
    else
      raw
        .split(EntryRegex, -1)
        .toList
        .traverse { entry =>
          entry.split(PairRegex, -1) match {
            case Array(partition, offset) =>
              for {
                number <- partition.toIntOption
                at <- offset.toLongOption
                id <- PartitionId.from(number).toOption
                value <- Offset.from(at).toOption
              } yield PlannedPartition(kui.kernel.TopicPartition(topic, id), None, value, None)
            case _ => None
          }
        }

  private def specOf(wire: String): Option[ResetSpec] =
    ResetTarget.from(wire).toOption.map {
      case ResetTarget.Earliest => ResetSpec.ToEarliest
      case ResetTarget.Latest => ResetSpec.ToLatest
      case ResetTarget.Timestamp => ResetSpec.ToTimestamp(Instant.EPOCH)
      case ResetTarget.Offset => ResetSpec.ToOffsets(Map.empty)
      case ResetTarget.ShiftBy => ResetSpec.ShiftBy(0L)
      case ResetTarget.Duration => ResetSpec.ByDuration(Duration.Zero)
    }

  /** The value the token binds to a cluster: the id and the group, joined. */
  def qualify(cluster: ClusterId, group: GroupId): String = s"${cluster.value}/${group.value}"
}
