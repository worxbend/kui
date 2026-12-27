package kui.consumer.application

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{DateTimeException, Instant}
import java.util.Base64
import java.util.regex.Pattern
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import scala.annotation.tailrec
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal

import cats.effect.kernel.Sync

import kui.consumer.domain.{PlannedPartition, ResetPlan, ResetScope, ResetSpec}
import kui.kernel.error.{ApplicationError, KuiError}
import kui.kernel.group.ResetTarget
import kui.kernel.{ClusterId, GroupId, Offset, PartitionId, Secret, TopicName}
import kui.security.RedeemedTokenCache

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

  def mint(cluster: ClusterId, plan: ResetPlan, expiresAt: Instant, principal: String = ""): F[String]

  /** `Left(KUI-VALIDATION)` for a bad signature, an expired or replayed token, a mismatched principal, or one
    * minted for another cluster or group.
    *
    * The failures are deliberately not distinguished in the message: telling a caller which part of a forged
    * token was wrong is an oracle. The log line distinguishes them; the response does not.
    */
  def verify(
      cluster: ClusterId,
      group: GroupId,
      token: String,
      now: Instant,
      principal: String = ""
  ): F[Either[KuiError, ResetPlan]]
}

object PlanToken {

  private val Algorithm: String = "HmacSHA256"
  private val VersionV1: String = "v1"
  private val VersionV2: String = "v2"
  private val VersionV3: String = "v3"
  private val Separator: Char = '.'
  private val Field: Char = '|'
  private val Entry: Char = ','
  private val Pair: Char = ':'
  private val SeparatorPattern: Pattern = Pattern.compile(Pattern.quote(Separator.toString))
  private val FieldPattern: Pattern = Pattern.compile(Pattern.quote(Field.toString))
  private val UrlEncoder: Base64.Encoder = Base64.getUrlEncoder.withoutPadding
  private val UrlDecoder: Base64.Decoder = Base64.getUrlDecoder

  /** Upper bound on an incoming token string before splitting, Base64-decoding, or computing HMAC-SHA256. */
  val MaxTokenLength: Int = 65536

  /** Uses the existing cursor key (ADR-026): no new secret, and no new configuration for an operator to get
    * wrong. The two uses are separated by the payload's own version prefix and by the binding it carries.
    */
  def make[F[_]: Sync](key: Secret[Array[Byte]]): PlanToken[F] = new Impl[F](key)

  final private class Impl[F[_]: Sync](key: Secret[Array[Byte]]) extends PlanToken[F] {

    // Snapshot key bytes eagerly at construction so later mutations to the caller's array cannot affect
    // signing/verification and an empty key never throws an uncaught IllegalArgumentException in verify.
    private val keySpec: Option[SecretKeySpec] =
      Option.when(key.value.nonEmpty)(new SecretKeySpec(key.value, Algorithm))

    // Security (SEC-11): single-use redemption cache prevents replaying a confirmed offset reset token.
    private val redeemed: RedeemedTokenCache = new RedeemedTokenCache()

    def mint(cluster: ClusterId, plan: ResetPlan, expiresAt: Instant, principal: String): F[String] =
      keySpec match {
        case None =>
          Sync[F].raiseError(new IllegalArgumentException("reset plan token signing key must not be empty"))
        case Some(spec) =>
          Sync[F].delay {
            val payloadBytes = render(plan, cluster, expiresAt, principal).getBytes(StandardCharsets.UTF_8)
            s"${encode(payloadBytes)}$Separator${encode(signBytes(spec, payloadBytes))}"
          }
      }

    def verify(
        cluster: ClusterId,
        group: GroupId,
        token: String,
        now: Instant,
        principal: String
    ): F[Either[KuiError, ResetPlan]] =
      if token.length > MaxTokenLength then Sync[F].pure(Left(invalid))
      else
        keySpec match {
          case None => Sync[F].pure(Left(invalid))
          case Some(spec) =>
            Sync[F].delay {
              SeparatorPattern.split(token, -1) match {
                case Array(payloadPart, signaturePart) =>
                  val payloadBytes = decode(payloadPart)
                  val signature = decode(signaturePart)

                  payloadBytes.zip(signature) match {
                    case Some((bytes, mac)) =>
                      // Constant-time MAC check over the raw decoded bytes, before UTF-8 decoding or parsing.
                      if !MessageDigest.isEqual(signBytes(spec, bytes), mac) then Left(invalid)
                      else {
                        val payload = new String(bytes, StandardCharsets.UTF_8)
                        parse(payload, cluster) match {
                          case Some((plan, tokenPrincipal, expiresAt))
                              if plan.group == group &&
                                plan.scope.topic.value.nonEmpty &&
                                samePrincipal(principal, tokenPrincipal) &&
                                !now.isAfter(expiresAt) &&
                                redeemed.tryRedeem(token, expiresAt, now) =>
                            Right(plan)
                          case _ => Left(invalid)
                        }
                      }
                    case None => Left(invalid)
                  }

                case _ => Left(invalid)
              }
            }
        }

    private def signBytes(spec: SecretKeySpec, payloadBytes: Array[Byte]): Array[Byte] = {
      val mac = Mac.getInstance(Algorithm)
      mac.init(spec)
      mac.doFinal(payloadBytes)
    }
  }

  private val invalid: KuiError =
    ApplicationError.Invalid(
      "the reset plan token is not valid; plan the reset again and confirm the plan it returns",
      Nil
    )

  private def encode(bytes: Array[Byte]): String = UrlEncoder.encodeToString(bytes)

  private def encodeUtf8(raw: String): String = encode(raw.getBytes(StandardCharsets.UTF_8))

  private def decode(raw: String): Option[Array[Byte]] =
    try {
      val bytes = UrlDecoder.decode(raw)
      // Security (SEC-11): reject non-canonical trailing Base64URL bits so callers cannot forge an alternate
      // string representation of the same MAC to bypass single-use RedeemedTokenCache.
      Option.when(encode(bytes) == raw)(bytes)
    } catch { case NonFatal(_) => None }

  private def decodeUtf8(raw: String): Option[String] =
    decode(raw).map(new String(_, StandardCharsets.UTF_8))

  private def samePrincipal(expected: String, actual: String): Boolean =
    MessageDigest.isEqual(
      expected.getBytes(StandardCharsets.UTF_8),
      actual.getBytes(StandardCharsets.UTF_8)
    )

  /** The canonical rendering. Partitions are already sorted by the planner, and re-sorted here, because the
    * token is only as good as the guarantee that the same plan renders to the same bytes.
    *
    * v2 base64url-encodes identifier fields individually so legal group ids carrying `/` or `|` round-trip
    * losslessly while keeping cluster and group bindings unambiguous. v3 additionally binds the minting
    * principal (SEC-11).
    */
  private def render(plan: ResetPlan, cluster: ClusterId, expiresAt: Instant, principal: String): String = {
    val offsets = plan.partitions
      .sortBy(_.partition.partition.value)
      .iterator
      .map(one => s"${one.partition.partition.value}$Pair${one.proposed.value}")
      .mkString(Entry.toString)

    if principal.isEmpty then
      List(
        VersionV2,
        encodeUtf8(cluster.value),
        encodeUtf8(plan.group.value),
        encodeUtf8(plan.scope.topic.value),
        plan.spec.target.wire,
        offsets,
        expiresAt.toEpochMilli.toString
      ).mkString(Field.toString)
    else
      List(
        VersionV3,
        encodeUtf8(cluster.value),
        encodeUtf8(plan.group.value),
        encodeUtf8(plan.scope.topic.value),
        plan.spec.target.wire,
        offsets,
        encodeUtf8(principal),
        expiresAt.toEpochMilli.toString
      ).mkString(Field.toString)
  }

  private def parse(payload: String, cluster: ClusterId): Option[(ResetPlan, String, Instant)] =
    // Pre-compiled literal `|` pattern with `-1` limit preserves an empty offsets field for a plan over no
    // partitions without recompiling a regex per call.
    FieldPattern.split(payload, -1).toList match {
      case VersionV3 :: clusterEncoded :: groupEncoded :: topicEncoded :: target :: offsets ::
          principalEncoded :: expiry :: Nil =>
        for {
          tokenCluster <- decodeUtf8(clusterEncoded)
          _ <- Option.when(tokenCluster == cluster.value)(())
          groupRaw <- decodeUtf8(groupEncoded)
          group <- GroupId.from(groupRaw).toOption
          topicRaw <- decodeUtf8(topicEncoded)
          topicName <- TopicName.from(topicRaw).toOption
          principal <- decodeUtf8(principalEncoded)
          spec <- specOf(target)
          expiresAt <- parseEpochMilli(expiry)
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
          principal,
          expiresAt
        )

      case VersionV2 :: clusterEncoded :: groupEncoded :: topicEncoded :: target :: offsets :: expiry :: Nil =>
        for {
          tokenCluster <- decodeUtf8(clusterEncoded)
          _ <- Option.when(tokenCluster == cluster.value)(())
          groupRaw <- decodeUtf8(groupEncoded)
          group <- GroupId.from(groupRaw).toOption
          topicRaw <- decodeUtf8(topicEncoded)
          topicName <- TopicName.from(topicRaw).toOption
          spec <- specOf(target)
          expiresAt <- parseEpochMilli(expiry)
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
          "",
          expiresAt
        )

      case VersionV1 :: qualified :: topic :: target :: offsets :: expiry :: Nil =>
        val prefix = s"${cluster.value}/"
        for {
          _ <- Option.when(qualified.startsWith(prefix))(())
          group <- GroupId.from(qualified.stripPrefix(prefix)).toOption
          topicName <- TopicName.from(topic).toOption
          spec <- specOf(target)
          expiresAt <- parseEpochMilli(expiry)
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
          "",
          expiresAt
        )

      case _ => None
    }

  private def parseEpochMilli(raw: String): Option[Instant] =
    raw.toLongOption.flatMap { millis =>
      try Some(Instant.ofEpochMilli(millis))
      catch { case _: DateTimeException => None }
    }

  private def parseOffsets(topic: TopicName, raw: String): Option[List[PlannedPartition]] =
    if raw.isEmpty then Some(Nil)
    else {
      val len = raw.length

      @tailrec
      def loop(
          start: Int,
          seen: Set[PartitionId],
          accRev: List[PlannedPartition]
      ): Option[List[PlannedPartition]] = {
        val comma = raw.indexOf(Entry, start)
        val end = if comma < 0 then len else comma
        val colon = raw.indexOf(Pair, start)
        if colon <= start || colon >= end - 1 then None
        else {
          val nextColon = raw.indexOf(Pair, colon + 1)
          if nextColon >= 0 && nextColon < end then None
          else {
            val parsed =
              for {
                number <- raw.substring(start, colon).toIntOption
                at <- raw.substring(colon + 1, end).toLongOption
                id <- PartitionId.from(number).toOption
                _ <- Option.when(!seen.contains(id))(())
                value <- Offset.from(at).toOption
              } yield PlannedPartition(kui.kernel.TopicPartition(topic, id), None, value, None)

            parsed match {
              case None => None
              case Some(planned) =>
                val nextSeen = seen + planned.partition.partition
                val nextAcc = planned :: accRev
                if comma < 0 then Some(nextAcc.reverse)
                else loop(comma + 1, nextSeen, nextAcc)
            }
          }
        }
      }

      loop(0, Set.empty, Nil)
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
