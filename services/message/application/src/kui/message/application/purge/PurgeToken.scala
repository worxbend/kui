package kui.message.application.purge

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant

import scala.annotation.unused
import scala.util.Try

import cats.Functor
import cats.effect.kernel.Sync
import cats.syntax.all.*

import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName}
import kui.message.application.SignedEnvelope
import kui.message.domain.PlannedPurge
import kui.security.RedeemedTokenCache

/** Authenticated payload recovered from a [[PurgeToken]] after HMAC, expiry, cluster, and topic verification.
  *
  * Carrying `topicId` out lets `PurgeUseCase.apply` verify the token completely before issuing a live Kafka
  * `describeTopics` RPC, and then compare the signed `topicId` against the broker's current topic UUID.
  */
final case class VerifiedPurgeToken(partitions: List[PlannedPurge], topicId: String)

object VerifiedPurgeToken {
  given CanEqual[VerifiedPurgeToken, VerifiedPurgeToken] = CanEqual.derived
}

/** The token that says "delete exactly the records the operator was shown" (ADR-045).
  *
  * It carries the per-partition offsets the plan resolved, so the apply step writes those and never a
  * recomputation. That distinction is the whole point on this operation: between the plan and the confirm,
  * producers keep writing, and a purge that re-read the end offsets at apply time would delete records that
  * arrived after the operator read the number — which is precisely what they did not agree to.
  *
  * The wire form is `base64url(payload) "." base64url(HMAC-SHA256(payload))`, the payload is a hand-written
  * delimited line, and the signature is verified before the payload is parsed. All three for the reasons the
  * browse cursor's codec gives, next door: a token is a compatibility surface, and a codec that parses before
  * it verifies is one an attacker can drive with a payload they never had to sign.
  *
  * The key is `kui.streaming.cursorKey`, which this service already holds for browse cursors (ADR-026). One
  * secret, one rotation procedure, and the two uses kept apart by the payload's version prefix and by the
  * operation name inside it.
  */
trait PurgeToken[F[_]] {

  /** Maximum encoded token length this instance accepts during verification and permits during
    * [[mintChecked]]. Implementations with a custom size bound should override this so minting and
    * verification enforce the exact same limit.
    */
  def maxBytes: Int = PurgeToken.DefaultMaxBytes

  def mint(
      cluster: ClusterId,
      topic: TopicName,
      partitions: List[PlannedPurge],
      expiresAt: Instant,
      topicId: String = "",
      principal: String = ""
  ): F[String]

  /** Mints a purge token and verifies its encoded length fits within [[maxBytes]], matching the bound
    * enforced by [[verify]] and [[verifyClaims]].
    *
    * Returns `Left(KUI-INVALID-STATE)` instead of emitting an oversized token that confirmation would always
    * reject.
    */
  def mintChecked(
      cluster: ClusterId,
      topic: TopicName,
      partitions: List[PlannedPurge],
      expiresAt: Instant,
      topicId: String = "",
      principal: String = ""
  )(using Functor[F]): F[Either[KuiError, String]] =
    Functor[F].map(mint(cluster, topic, partitions, expiresAt, topicId, principal)) { encoded =>
      PurgeToken.checkSize(encoded, partitions.size, maxBytes)
    }

  /** `Left(KUI-VALIDATION)` for a bad signature, an expired or replayed token, a mismatched principal, or one
    * minted for another cluster or topic. `Right` carries the offsets that were signed.
    *
    * The failures are deliberately not distinguished in the message: telling a caller which part of a forged
    * token was wrong is an oracle.
    */
  def verify(
      cluster: ClusterId,
      topic: TopicName,
      token: String,
      now: Instant,
      topicId: String = "",
      principal: String = ""
  ): F[Either[KuiError, List[PlannedPurge]]]

  /** Verifies length, HMAC signature, expiry, cluster, topic, principal, and single-use redemption without
    * requiring the live topic UUID first, returning both the signed partition plan and the signed `topicId`
    * for caller-side comparison against the broker.
    *
    * The default delegates to [[verify]] with an empty `topicId` and returns `VerifiedPurgeToken(_, "")`
    * solely for source and binary compatibility with legacy test doubles. Implementers supporting topic-UUID
    * binding (such as [[PurgeUseCase.apply]]) **must** override `verifyClaims` to recover and return the
    * signed `topicId`.
    */
  def verifyClaims(
      cluster: ClusterId,
      topic: TopicName,
      token: String,
      now: Instant,
      principal: String = ""
  )(using Functor[F]): F[Either[KuiError, VerifiedPurgeToken]] =
    Functor[F].map(verify(cluster, topic, token, now, "", principal))(_.map(VerifiedPurgeToken(_, "")))
}

object PurgeToken {

  /** Maximum accepted raw token length before splitting or Base64 decoding, matching `CursorCodec`. */
  val DefaultMaxBytes: Int = SignedEnvelope.DefaultMaxBytes

  private val Version: String = "v2"
  private val VersionV3: String = "v3"
  private val Operation: String = "message.purge"
  private val Field: Char = '|'
  private val Entry: Char = ','
  private val Pair: Char = ':'
  private val SubjectSeparator: Char = '/'

  /** How long a plan may be confirmed for. ADR-045 fixes five minutes. */
  val Ttl: java.time.Duration = java.time.Duration.ofMinutes(5)

  def make[F[_]: Sync](key: Secret[Array[Byte]]): PurgeToken[F] = make(key, DefaultMaxBytes)

  def make[F[_]: Sync](key: Secret[Array[Byte]], maxBytes: Int): PurgeToken[F] =
    new Impl[F](key, maxBytes)

  final private class Impl[F[_]: Sync](key: Secret[Array[Byte]], override val maxBytes: Int)
      extends PurgeToken[F] {

    private val envelope: SignedEnvelope =
      SignedEnvelope.make(key, maxBytes, "purge token signing key must not be empty")

    // Security (SEC-11): single-use redemption cache prevents replaying a confirmed purge token.
    private val redeemed: RedeemedTokenCache = new RedeemedTokenCache()

    def mint(
        cluster: ClusterId,
        topic: TopicName,
        partitions: List[PlannedPurge],
        expiresAt: Instant,
        topicId: String,
        principal: String
    ): F[String] =
      Sync[F].delay(mintSync(cluster, topic, partitions, expiresAt, topicId, principal))

    override def mintChecked(
        cluster: ClusterId,
        topic: TopicName,
        partitions: List[PlannedPurge],
        expiresAt: Instant,
        topicId: String,
        principal: String
    )(using @unused F: Functor[F]): F[Either[KuiError, String]] =
      Sync[F].delay {
        for {
          expiresAtMillis <- PurgeToken.validateForMint(partitions, expiresAt)
          encoded = envelope.sealUtf8(render(cluster, topic, partitions, expiresAtMillis, topicId, principal))
          checked <- PurgeToken.checkSize(encoded, partitions.size, maxBytes)
        } yield checked
      }

    private def mintSync(
        cluster: ClusterId,
        topic: TopicName,
        partitions: List[PlannedPurge],
        expiresAt: Instant,
        topicId: String,
        principal: String
    ): String =
      envelope.sealUtf8(render(cluster, topic, partitions, expiresAt.toEpochMilli, topicId, principal))

    def verify(
        cluster: ClusterId,
        topic: TopicName,
        token: String,
        now: Instant,
        topicId: String,
        principal: String
    ): F[Either[KuiError, List[PlannedPurge]]] =
      Sync[F].delay(verifySync(cluster, topic, token, now, Some(topicId), principal).map(_.partitions))

    override def verifyClaims(
        cluster: ClusterId,
        topic: TopicName,
        token: String,
        now: Instant,
        principal: String
    )(using Functor[F]): F[Either[KuiError, VerifiedPurgeToken]] =
      Sync[F].delay(verifySync(cluster, topic, token, now, None, principal))

    private def verifySync(
        cluster: ClusterId,
        topic: TopicName,
        token: String,
        now: Instant,
        expectedTopicId: Option[String],
        principal: String
    ): Either[KuiError, VerifiedPurgeToken] = {
      // Collapse all envelope and claim verification failures into one non-oracular error.
      val verified =
        for {
          bytes <- envelope.verify(token).toOption
          parsed <- parse(new String(bytes, StandardCharsets.UTF_8))
          _ <- Option.when(!now.isAfter(parsed.expiresAt))(())
          subject <- parseSubject(parsed.subject)
          _ <- Option.when(
            subject.cluster == cluster.value &&
              subject.topic == topic.value &&
              expectedTopicId.forall(_ == subject.topicId) &&
              samePrincipal(principal, parsed.principal) &&
              redeemed.tryRedeem(token, parsed.expiresAt, now)
          )(())
        } yield VerifiedPurgeToken(parsed.partitions, subject.topicId)

      verified.toRight(InvalidToken)
    }
  }

  private[purge] def checkSize(
      encoded: String,
      partitionCount: Int,
      limit: Int
  ): Either[KuiError, String] =
    if encoded.length <= limit then Right(encoded)
    else
      Left(
        ApplicationError.Refused(
          ErrorCode.InvalidState,
          s"this topic has too many non-empty partitions ($partitionCount) to fit in one purge " +
            s"confirmation token (exceeds $limit bytes)"
        )
      )

  private[purge] val InvalidToken: KuiError =
    ApplicationError.Invalid(
      "this purge confirmation is not valid; ask for the purge to be planned again and confirm the plan " +
        "that comes back",
      Nil
    )

  final private case class ParsedPayload(
      subject: String,
      partitions: List[PlannedPurge],
      principal: String,
      expiresAt: Instant
  )
  final private case class ParsedSubject(cluster: String, topic: String, topicId: String)

  private def samePrincipal(expected: String, actual: String): Boolean =
    MessageDigest.isEqual(
      expected.getBytes(StandardCharsets.UTF_8),
      actual.getBytes(StandardCharsets.UTF_8)
    )

  /** A topic name cannot contain `/` — `TopicName`'s own pattern allows only letters, digits, `.`, `_` and
    * `-` — so a cluster and a topic can be joined without a name chosen to look like a pair confusing them.
    */
  private def subjectOf(cluster: ClusterId, topic: TopicName, topicId: String): String =
    s"${cluster.value}/${topic.value}/${SignedEnvelope.encodeBase64Url(topicId.getBytes(StandardCharsets.UTF_8))}"

  private def parseSubject(subject: String): Option[ParsedSubject] =
    SignedEnvelope.splitLiteral(subject, SubjectSeparator) match {
      case cluster :: topic :: encodedTopicId :: Nil =>
        SignedEnvelope
          .decodeBase64Url(encodedTopicId)
          .map(bytes => ParsedSubject(cluster, topic, new String(bytes, StandardCharsets.UTF_8)))
      case _ => None
    }

  /** Validates the partition plan and expiry before signing so [[PurgeToken.mintChecked]] never mints a token
    * that [[parse]] / [[parseOffsets]] would reject or throws `ArithmeticException` on extreme `expiresAt`.
    */
  private def validateForMint(
      partitions: List[PlannedPurge],
      expiresAt: Instant
  ): Either[KuiError, Long] =
    for {
      _ <- partitions.foldLeftM(Set.empty[PartitionId]) { (seen, one) =>
        if seen.contains(one.partition) then
          Left(
            ApplicationError.Invalid(
              s"purge plan contains duplicate partition ${one.partition.value}",
              List(FieldError.of("partitions", "each partition may appear at most once"))
            )
          )
        else if one.highWatermark.value < one.lowWatermark.value then
          Left(
            ApplicationError.Invalid(
              s"purge plan partition ${one.partition.value} has highWatermark " +
                s"(${one.highWatermark.value}) before lowWatermark (${one.lowWatermark.value})",
              List(FieldError.of("partitions", "highWatermark must be greater than or equal to lowWatermark"))
            )
          )
        else Right(seen + one.partition)
      }
      expiresAtMillis <- Try(expiresAt.toEpochMilli).toEither.leftMap(_ =>
        ApplicationError.Invalid(
          "purge token expiry timestamp is outside the supported epoch-millisecond range",
          List(FieldError.of("expiresAt", "an instant representable in epoch milliseconds"))
        )
      )
    } yield expiresAtMillis

  /** The canonical rendering. Partitions are sorted, because the token is only as good as the guarantee that
    * the same plan renders to the same bytes.
    *
    * Each entry is `partition:low:high`, and the low watermark is in there for the receipt's sake: after the
    * purge the topic's start offset *is* the high watermark, so the number of records that were destroyed can
    * no longer be read off the cluster. The token is the only remaining record of it.
    */
  private def render(
      cluster: ClusterId,
      topic: TopicName,
      partitions: List[PlannedPurge],
      expiresAtMillis: Long,
      topicId: String,
      principal: String
  ): String = {
    val rendered = partitions
      .sortBy(_.partition.value)
      .map(one => s"${one.partition.value}$Pair${one.lowWatermark.value}$Pair${one.highWatermark.value}")
      .mkString(Entry.toString)

    if principal.isEmpty then
      List(Version, subjectOf(cluster, topic, topicId), Operation, rendered, expiresAtMillis.toString)
        .mkString(Field.toString)
    else
      List(
        VersionV3,
        subjectOf(cluster, topic, topicId),
        Operation,
        rendered,
        SignedEnvelope.encodeBase64Url(principal.getBytes(StandardCharsets.UTF_8)),
        expiresAtMillis.toString
      ).mkString(Field.toString)
  }

  /** Literal single-character splitting keeps `-1` trailing-empty semantics — preserving an empty offsets
    * field on a plan over a topic that is already empty — without compiling a regex per field or partition.
    */
  private def parse(payload: String): Option[ParsedPayload] =
    SignedEnvelope.splitLiteral(payload, Field) match {
      case version :: subject :: operation :: offsets :: expiry :: Nil
          if version == Version && operation == Operation =>
        for {
          expiresAt <- expiry.toLongOption.map(Instant.ofEpochMilli)
          parsed <- parseOffsets(offsets)
        } yield ParsedPayload(subject, parsed, "", expiresAt)
      case version :: subject :: operation :: offsets :: principalEncoded :: expiry :: Nil
          if version == VersionV3 && operation == Operation =>
        for {
          principalBytes <- SignedEnvelope.decodeBase64Url(principalEncoded)
          expiresAt <- expiry.toLongOption.map(Instant.ofEpochMilli)
          parsed <- parseOffsets(offsets)
        } yield ParsedPayload(subject, parsed, new String(principalBytes, StandardCharsets.UTF_8), expiresAt)
      case _ => None
    }

  private def parseOffsets(raw: String): Option[List[PlannedPurge]] =
    if raw.isEmpty then Some(Nil)
    else
      SignedEnvelope
        .splitLiteral(raw, Entry)
        .foldLeftM((Set.empty[PartitionId], List.empty[PlannedPurge])) { case ((seen, acc), entry) =>
          SignedEnvelope.splitLiteral(entry, Pair) match {
            case partition :: low :: high :: Nil =>
              for {
                number <- partition.toIntOption
                start <- low.toLongOption
                end <- high.toLongOption
                id <- PartitionId.from(number).toOption.filterNot(seen.contains)
                from <- Offset.from(start).toOption
                to <- Offset.from(end).toOption.filter(_.value >= from.value)
              } yield (seen + id, PlannedPurge(id, from, to) :: acc)
            case _ => None
          }
        }
        .map((_, parsed) => parsed.reverse)
}
