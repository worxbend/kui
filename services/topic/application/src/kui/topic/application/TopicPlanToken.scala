package kui.topic.application

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.Base64
import java.util.regex.Pattern
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import scala.util.control.NonFatal

import cats.effect.kernel.Sync

import kui.kernel.error.{ApplicationError, KuiError}
import kui.kernel.{ClusterId, Secret, TopicName}
import kui.security.RedeemedTokenCache
import kui.topic.domain.TopicMutation

/** The token that says "apply exactly the change the operator was shown" (ADR-045).
  *
  * It authorises nothing an operator could not do anyway. What it prevents is applying a *different* change
  * from the one on screen — because the client edited the numbers, because the cluster moved underneath the
  * plan, or because a second tab planned something else five minutes ago. The apply endpoints take only a
  * token and never a raw specification, so there is no path by which an unshown change can be made.
  *
  * The wire form is `base64url(payload) "." base64url(HMAC-SHA256(payload))`, and the payload is a
  * hand-written delimited line rather than a derived encoding, for the same reason the browse cursor's and
  * the offset-reset plan's are: it is a compatibility surface, and a renamed field must not silently
  * invalidate every token in flight.
  *
  * The signature is verified before the payload is parsed. A codec that parses first is one an attacker can
  * drive with a payload they never had to sign.
  *
  * ==Why this is not the consumer service's `PlanToken`==
  *
  * It signs a different subject — a cluster and a *topic*, plus an operation name — and rule A11 forbids this
  * service from seeing the consumer service's application layer, so there is no shared value available to
  * reuse. What is shared is the thing that must not drift: the key. Both take ADR-026's streaming cursor key,
  * so a deployment configures one secret and rotates one secret, and the two uses are kept apart by the
  * operation name inside the payload.
  */
trait TopicPlanToken[F[_]] {

  /** Signs one planned change.
    *
    * @param detail
    *   the resolved values the plan showed, canonically rendered by the caller. It is what makes the token a
    *   statement about *this* change and not merely about the operation: a partition plan's detail is the
    *   target count, so a token minted for "twelve" cannot be applied as "twenty".
    */
  def mint(
      cluster: ClusterId,
      topic: TopicName,
      operation: TopicMutation,
      detail: String,
      expiresAt: Instant,
      principal: String = ""
  ): F[String]

  /** `Left(KUI-VALIDATION)` for a bad signature, an expired token, a replayed token, a mismatched principal,
    * or one minted for another cluster, topic or operation. `Right` carries back the `detail` that was
    * signed.
    *
    * The failures are deliberately not distinguished: telling a caller which part of a forged token was wrong
    * is an oracle.
    */
  def verify(
      cluster: ClusterId,
      topic: TopicName,
      operation: TopicMutation,
      token: String,
      now: Instant,
      principal: String = ""
  ): F[Either[KuiError, String]]
}

object TopicPlanToken {

  private val Algorithm: String = "HmacSHA256"
  private val Version: String = "v1"
  private val VersionV2: String = "v2"
  private val Separator: Char = '.'
  private val SeparatorPattern: String = Pattern.quote(Separator.toString)
  private val Field: Char = '|'
  private val UrlEncoder: Base64.Encoder = Base64.getUrlEncoder.withoutPadding
  private val UrlDecoder: Base64.Decoder = Base64.getUrlDecoder

  /** How long a plan may be confirmed for. ADR-045 fixes five minutes: long enough to read a warning and
    * think about it, short enough that the cluster has probably not moved.
    */
  val Ttl: java.time.Duration = java.time.Duration.ofMinutes(5)

  /** Upper bound on an incoming token string before splitting, Base64-decoding, or computing HMAC-SHA256. */
  val MaxTokenLength: Int = 4096

  /** Minimum HMAC-SHA256 signing key length in bytes (256 bits, matching
    * `StreamingConfig.MinCursorKeyBytes`).
    */
  val MinKeyBytes: Int = 32

  /** Uses the existing cursor key (ADR-026): no new secret, and no new configuration for an operator to get
    * wrong.
    */
  def make[F[_]: Sync](key: Secret[Array[Byte]]): TopicPlanToken[F] = new Impl[F](key)

  /** Validates that `key` meets [[MinKeyBytes]] before constructing a token service. */
  def checked[F[_]: Sync](key: Secret[Array[Byte]]): F[TopicPlanToken[F]] =
    if key.value.length < MinKeyBytes then
      Sync[F].raiseError(
        new IllegalArgumentException(s"topic plan token signing key must be at least $MinKeyBytes bytes")
      )
    else Sync[F].pure(new Impl[F](key))

  final private class Impl[F[_]: Sync](key: Secret[Array[Byte]]) extends TopicPlanToken[F] {

    // Snapshot key bytes once at construction so later mutations to the caller's array cannot affect
    // signing/verification and an empty key never throws an uncaught IllegalArgumentException in verify.
    private val keySpec: Option[SecretKeySpec] =
      Option.when(key.value.nonEmpty)(new SecretKeySpec(key.value, Algorithm))

    // Security (SEC-11): single-use redemption cache prevents replaying a confirmed destructive plan token.
    private val redeemed: RedeemedTokenCache = new RedeemedTokenCache()

    def mint(
        cluster: ClusterId,
        topic: TopicName,
        operation: TopicMutation,
        detail: String,
        expiresAt: Instant,
        principal: String
    ): F[String] =
      keySpec match {
        case None =>
          Sync[F].raiseError(new IllegalArgumentException("topic plan token signing key must not be empty"))
        case Some(spec) =>
          Sync[F].delay {
            val bytes =
              render(cluster, topic, operation, detail, expiresAt, principal).getBytes(StandardCharsets.UTF_8)
            s"${encode(bytes)}$Separator${encode(signBytes(spec, bytes))}"
          }
      }

    def verify(
        cluster: ClusterId,
        topic: TopicName,
        operation: TopicMutation,
        token: String,
        now: Instant,
        principal: String
    ): F[Either[KuiError, String]] =
      if token.length > MaxTokenLength then Sync[F].pure(Left(invalid))
      else
        keySpec match {
          case None => Sync[F].pure(Left(invalid))
          case Some(spec) =>
            Sync[F].delay {
              val verified = for {
                parts <- splitToken(token)
                payloadBytes <- decode(parts.payload)
                mac <- decode(parts.signature)
                // Constant-time MAC check over raw decoded bytes, before UTF-8 decoding or parsing.
                _ <- Option.when(MessageDigest.isEqual(signBytes(spec, payloadBytes), mac))(())
                parsed <- parse(new String(payloadBytes, StandardCharsets.UTF_8))
                _ <- Option.when(
                  parsed.subject == subjectOf(cluster, topic) &&
                    parsed.operation == operation.operation &&
                    samePrincipal(principal, parsed.principal) &&
                    now.toEpochMilli <= parsed.expiresAt.toEpochMilli &&
                    redeemed.tryRedeem(token, parsed.expiresAt, now)
                )(())
              } yield parsed.detail

              verified.toRight(invalid)
            }
        }

    private def signBytes(spec: SecretKeySpec, payloadBytes: Array[Byte]): Array[Byte] = {
      val mac = Mac.getInstance(Algorithm)
      mac.init(spec)
      mac.doFinal(payloadBytes)
    }
  }

  final private case class TokenParts(payload: String, signature: String)

  final private case class ParsedPayload(
      subject: String,
      operation: String,
      principal: String,
      detail: String,
      expiresAt: Instant
  )

  private def samePrincipal(expected: String, actual: String): Boolean =
    MessageDigest.isEqual(
      expected.getBytes(StandardCharsets.UTF_8),
      actual.getBytes(StandardCharsets.UTF_8)
    )

  private def splitToken(token: String): Option[TokenParts] =
    token.split(SeparatorPattern, -1) match {
      case Array(payloadPart, signaturePart) => Some(TokenParts(payloadPart, signaturePart))
      case _ => None
    }

  private val invalid: KuiError =
    ApplicationError.Invalid(
      "this confirmation is no longer valid; ask for the change to be planned again and confirm the plan " +
        "that comes back",
      Nil
    )

  private def encode(bytes: Array[Byte]): String = UrlEncoder.encodeToString(bytes)

  private def decode(raw: String): Option[Array[Byte]] =
    try Some(UrlDecoder.decode(raw))
    catch { case NonFatal(_) => None }

  /** The cluster and topic a token is bound to, joined, so that a plan for `orders.v1` on staging cannot be
    * applied to `orders.v1` on production.
    *
    * A topic name cannot contain `/` — `TopicName`'s own pattern allows only letters, digits, `.`, `_` and
    * `-` — so the two halves cannot be confused by a name chosen to look like a pair.
    */
  private def subjectOf(cluster: ClusterId, topic: TopicName): String = s"${cluster.value}/${topic.value}"

  private def render(
      cluster: ClusterId,
      topic: TopicName,
      operation: TopicMutation,
      detail: String,
      expiresAt: Instant,
      principal: String
  ): String =
    if principal.isEmpty then
      List(Version, subjectOf(cluster, topic), operation.operation, detail, expiresAt.toEpochMilli.toString)
        .mkString(Field.toString)
    else
      List(
        VersionV2,
        subjectOf(cluster, topic),
        operation.operation,
        encode(principal.getBytes(StandardCharsets.UTF_8)),
        detail,
        expiresAt.toEpochMilli.toString
      ).mkString(Field.toString)

  /** `(subject, operation, principal, detail, expiry)`.
    *
    * Neither `version`, `subject` (`clusterId/topicName`), `operation`, `base64url(principal)`, nor `expiry`
    * (epoch millis) can contain `|`, while `detail` is caller-rendered and may be empty or contain `|`.
    */
  private def parse(payload: String): Option[ParsedPayload] = {
    val i1 = payload.indexOf(Field)
    val i2 = if i1 >= 0 then payload.indexOf(Field, i1 + 1) else -1
    val i3 = if i2 >= 0 then payload.indexOf(Field, i2 + 1) else -1
    val last = payload.lastIndexOf(Field)
    if i1 < 0 || i2 < 0 || i3 < 0 || last <= i3 then None
    else {
      val version = payload.substring(0, i1)
      val subject = payload.substring(i1 + 1, i2)
      val operation = payload.substring(i2 + 1, i3)
      val expiry = payload.substring(last + 1)
      if version == Version then {
        val detail = payload.substring(i3 + 1, last)
        expiry.toLongOption.map(millis =>
          ParsedPayload(subject, operation, "", detail, Instant.ofEpochMilli(millis))
        )
      } else if version == VersionV2 then {
        val i4 = payload.indexOf(Field, i3 + 1)
        if i4 < 0 || last <= i4 then None
        else {
          val principalEncoded = payload.substring(i3 + 1, i4)
          val detail = payload.substring(i4 + 1, last)
          for {
            principalBytes <- decode(principalEncoded)
            millis <- expiry.toLongOption
          } yield ParsedPayload(
            subject,
            operation,
            new String(principalBytes, StandardCharsets.UTF_8),
            detail,
            Instant.ofEpochMilli(millis)
          )
        }
      } else None
    }
  }
}
