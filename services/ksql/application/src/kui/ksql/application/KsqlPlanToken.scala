package kui.ksql.application

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.Base64
import java.util.regex.Pattern
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import scala.util.control.NonFatal

import cats.effect.kernel.Sync

import kui.kernel.error.{ApplicationError, FieldError, KuiError}
import kui.kernel.{ClusterId, Secret}
import kui.security.RedeemedTokenCache
import kui.security.audit.MutationKind

/** The token that says "run exactly the statement the operator was shown" (ADR-045).
  *
  * It authorises nothing an operator could not do anyway. What it prevents is running a *different* statement
  * from the one whose consequences were on screen — because the client edited the text after the warning was
  * shown, because a second tab planned something else five minutes ago, or because a script replayed a token
  * against new text.
  *
  * ==Why the statement travels with the token, where `TopicPlanToken`'s subject is a name==
  *
  * `services/topic` signs a cluster, a topic and an operation, and its apply endpoints then take **only** a
  * token: everything the operation will do was fixed when the plan was computed. A statement editor cannot
  * work that way — the statement *is* the request, and there is no second phase for the ordinary
  * `CREATE STREAM` — so this token signs the **canonical statement text itself** and [[verify]] is given the
  * text being applied. A token minted for `DROP STREAM orders DELETE TOPIC;` therefore cannot be spent on
  * `DROP STREAM payments DELETE TOPIC;`, which is the substitution the two-phase flow exists to make
  * impossible. ADR-055 §7 records the deviation and this reason.
  *
  * The statement is **hashed** into the payload rather than written into it, for two reasons that are both
  * about the token being a URL-safe string somebody pastes into a `curl`: a sixteen-kilobyte statement would
  * make a sixteen-kilobyte token, and a token that carried the text would put somebody's SQL — which may name
  * a topic they consider sensitive — into every log that records a request body.
  *
  * The wire form is `base64url(payload) "." base64url(HMAC-SHA256(payload))`, and the payload is a
  * hand-written delimited line rather than a derived encoding, for `TopicPlanToken`'s reason: it is a
  * compatibility surface, and a renamed field must not silently invalidate every token in flight.
  *
  * The signature is verified before the payload is parsed. A codec that parses first is one an attacker can
  * drive with a payload they never had to sign.
  *
  * ==The key==
  *
  * ADR-026's streaming cursor key, which is what `TopicPlanToken` and the consumer service's `PlanToken` both
  * take. One secret for a deployment to configure and one to rotate; the three uses are kept apart by the
  * operation name inside the payload, which is why [[Operation]] is a literal here and not a parameter.
  */
trait KsqlPlanToken[F[_]] {

  /** Signs one planned statement. */
  def mint(cluster: ClusterId, statement: String, expiresAt: Instant, principal: String = ""): F[String]

  /** `Left(KUI-VALIDATION)` for a bad signature, an expired or replayed token, a mismatched principal, or one
    * minted for another cluster or another statement.
    *
    * The failures are deliberately not distinguished in the message: telling a caller which part of a forged
    * token was wrong is an oracle. The log line distinguishes them; the response does not.
    */
  def verify(
      cluster: ClusterId,
      statement: String,
      token: String,
      now: Instant,
      principal: String = ""
  ): F[Either[KuiError, Unit]]
}

object KsqlPlanToken {

  private val Algorithm: String = "HmacSHA256"
  private val Digest: String = "SHA-256"
  private val Version: String = "v1"
  private val VersionV2: String = "v2"
  private val Separator: Char = '.'
  private val SeparatorPattern: String = Pattern.quote(Separator.toString)
  private val Field: Char = '|'
  private val FieldPattern: String = Pattern.quote(Field.toString)

  /** Upper bound on an incoming token string before splitting, Base64-decoding, or computing HMAC-SHA256. */
  val MaxTokenLength: Int = 4096

  /** Minimum HMAC-SHA256 signing key length in bytes (256 bits, matching
    * `StreamingConfig.MinCursorKeyBytes`).
    */
  val MinKeyBytes: Int = 32

  /** The operation name inside the payload, which is what keeps this token and `TopicPlanToken`'s apart while
    * they share one key. A topic-deletion token replayed here does not parse to this string and is refused.
    */
  val Operation: String = MutationKind.RunKsqlStatement.operation

  /** How long a plan may be confirmed for. ADR-045 fixes five minutes: long enough to read a warning and
    * think about it, short enough that the cluster has probably not moved.
    */
  val Ttl: java.time.Duration = java.time.Duration.ofMinutes(5)

  def make[F[_]: Sync](key: Secret[Array[Byte]]): KsqlPlanToken[F] = new Impl[F](key)

  /** Validates that `key` meets [[MinKeyBytes]] before constructing a token service. */
  def checked[F[_]: Sync](key: Secret[Array[Byte]]): F[KsqlPlanToken[F]] =
    if key.value.length < MinKeyBytes then
      Sync[F].raiseError(
        new IllegalArgumentException(s"ksql plan token signing key must be at least $MinKeyBytes bytes")
      )
    else Sync[F].pure(new Impl[F](key))

  final private class Impl[F[_]: Sync](key: Secret[Array[Byte]]) extends KsqlPlanToken[F] {

    private val keySpec: Option[SecretKeySpec] =
      Option.when(key.value.nonEmpty)(new SecretKeySpec(key.value, Algorithm))

    // Security (SEC-11): single-use redemption cache prevents replaying a confirmed destructive ksql token.
    private val redeemed: RedeemedTokenCache = new RedeemedTokenCache()

    def mint(cluster: ClusterId, statement: String, expiresAt: Instant, principal: String): F[String] =
      keySpec match {
        case None =>
          Sync[F].raiseError(new IllegalArgumentException("ksql plan token signing key must not be empty"))
        case Some(spec) =>
          Sync[F].delay {
            val payloadBytes =
              render(cluster, statement, expiresAt, principal).getBytes(StandardCharsets.UTF_8)
            s"${encode(payloadBytes)}$Separator${encode(signBytes(spec, payloadBytes))}"
          }
      }

    def verify(
        cluster: ClusterId,
        statement: String,
        token: String,
        now: Instant,
        principal: String
    ): F[Either[KuiError, Unit]] =
      if token.length > MaxTokenLength then Sync[F].pure(Left(invalid))
      else
        keySpec match {
          case None => Sync[F].pure(Left(invalid))
          case Some(spec) =>
            Sync[F].delay {
              token.split(SeparatorPattern, -1) match {
                case Array(payloadPart, signaturePart) =>
                  decode(payloadPart).zip(decode(signaturePart)) match {
                    case Some((bytes, mac)) =>
                      // Constant-time over raw decoded payload bytes, before UTF-8 decoding or any parsing.
                      if !MessageDigest.isEqual(signBytes(spec, bytes), mac) then Left(invalid)
                      else {
                        val payload = new String(bytes, StandardCharsets.UTF_8)
                        parse(payload) match {
                          case Some((subject, operation, fingerprint, tokenPrincipal, expiresAt))
                              if subject == cluster.value &&
                                operation == Operation &&
                                // Constant-time again: the fingerprint is derived from the caller's own
                                // statement, so a comparison that stopped at the first differing character
                                // would leak how much of a signed statement a guess had matched.
                                MessageDigest.isEqual(
                                  fingerprint.getBytes(StandardCharsets.UTF_8),
                                  fingerprintOf(statement).getBytes(StandardCharsets.UTF_8)
                                ) &&
                                samePrincipal(principal, tokenPrincipal) &&
                                !now.isAfter(expiresAt) &&
                                redeemed.tryRedeem(token, expiresAt, now) =>
                            Right(())
                          case _ => Left(invalid)
                        }
                      }
                    case None => Left(invalid)
                  }

                case _ => Left(invalid)
              }
            }
        }

    private def signBytes(spec: SecretKeySpec, bytes: Array[Byte]): Array[Byte] = {
      val mac = Mac.getInstance(Algorithm)
      mac.init(spec)
      mac.doFinal(bytes)
    }
  }

  private val InvalidTokenMessage: String =
    "this confirmation is no longer valid for this statement; ask for the statement to be planned " +
      "again and confirm the plan that comes back"

  /** The refusal, which is one sentence for four different failures on purpose. */
  private val invalid: KuiError =
    ApplicationError.Invalid(InvalidTokenMessage, List(FieldError.of("token", InvalidTokenMessage)))

  private def encode(bytes: Array[Byte]): String = Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)

  private def decode(raw: String): Option[Array[Byte]] =
    try Some(Base64.getUrlDecoder.decode(raw))
    catch { case NonFatal(_) => None }

  /** SHA-256 of the canonical statement text, base64url.
    *
    * A hash rather than the text, for the reason this object's header gives. It is not a secret and it does
    * not need to be: the token's integrity comes from the HMAC over the whole payload, and the fingerprint's
    * only job is to bind the token to one statement.
    */
  def fingerprintOf(statement: String): String =
    encode(MessageDigest.getInstance(Digest).digest(statement.getBytes(StandardCharsets.UTF_8)))

  private def samePrincipal(expected: String, actual: String): Boolean =
    MessageDigest.isEqual(
      expected.getBytes(StandardCharsets.UTF_8),
      actual.getBytes(StandardCharsets.UTF_8)
    )

  private def render(cluster: ClusterId, statement: String, expiresAt: Instant, principal: String): String =
    if principal.isEmpty then
      List(Version, cluster.value, Operation, fingerprintOf(statement), expiresAt.toEpochMilli.toString)
        .mkString(Field.toString)
    else
      List(
        VersionV2,
        cluster.value,
        Operation,
        fingerprintOf(statement),
        encode(principal.getBytes(StandardCharsets.UTF_8)),
        expiresAt.toEpochMilli.toString
      ).mkString(Field.toString)

  /** `(cluster, operation, fingerprint, principal, expiry)`.
    *
    * `split(String)` is a regex split and `|` is alternation, so the delimiter is quoted. Quoting rather than
    * using the `Char` overload keeps the `-1` limit, which is what preserves an empty field.
    */
  private def parse(payload: String): Option[(String, String, String, String, Instant)] =
    payload.split(FieldPattern, -1).toList match {
      case version :: cluster :: operation :: fingerprint :: expiry :: Nil if version == Version =>
        expiry.toLongOption.map(millis => (cluster, operation, fingerprint, "", Instant.ofEpochMilli(millis)))
      case version :: cluster :: operation :: fingerprint :: principalEncoded :: expiry :: Nil
          if version == VersionV2 =>
        for {
          principalBytes <- decode(principalEncoded)
          millis <- expiry.toLongOption
        } yield (
          cluster,
          operation,
          fingerprint,
          new String(principalBytes, StandardCharsets.UTF_8),
          Instant.ofEpochMilli(millis)
        )
      case _ => None
    }
}
