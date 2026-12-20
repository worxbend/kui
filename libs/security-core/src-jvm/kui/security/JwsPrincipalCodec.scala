package kui.security

import java.text.ParseException
import java.time.Instant

import scala.collection.mutable

import cats.MonadThrow
import cats.data.NonEmptyList
import cats.syntax.all.*
import com.nimbusds.jose.crypto.{MACSigner, MACVerifier}
import com.nimbusds.jose.{JOSEException, JWSAlgorithm, JWSHeader, JWSObject, Payload}
import io.circe.parser.decode
import io.circe.syntax.*

import kui.kernel.{Secret, ServiceId}

/** One HMAC key the gateway may sign with and the services accept.
  *
  * `notBefore` is what makes rotation a rolling change rather than an outage. A new key is added to every
  * service first, with a `notBefore` in the near future; the gateway is updated next and starts signing with
  * it when that time arrives; the old key is removed afterwards. At no point is there a moment when a service
  * can be handed a token signed with a key it has never heard of.
  */
final case class SigningKey(kid: String, key: Secret[Array[Byte]], notBefore: Instant)

/** A signing key that HS256 cannot use.
  *
  * HMAC-SHA-256 requires a secret at least as long as its output — 256 bits — and a shorter one weakens the
  * signature rather than failing loudly. KUI refuses it at construction, as a value, so a misconfigured
  * deployment cannot start and then mint weak tokens.
  */
final case class WeakSigningKey(kid: String, bits: Int) {
  def message: String = s"signing key '$kid' is $bits bits; HS256 needs at least 256"
}

/** Why a signing key set cannot be used to construct a [[JwsPrincipalCodec]].
  *
  * Enforced atomically by [[JwsPrincipalCodec.makeValidated]] so every composition root rejects weak keys,
  * duplicate key ids, and blank identifiers through one contract.
  */
enum SigningKeyError {
  case WeakKey(kid: String, bits: Int)
  case DuplicateKeyIds(kids: NonEmptyList[String])
  case BlankKeyId
  case BlankIssuer

  def message: String = this match {
    case WeakKey(kid, bits) => WeakSigningKey(kid, bits).message
    case DuplicateKeyIds(kids) =>
      val named = kids.toList.map(kid => s"'$kid'").mkString(", ")
      val subject =
        if kids.tail.isEmpty then s"principal key id $named is configured more than once"
        else s"principal key ids $named are each configured more than once"
      s"$subject. Every key needs an id of its own: a token names its key only by id, so two secrets " +
        "under one id let the gateway sign with one while a service verifies with the other, and every " +
        "internal call is refused from the instant the gateway switches between them."
    case BlankKeyId => "signing key id must not be blank"
    case BlankIssuer => "signing issuer must not be blank"
  }
}

object SigningKeyError {
  given CanEqual[SigningKeyError, SigningKeyError] = CanEqual.derived
}

/** The real principal codec: a compact JWS, HS256, with the key id in the header (ADR-020).
  *
  * This is the only place in KUI that uses a JOSE library, and it lives in the JVM source set on purpose.
  * `libs/security-core` is cross-compiled, because the browser needs `Principal` and the role vocabulary; it
  * must not pull nimbus into that shared half, where it would make the browser build impossible.
  * `./mill checkArchitecture` (rule A6) enforces the split, and the `.js` module links without ever seeing
  * this file.
  */
object JwsPrincipalCodec {

  private val MinimumKeyBytes: Int = 32

  /** Builds a codec over a key set.
    *
    * Signing uses the newest key whose `notBefore` has passed; verification accepts any key in the set, which
    * is what lets the two sides of a rotation overlap. Construction fails — as a value, not an exception —
    * when any key is too short for HS256.
    */
  def make[F[_]: MonadThrow](
      keys: NonEmptyList[SigningKey],
      issuer: String
  ): Either[WeakSigningKey, PrincipalCodec[F]] =
    keys.toList
      .collectFirst {
        case key if key.key.value.length < MinimumKeyBytes =>
          WeakSigningKey(key.kid, key.key.value.length * 8)
      }
      .toLeft(new JwsCodec[F](keys, issuer))

  /** Atomically validates every key-set invariant — non-blank `issuer`, non-blank key ids, unique key ids,
    * and >= 256-bit HS256 key lengths — before constructing the codec.
    */
  def makeValidated[F[_]: MonadThrow](
      keys: NonEmptyList[SigningKey],
      issuer: String
  ): Either[SigningKeyError, PrincipalCodec[F]] =
    for {
      _ <- Either.cond(issuer.trim.nonEmpty, (), SigningKeyError.BlankIssuer)
      _ <- Either.cond(keys.forall(_.kid.trim.nonEmpty), (), SigningKeyError.BlankKeyId)
      _ <- NonEmptyList
        .fromList(duplicateKeyIds(keys))
        .map(SigningKeyError.DuplicateKeyIds.apply)
        .toLeft(())
      codec <- make[F](keys, issuer).leftMap(weak => SigningKeyError.WeakKey(weak.kid, weak.bits))
    } yield codec

  /** The key ids that occur more than once in `keys`, each named once, in the order they first appear; empty
    * for a well-formed key set.
    *
    * A key set must not reuse a `kid`. Signing picks a key by `notBefore` and stamps its `kid` on the token,
    * while verification can only find a key by that `kid` -- so two secrets under one id let the two sides
    * pick different secrets. With `[k1/A/1970, k1/B/2027]` the gateway signs with A until 2027 and then with
    * B, and a verifier that remembered only one of them answers `401` for every internal call on one side of
    * that instant: an outage that waits, silently, for a date. A composition root calls this at startup and
    * refuses to start with a non-empty answer; [[make]] does not, so that its signature stays what callers
    * already depend on, and its verifier tolerates the duplicate instead (see `JwsCodec`).
    */
  def duplicateKeyIds(keys: NonEmptyList[SigningKey]): List[String] = {
    val counts = mutable.LinkedHashMap.empty[String, Int]
    keys.toList.foreach { key =>
      val _ = counts.updateWith(key.kid)(prev => Some(prev.getOrElse(0) + 1))
    }
    val result = List.newBuilder[String]
    counts.foreach { (kid, count) =>
      if count > 1 then {
        val _ = result.addOne(kid)
      }
    }
    result.result()
  }

  final private case class PreparedKey(
      kid: String,
      notBefore: Instant,
      header: JWSHeader,
      signer: MACSigner,
      verifier: MACVerifier
  )

  final private class JwsCodec[F[_]: MonadThrow](rawKeys: NonEmptyList[SigningKey], issuer: String)
      extends PrincipalCodec[F] {

    private val preparedKeys: NonEmptyList[PreparedKey] =
      rawKeys.map { key =>
        val cloned = key.key.value.clone()
        val header = new JWSHeader.Builder(JWSAlgorithm.HS256)
          .keyID(key.kid)
          .customParam("iss", issuer)
          .build()
        PreparedKey(
          kid = key.kid,
          notBefore = key.notBefore,
          header = header,
          signer = new MACSigner(cloned),
          verifier = new MACVerifier(cloned)
        )
      }

    /** Active-key candidates ordered newest `notBefore` first, stably preserving first-occurrence order on
      * equal timestamps so `signingKeyAt` matches `maxByOption(_.notBefore)` with zero allocations.
      */
    private val signingOrder: Vector[PreparedKey] =
      preparedKeys.toList.toVector.sortBy(_.notBefore)(using Ordering[Instant].reverse)

    /** Every key under each id, in configuration order.
      *
      * A list rather than one key, as defence in depth behind [[duplicateKeyIds]]: keeping only the last key
      * for a repeated id made verification look up a different secret from the one signing had chosen. A
      * token is accepted when any key under its id verifies it, so the MAC checks per token are bounded by
      * how many times the id is repeated -- once, for a well-formed key set.
      */
    private val byKid: Map[String, NonEmptyList[PreparedKey]] = preparedKeys.groupBy(_.kid)

    def sign(claims: PrincipalClaims): F[SignedPrincipal] =
      MonadThrow[F].unit.flatMap { _ =>
        signingKeyAt(claims.issuedAt) match {
          case None =>
            MonadThrow[F].raiseError(
              new IllegalStateException(
                "no signing key is active yet; every configured key has a notBefore in the future"
              )
            )
          case Some(key) =>
            MonadThrow[F].catchNonFatal {
              val jws = new JWSObject(key.header, new Payload(claims.asJson.noSpaces))
              jws.sign(key.signer)
              SignedPrincipal.unsafe(jws.serialize())
            }
        }
      }

    /** The verification order of ADR-020: parse, find the key, check the signature, then check the claims.
      * Nothing later is attempted once something earlier has failed, so a caller can never learn from the
      * response which key or which claim value the service expected.
      */
    def verify(
        token: SignedPrincipal,
        expected: ServiceId,
        request: RequestDigest,
        now: Instant
    ): F[Either[PrincipalError, Principal]] =
      MonadThrow[F].unit.flatMap { _ =>
        MonadThrow[F].catchNonFatal {
          parseToken(token.value).flatMap(verifyParsed(_, expected, request, now))
        }
      }

    private def parseToken(raw: String): Either[PrincipalError, JWSObject] =
      try Right(JWSObject.parse(raw))
      catch {
        case failure: ParseException => Left(PrincipalError.Malformed(failureText(failure)))
      }

    private def verifySignature(jws: JWSObject, key: PreparedKey): Either[PrincipalError, Unit] =
      try Either.cond(jws.verify(key.verifier), (), PrincipalError.BadSignature)
      catch {
        case failure: JOSEException => Left(PrincipalError.Malformed(failureText(failure)))
      }

    /** Accepted when any of `candidates` verifies the signature, trying them in order and stopping at the
      * first that does; otherwise the last candidate's refusal, which for a single key is exactly its own.
      */
    private def verifySignatureWithAny(
        jws: JWSObject,
        candidates: NonEmptyList[PreparedKey]
    ): Either[PrincipalError, Unit] =
      candidates.tail.foldLeft(verifySignature(jws, candidates.head)) { (verified, key) =>
        verified.orElse(verifySignature(jws, key))
      }

    private def verifyParsed(
        jws: JWSObject,
        expected: ServiceId,
        request: RequestDigest,
        now: Instant
    ): Either[PrincipalError, Principal] = {
      val kid = Option(jws.getHeader.getKeyID)

      for {
        _ <- Either.cond(
          JWSAlgorithm.HS256.equals(jws.getHeader.getAlgorithm),
          (),
          PrincipalError.Malformed("unsupported JWS algorithm")
        )
        candidates <- kid
          .flatMap(byKid.get)
          .toRight(PrincipalError.UnknownKeyId(kid.getOrElse("")))
        _ <- verifySignatureWithAny(jws, candidates)
        _ <- Either.cond(
          Option(jws.getHeader.getCustomParam("iss"))
            .collect { case value: String => value }
            .contains(issuer),
          (),
          PrincipalError.Malformed("the token was not minted by this issuer")
        )
        claims <- decode[PrincipalClaims](jws.getPayload.toString).leftMap(failure =>
          PrincipalError.Malformed(failure.getMessage)
        )
        principal <- PrincipalCodec.checkClaims(claims, expected, request, now)
      } yield principal
    }

    private def signingKeyAt(now: Instant): Option[PreparedKey] =
      signingOrder.find(!_.notBefore.isAfter(now))

    /** Exception text is for this service's own log; it never reaches an HTTP response, which is always
      * `401 KUI-UNAUTHENTICATED` regardless of what went wrong.
      */
    private def failureText(failure: Throwable): String =
      Option(failure.getMessage).getOrElse(failure.getClass.getSimpleName)
  }
}
