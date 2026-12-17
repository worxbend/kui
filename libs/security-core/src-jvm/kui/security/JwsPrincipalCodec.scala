package kui.security

import java.text.ParseException
import java.time.Instant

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

  final private class JwsCodec[F[_]: MonadThrow](rawKeys: NonEmptyList[SigningKey], issuer: String)
      extends PrincipalCodec[F] {

    private val keys: NonEmptyList[SigningKey] =
      rawKeys.map(key => key.copy(key = Secret(key.key.value.clone())))

    private val byKid: Map[String, SigningKey] = keys.toList.map(key => key.kid -> key).toMap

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
              val header = new JWSHeader.Builder(JWSAlgorithm.HS256)
                .keyID(key.kid)
                .customParam("iss", issuer)
                .build()
              val jws = new JWSObject(header, new Payload(claims.asJson.noSpaces))
              jws.sign(new MACSigner(key.key.value))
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

    private def verifySignature(jws: JWSObject, key: SigningKey): Either[PrincipalError, Unit] =
      try Either.cond(jws.verify(new MACVerifier(key.key.value)), (), PrincipalError.BadSignature)
      catch {
        case failure: JOSEException => Left(PrincipalError.Malformed(failureText(failure)))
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
        key <- kid
          .flatMap(byKid.get)
          .toRight(PrincipalError.UnknownKeyId(kid.getOrElse("")))
        _ <- verifySignature(jws, key)
        _ <- Either.cond(
          Option(jws.getHeader.getCustomParam("iss")).map(_.toString).contains(issuer),
          (),
          PrincipalError.Malformed("the token was not minted by this issuer")
        )
        claims <- decode[PrincipalClaims](jws.getPayload.toString).leftMap(failure =>
          PrincipalError.Malformed(failure.getMessage)
        )
        principal <- PrincipalCodec.checkClaims(claims, expected, request, now)
      } yield principal
    }

    private def signingKeyAt(now: Instant): Option[SigningKey] =
      keys.toList.filter(!_.notBefore.isAfter(now)).maxByOption(_.notBefore)

    /** Exception text is for this service's own log; it never reaches an HTTP response, which is always
      * `401 KUI-UNAUTHENTICATED` regardless of what went wrong.
      */
    private def failureText(failure: Throwable): String =
      Option(failure.getMessage).getOrElse(failure.getClass.getSimpleName)
  }
}
