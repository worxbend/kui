package kui.security

import java.time.Instant

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.syntax.all.*
import cats.{Applicative, Monad}
import io.circe.parser.decode
import io.circe.syntax.*

import kui.kernel.ServiceId

/** Minting and checking the identity that travels between the gateway and a service.
  *
  * A service must not believe a plain `X-User` header: anyone who can reach the service's port could write
  * one. So the gateway signs a small claim set, and the service verifies it — every request, regardless of
  * network position (ADR-020). Defence in depth is the point: a network policy that is misconfigured becomes
  * a slow day, not a privilege escalation.
  *
  * `F[_]` rather than a plain return value because the JVM implementation touches a key, and a key is a
  * resource: the effect type is what lets a composition root decide when and where that happens.
  */
trait PrincipalCodec[F[_]] {

  /** Mints a token for exactly the call described by `claims.requestDigest`. */
  def sign(claims: PrincipalClaims): F[SignedPrincipal]

  /** Checks a token against the service that received it, the call it arrived on, and the clock.
    *
    * Returns the principal on success and a reason on failure. The reason is for the server's log and
    * metrics; the HTTP response is always the same 401 (`KUI-UNAUTHENTICATED`).
    */
  def verify(
      token: SignedPrincipal,
      expected: ServiceId,
      request: RequestDigest,
      now: Instant
  ): F[Either[PrincipalError, Principal]]
}

object PrincipalCodec {

  /** How far a service's clock may be behind the gateway's before a fresh token looks expired (ADR-020).
    * Sixty-second tokens leave no room for anything larger.
    */
  val ClockSkew: FiniteDuration = 5.seconds

  /** Startup warning emitted when KUI runs with unsigned in-process tokens.
    *
    * Kept as a constant so effectful composition roots (which construct the codec via [[unsigned]]) can emit
    * it through their structured logger during resource acquisition rather than blocking on `System.err`
    * during value construction.
    */
  val InProcessWarning: String =
    "WARNING: KUI is using the in-process principal codec. Tokens are not signed, so this is " +
      "only safe in the single-process all-in-one deployment. Configure kui.gateway.principalKeys " +
      "before running the gateway and the services as separate processes."

  /** The all-in-one codec: the claims travel as their own JSON, with no signature at all.
    *
    * This is safe in exactly one deployment shape — the single process of ADR-005, where the "gateway" and
    * the "service" are two objects in the same JVM and the token never leaves it. In any other shape it is a
    * forgeable header, which is why constructing it writes a warning to standard error: a deployment that
    * ends up here by accident says so out loud on every start.
    *
    * It still checks audience, expiry and request binding. That is not paranoia about a process lying to
    * itself; it is so that the all-in-one build exercises the same rules as the distributed one, and a
    * mistake in those rules is found by the cheap tests rather than the expensive ones.
    */
  def inProcess[F[_]: Applicative]: PrincipalCodec[F] = {
    Console.err.println(InProcessWarning)
    new PrincipalCodec[F] {

      def sign(claims: PrincipalClaims): F[SignedPrincipal] =
        encodeClaims(claims).pure[F]

      def verify(
          token: SignedPrincipal,
          expected: ServiceId,
          request: RequestDigest,
          now: Instant
      ): F[Either[PrincipalError, Principal]] =
        decodeAndCheck(token, expected, request, now).pure[F]
    }
  }

  /** Pure, non-printing unsigned codec whose `sign` and `verify` suspend JSON work in `F`.
    *
    * Shares the exact wire format and claim validation rules of [[inProcess]], without performing a blocking
    * `Console.err.println` side effect at construction time or evaluating JSON eagerly before `F` runs.
    * Callers are responsible for surfacing [[InProcessWarning]] (or their own structured warning) during
    * resource acquisition.
    */
  def unsigned[F[_]: Monad]: PrincipalCodec[F] =
    new PrincipalCodec[F] {

      def sign(claims: PrincipalClaims): F[SignedPrincipal] =
        Monad[F].unit.flatMap { _ =>
          encodeClaims(claims).pure[F]
        }

      def verify(
          token: SignedPrincipal,
          expected: ServiceId,
          request: RequestDigest,
          now: Instant
      ): F[Either[PrincipalError, Principal]] =
        Monad[F].unit.flatMap { _ =>
          decodeAndCheck(token, expected, request, now).pure[F]
        }
    }

  private def encodeClaims(claims: PrincipalClaims): SignedPrincipal =
    SignedPrincipal.unsafe(claims.asJson.noSpaces)

  private def decodeAndCheck(
      token: SignedPrincipal,
      expected: ServiceId,
      request: RequestDigest,
      now: Instant
  ): Either[PrincipalError, Principal] =
    decode[PrincipalClaims](token.value)
      .leftMap(failure => PrincipalError.Malformed(failure.getMessage))
      .flatMap(claims => checkClaims(claims, expected, request, now))

  /** The checks that follow a successful parse, shared by every implementation so that the signed and the
    * unsigned codec cannot disagree about what a valid token is.
    *
    * The order matters and is asserted by the tests: audience, then expiry, then the request binding. Each
    * answers a different question — "is this token even for me", "is it still good", "is it for this call" —
    * and reporting the first failure rather than the most interesting one keeps the answer independent of the
    * caller.
    */
  /** Security (SEC-10): maximum lifetime permitted between `iat` and `exp` on an internal principal token
    * (gateway mints 30s tokens; 300s leaves headroom for tests and rolling configs while rejecting forged
    * multi-hour/year tokens).
    */
  val MaxTokenLifetimeSeconds: Long = 300L

  def checkClaims(
      claims: PrincipalClaims,
      expected: ServiceId,
      request: RequestDigest,
      now: Instant
  ): Either[PrincipalError, Principal] =
    if claims.audience.value != expected.value then
      Left(PrincipalError.WrongAudience(expected, claims.audience))
    else if isExpired(claims.issuedAt, claims.expiresAt, now) then
      Left(PrincipalError.Expired(claims.expiresAt))
    else if claims.requestDigest != request then Left(PrincipalError.RequestMismatch)
    else Right(claims.principal)

  private def isExpired(issuedAt: Instant, expiresAt: Instant, now: Instant): Boolean = {
    val skewSeconds = ClockSkew.toSeconds
    // Security (SEC-10): reject Instant.MAX/overflow expiries, future-issued tokens beyond skew, and
    // tokens whose lifetime exceeds MaxTokenLifetimeSeconds.
    if expiresAt.getEpochSecond > Instant.MAX.getEpochSecond - skewSeconds then true
    else if issuedAt.getEpochSecond > Instant.MAX.getEpochSecond - skewSeconds then true
    else if now.getEpochSecond <= Instant.MAX.getEpochSecond - skewSeconds && issuedAt.isAfter(
        now.plusSeconds(skewSeconds)
      )
    then true
    else if expiresAt.getEpochSecond - issuedAt.getEpochSecond > MaxTokenLifetimeSeconds then true
    else now.isAfter(expiresAt.plusSeconds(skewSeconds))
  }
}
