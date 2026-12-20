package kui.identity.infrastructure

import java.time.Instant
import java.util.Locale

import scala.jdk.CollectionConverters.*

import cats.syntax.all.*
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.source.ImmutableJWKSet
import com.nimbusds.jose.proc.{JWSVerificationKeySelector, SecurityContext}
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.proc.DefaultJWTProcessor

import kui.config.OidcConfig
import kui.identity.domain.Identity
import kui.kernel.UserName
import kui.kernel.error.{ApplicationError, KuiError}

/** Pure ID-token signature verification and claim extraction for [[OidcRelyingParty]].
  *
  * Keeps cryptographic verification and claim validation isolated from HTTP transport, discovery, and JWKS
  * caching concerns.
  */
final private[infrastructure] class OidcTokenValidator(config: OidcConfig) {

  /** Signature check (RS256) against `keySet`; claims and expiry are checked explicitly in [[checkClaims]]
    * using `Clock[F].realTimeInstant` rather than Nimbus's wall-clock default verifier.
    */
  def verifySignature(
      keySet: JWKSet,
      idToken: String
  ): Either[KuiError, JWTClaimsSet] =
    Either
      .catchNonFatal {
        val processor = new DefaultJWTProcessor[SecurityContext]()
        processor.setJWSKeySelector(
          new JWSVerificationKeySelector[SecurityContext](
            // RS256 is what essentially every provider signs with; a provider that signs with something
            // else is refused rather than trusted, because an algorithm this process did not expect is
            // the shape of the classic "alg: none" family of attacks.
            JWSAlgorithm.RS256,
            new ImmutableJWKSet[SecurityContext](keySet)
          )
        )
        processor.setJWTClaimsSetVerifier((_, _) => ())
        // Nimbus's `SecurityContext` is its hook for callers that select keys per request; this process
        // selects one fixed key set, so there is nothing to pass and the library's own documented value
        // for "no context" is `null`. There is no Option-shaped overload to use instead.
        // scalafix:off DisableSyntax.null
        processor.process(idToken, null)
        // scalafix:on DisableSyntax.null
      }
      .leftMap(_ => OidcRelyingParty.Invalid)

  /** [[checkClaims]], with nothing allowed to escape as a raised error.
    *
    * Every claim is read from its raw value, so nothing below is expected to throw; this is the net under
    * that expectation rather than a substitute for it. A nimbus getter that throws for a shape it did not
    * expect would otherwise become a raised `F` error: no `Left`, so no refused-sign-in audit record, the
    * single-use `state` already redeemed, and a 500 in the browser. A token this process cannot read is a
    * token it could not verify, and it is answered exactly as one.
    */
  def identityOf(
      claims: JWTClaimsSet,
      nonce: String,
      now: Instant
  ): Either[KuiError, Identity] =
    Either.catchNonFatal(checkClaims(claims, nonce, now)).leftMap(_ => OidcRelyingParty.Invalid).flatten

  /** Issuer, audience, expiry, not-before, nonce, `email_verified`, username and groups — all checked against
    * `now`.
    *
    * The nonce and the username are read from the raw claim value rather than with `getStringClaim`, which
    * throws `ParseException` for anything but a string: a numeric `preferred_username`, or the array a
    * multi-valued mapper emits, would otherwise escape as an exception (see [[identityOf]]). A nonce that is
    * not a string cannot equal the one this process sent, so it is [[OidcRelyingParty.Invalid]]; a username
    * claim that is not a string is not a valid username, and is refused saying so.
    */
  private def checkClaims(
      claims: JWTClaimsSet,
      nonce: String,
      now: Instant
  ): Either[KuiError, Identity] = {
    val audiences = Option(claims.getAudience).map(_.toArray.toList.map(String.valueOf)).getOrElse(Nil)
    val expiry = Option(claims.getExpirationTime).map(_.toInstant)
    val notBefore = Option(claims.getNotBeforeTime).map(_.toInstant)
    val presentedNonce = OidcTokenValidator.stringClaim(claims, "nonce")

    // The configured issuer, not the discovered one: discovery is trusted only once it has agreed with it.
    if Option(claims.getIssuer).forall(_ != config.issuer) then OidcRelyingParty.Invalid.asLeft
    else if !audiences.contains(config.clientId) then OidcRelyingParty.Invalid.asLeft
    else if !authorizedPartyValid(audiences, claims) then OidcRelyingParty.Invalid.asLeft
    else if expiry.forall(!_.isAfter(now)) then OidcRelyingParty.Invalid.asLeft
    else if notBefore.exists(_.isAfter(now)) then OidcRelyingParty.Invalid.asLeft
    else if !presentedNonce.contains(nonce) then OidcRelyingParty.Invalid.asLeft
    else if !OidcTokenValidator.emailVerificationAllows(config, claims) then
      OidcRelyingParty.UnverifiedEmail.asLeft
    else usernameOf(claims).flatMap(name => groupsOf(claims).map(groups => Identity(name, groups)))
  }

  /** OpenID Connect Core 1.0 §3.1.3.7 (steps 4–5):
    *
    *   - if the ID Token contains multiple distinct audiences, `azp` MUST be present;
    *   - whenever `azp` is present, its value MUST be a string equal to this client's `client_id`.
    */
  private def authorizedPartyValid(audiences: List[String], claims: JWTClaimsSet): Boolean =
    Option(claims.getClaim("azp")) match {
      case None => audiences.distinct.size <= 1
      case Some(azp: String) => azp == config.clientId
      case Some(_) => false
    }

  /** The configured username claim as a `UserName`, or the refusal that names the claim to fix. */
  private def usernameOf(claims: JWTClaimsSet): Either[KuiError, UserName] = {
    val claim = config.usernameClaim
    val absent: KuiError =
      ApplicationError.Unauthenticated(
        s"the provider's token carries no '$claim' claim to use as a username"
      )
    val invalid: KuiError =
      ApplicationError.Unauthenticated(s"the provider's '$claim' claim is not a valid username")

    Option(claims.getClaim(claim)) match {
      case None => absent.asLeft
      case Some(raw: String) =>
        Some(raw.trim)
          .filter(_.nonEmpty)
          .toRight(absent)
          .flatMap(trimmed => UserName.from(trimmed).leftMap(_ => invalid))
      case Some(_) => invalid.asLeft
    }
  }

  /** The groups claim, decoded from the raw claim value rather than through nimbus's typed getters, which
    * throw on every shape but the one each of them expects.
    *
    * Three shapes are accepted, the ones providers actually emit: a JSON array of strings, a single string,
    * and a comma-separated string. An absent claim and an empty array both yield no groups, which is a
    * deployment whose roles name users rather than groups — not an error. Anything else — a number, an
    * object, an array holding something other than strings — refuses the sign-in with a message naming the
    * claim, because guessing at the groups of a token we cannot read is guessing at somebody's permissions.
    */
  private def groupsOf(claims: JWTClaimsSet): Either[KuiError, Set[String]] =
    config.groupsClaim.fold(Set.empty[String].asRight[KuiError]) { claim =>
      val refused: KuiError = ApplicationError.Unauthenticated(
        s"the provider's '$claim' claim is neither a list of group names nor a comma-separated string"
      )

      val names: Either[KuiError, List[String]] = Option(claims.getClaim(claim)) match {
        case None => Nil.asRight
        case Some(single: String) => single.split(',').toList.asRight
        case Some(listed: java.util.List[?]) =>
          listed.asScala.toList.traverse {
            case name: String => name.asRight[KuiError]
            case _ => refused.asLeft[String]
          }
        case Some(_) => refused.asLeft
      }

      names.map(_.map(_.trim).filter(_.nonEmpty).toSet)
    }
}

private[infrastructure] object OidcTokenValidator {

  /** Whether the operator chose the `email` claim as the username, compared without regard to case. */
  def usernameIsEmail(config: OidcConfig): Boolean =
    config.usernameClaim.trim.toLowerCase(Locale.ROOT) == OidcRelyingParty.EmailClaim

  /** Whether `claims` may sign in as far as `email_verified` is concerned.
    *
    * Always, unless the username is the `email` claim. When it is, the token's own `email_verified` decides,
    * read from the raw value rather than with a typed getter (which throws for the wrong shape):
    *
    *   - absent — accepted, as before this check existed. A provider that does not publish the claim cannot
    *     be held to it, and refusing would lock out every deployment built on one;
    *   - JSON `true`, or the string `"true"` some providers emit in its place — accepted;
    *   - anything else — `false`, `"false"`, a number, an array — refused. Only an affirmative answer is a
    *     verification; a value this process cannot read as one is not.
    */
  def emailVerificationAllows(config: OidcConfig, claims: JWTClaimsSet): Boolean =
    !usernameIsEmail(config) || (Option(claims.getClaim(OidcRelyingParty.EmailVerifiedClaim)) match {
      case None => true
      case Some(flag: java.lang.Boolean) => flag.booleanValue
      case Some(flag: String) => flag.trim.equalsIgnoreCase("true")
      case Some(_) => false
    })

  /** A claim's value when it is a string, and `None` for an absent claim or one of any other shape. Never
    * throws, unlike `JWTClaimsSet.getStringClaim`.
    */
  def stringClaim(claims: JWTClaimsSet, name: String): Option[String] =
    Option(claims.getClaim(name)).collect { case value: String => value }
}
