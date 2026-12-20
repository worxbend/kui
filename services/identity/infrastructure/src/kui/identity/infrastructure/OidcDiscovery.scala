package kui.identity.infrastructure

import java.net.URI
import java.util.Locale

import cats.syntax.all.*
import io.circe.{parser, Json}
import sttp.model.Uri

import kui.config.OidcConfig

/** Pure OpenID Connect discovery document parsing, endpoint validation, and authorization URL construction
  * for [[OidcRelyingParty]].
  */
private[infrastructure] object OidcDiscovery {

  /** OIDC authorization request parameters owned by KUI that a discovery `authorization_endpoint` must not
    * pre-populate in its own query string.
    */
  private val ReservedAuthorizationParams: Set[String] = Set(
    "redirect_uri",
    "state",
    "nonce",
    "client_id",
    "response_type",
    "scope",
    "code_challenge",
    "code_challenge_method"
  )

  /** Parses an OIDC discovery JSON document and validates all three endpoint URLs before they can be cached
    * or handed to a browser or HTTP client.
    */
  def parse(body: String, allowHttp: Boolean): Either[String, OidcRelyingParty.Discovered] =
    for {
      json <- parser.parse(body).leftMap(_ => "the discovery document is not JSON")
      raw <- extractFields(json)
      authUri <- validateEndpoint("authorization_endpoint", raw.authorizationEndpoint, allowHttp)
      _ <- Either.cond(
        !hasReservedAuthorizationParam(authUri),
        (),
        "the discovery document's authorization_endpoint must not pre-populate reserved OIDC query parameters"
      )
      _ <- validateEndpoint("token_endpoint", raw.tokenEndpoint, allowHttp)
      _ <- validateEndpoint("jwks_uri", raw.jwksUri, allowHttp)
    } yield raw

  /** Validates a URL published in an OIDC discovery document before it is cached or handed to a browser or
    * HTTP client. Fragments are always disallowed per OAuth 2.0 / OIDC endpoint rules.
    */
  def validateEndpoint(field: String, raw: String, allowHttp: Boolean): Either[String, Uri] =
    if raw.trim.isEmpty then Left(s"the discovery document's $field is blank")
    else if raw.exists(ch =>
        Character.isISOControl(ch) || ch == '\u2028' || ch == '\u2029' || ch.isWhitespace
      )
    then Left(s"the discovery document's $field contains control or whitespace characters")
    else if raw.contains('#') then Left(s"the discovery document's $field must not contain a fragment")
    else validateParsedEndpoint(field, raw, allowHttp)

  def hasReservedAuthorizationParam(uri: Uri): Boolean =
    uri.querySegments.exists {
      case Uri.QuerySegment.KeyValue(key, _, _, _) =>
        ReservedAuthorizationParams.contains(key.toLowerCase(Locale.ROOT))
      case Uri.QuerySegment.Value(key, _) =>
        ReservedAuthorizationParams.contains(key.toLowerCase(Locale.ROOT))
      case Uri.QuerySegment.Plain(raw, _) =>
        raw.split('&').exists { part =>
          val key = part.takeWhile(_ != '=')
          ReservedAuthorizationParams.contains(key.toLowerCase(Locale.ROOT))
        }
    }

  /** Builds the provider authorization redirect URL carrying KUI-owned OIDC and PKCE parameters. */
  def authorizationUrl(
      config: OidcConfig,
      provider: OidcRelyingParty.Discovered,
      state: String,
      nonce: String,
      challenge: String
  ): Either[String, String] = {
    val parameters = List(
      "response_type" -> "code",
      "client_id" -> config.clientId,
      "redirect_uri" -> config.redirectUri,
      "scope" -> config.scopes.mkString(" "),
      "state" -> state,
      "nonce" -> nonce,
      "code_challenge" -> challenge,
      "code_challenge_method" -> "S256"
    )

    for {
      uri <- Uri
        .parse(provider.authorizationEndpoint)
        .leftMap(_ => "the discovery document's authorization_endpoint is not a valid URL")
      _ <- Either.cond(
        !hasReservedAuthorizationParam(uri),
        (),
        "the discovery document's authorization_endpoint must not pre-populate reserved OIDC query parameters"
      )
    } yield uri.addParams(parameters*).toString
  }

  private def extractFields(json: Json): Either[String, OidcRelyingParty.Discovered] = {
    val cursor = json.hcursor
    (
      cursor.get[String]("issuer").toOption,
      cursor.get[String]("authorization_endpoint").toOption,
      cursor.get[String]("token_endpoint").toOption,
      cursor.get[String]("jwks_uri").toOption
    ) match {
      case (Some(issuer), Some(authorization), Some(token), Some(jwks)) =>
        Right(OidcRelyingParty.Discovered(issuer, authorization, token, jwks))
      case _ =>
        Left(
          "the discovery document is missing one of issuer, authorization_endpoint, " +
            "token_endpoint or jwks_uri"
        )
    }
  }

  private def validateParsedEndpoint(field: String, raw: String, allowHttp: Boolean): Either[String, Uri] =
    for {
      javaUri <- Either
        .catchNonFatal(new URI(raw))
        .leftMap(_ => s"the discovery document's $field is not a valid URL")
      _ <- Either.cond(
        !Option(javaUri.getRawAuthority).exists(_.endsWith(":")) &&
          (javaUri.getPort == -1 || (javaUri.getPort >= 1 && javaUri.getPort <= 65535)),
        (),
        s"the discovery document's $field specifies an invalid port"
      )
      uri <- Uri.parse(raw).leftMap(_ => s"the discovery document's $field is not a valid URL")
      _ <- Either.cond(
        uri.port.forall(port => port >= 1 && port <= 65535),
        (),
        s"the discovery document's $field specifies an invalid port"
      )
      _ <- Either.cond(
        uri.scheme.map(_.toLowerCase(Locale.ROOT)).exists {
          case "https" => true
          case "http" => allowHttp
          case _ => false
        },
        (),
        s"the discovery document's $field uses a disallowed URL scheme"
      )
      _ <- Either.cond(
        uri.authority.exists(auth => auth.host.trim.nonEmpty && auth.userInfo.isEmpty),
        (),
        s"the discovery document's $field must have a non-empty host and no userinfo"
      )
      _ <- Either.cond(
        uri.fragmentSegment.isEmpty,
        (),
        s"the discovery document's $field must not contain a fragment"
      )
    } yield uri
}
