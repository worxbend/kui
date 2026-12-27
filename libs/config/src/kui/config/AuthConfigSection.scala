package kui.config

import java.net.URI
import java.util.Locale

import cats.effect.kernel.Sync
import cats.syntax.all.*

import kui.config.ConfigReader.{Indices, Lookup, Problems}
import kui.kernel.UserName
import kui.security.AccountName

/** Reading `kui.auth` — the section that decides whether anybody has to sign in (ADR-015, AU-001).
  *
  * ==Two phases, for the reason every secret-bearing section has two==
  *
  * [[decode]] is pure and produces a draft in which a password hash and a client secret are still
  * [[SecretRef]]s — `env:KUI_ADMIN_HASH`, `file:/run/secrets/oidc`, or a literal. [[resolve]] then follows
  * those references. The split matters because decoding accumulates *every* problem in the file, while
  * resolving can only report the ones it reaches; keeping the parse pure means a typo in the OIDC issuer and
  * an unset environment variable are reported together, in one restart.
  *
  * ==What is deliberately absent==
  *
  * There is no `kui.auth.ldap`. ADR-015 names UnboundID for LDAP and Active Directory, and it is the one
  * authentication mode this milestone does not ship: it needs a new third-party dependency, a directory
  * server to test against, and nested-group resolution that has no honest fake. Saying so here, in the file
  * an operator reads, is better than a half-parsed section that fails at login.
  */
object AuthConfigSection {

  val Prefix: String = "kui.auth"

  private val UsersPrefix: String = s"$Prefix.users"
  private val OidcPrefix: String = s"$Prefix.oidc"

  /** Every key this section understands, as `UnknownKeys` compares them. */
  val keys: List[List[String]] =
    List(
      List("kui", "auth", "type"),
      List("kui", "auth", "trustedProxies"),
      List("kui", "auth", "trustedProxies", "*"),
      List("kui", "auth", "users", "*", "name"),
      List("kui", "auth", "users", "*", "passwordHash"),
      List("kui", "auth", "users", "*", "groups"),
      List("kui", "auth", "users", "*", "groups", "*"),
      List("kui", "auth", "users", "*", "mustChangePassword"),
      List("kui", "auth", "oidc", "issuer"),
      List("kui", "auth", "oidc", "clientId"),
      List("kui", "auth", "oidc", "clientSecret"),
      List("kui", "auth", "oidc", "redirectUri"),
      List("kui", "auth", "oidc", "scopes"),
      List("kui", "auth", "oidc", "scopes", "*"),
      List("kui", "auth", "oidc", "usernameClaim"),
      List("kui", "auth", "oidc", "groupsClaim"),
      List("kui", "auth", "oidc", "label"),
      List("kui", "auth", "oidc", "allowUnverifiedEmailWhenAbsent")
    )

  /** `kui.auth` with its secrets still unresolved. */
  final case class Draft(
      authType: AuthType,
      users: List[UserDraft],
      oidc: Option[OidcDraft],
      trustedProxies: Set[String] = Set.empty
  )

  final case class UserDraft(
      name: String,
      passwordHash: SecretRef,
      groups: Set[String],
      mustChangePassword: Boolean
  )

  final case class OidcDraft(
      issuer: String,
      clientId: String,
      clientSecret: SecretRef,
      redirectUri: String,
      scopes: List[String],
      usernameClaim: String,
      groupsClaim: Option[String],
      label: String,
      allowUnverifiedEmailWhenAbsent: Boolean = false
  )

  /** Reads the section, reporting every problem in it. */
  def decode(lookup: Lookup, indices: Indices): Problems[Draft] =
    decode(lookup, indices, UrlPolicy.Strict)

  /** Reads the section under `policy` for outbound OIDC issuer URLs, reporting every problem in it. */
  def decode(lookup: Lookup, indices: Indices, policy: UrlPolicy): Problems[Draft] = {
    val userIndices = indices(UsersPrefix)

    val raw: String = ConfigReader.withDefault(lookup, s"$Prefix.type", AuthType.Disabled.wire)

    val authType: Problems[AuthType] =
      AuthType.fromWire(raw) match {
        case Some(value) => value.validNel
        case None if raw.equalsIgnoreCase("ldap") =>
          ConfigReader
            .problem(
              lookup,
              s"$Prefix.type",
              "LDAP and Active Directory are not implemented yet; the supported types are " +
                AuthType.values.map(_.wire).mkString(", ")
            )
            .invalidNel
        case None =>
          ConfigReader
            .problem(
              lookup,
              s"$Prefix.type",
              s"'$raw' is not an authentication type; expected one of " +
                AuthType.values.map(_.wire).mkString(", ")
            )
            .invalidNel
      }

    val users = (
      ConfigReader.denseIndices(UsersPrefix, userIndices),
      ConfigReader.all(userIndices.map(index => user(lookup, index)))
    ).mapN((_, decoded) => decoded)
      .andThen(rejectDuplicateUserNames(lookup, _))

    val trusted = ConfigReader
      .all(ConfigReader.list(lookup, s"$Prefix.trustedProxies").map { raw =>
        IpLiteral.canonical(raw) match {
          case Some(address) => address.validNel
          case None =>
            ConfigReader
              .problem(
                lookup,
                s"$Prefix.trustedProxies",
                "must contain only literal IPv4 or IPv6 addresses (no hostnames or networks)"
              )
              .invalidNel
        }
      })
      .map(_.toSet)
    (authType, users, oidc(lookup, policy), trusted)
      .mapN(Draft.apply)
      .andThen(draft => checkTypeIsUsable(lookup, draft))
  }

  /** A deployment that asks for a mode it has not configured is told at start-up rather than at the first
    * login attempt.
    *
    * `type: form` with no users is the mistake that matters: KUI starts, the browser shows a login screen,
    * and no password on earth works. There is no bootstrap account invented in its place, because an account
    * invented by a server and printed into a log is an account somebody will still be able to use in six
    * months.
    */
  private def checkTypeIsUsable(lookup: Lookup, draft: Draft): Problems[Draft] =
    draft.authType match {
      case AuthType.Form if draft.users.isEmpty =>
        ConfigReader
          .problem(
            lookup,
            s"$UsersPrefix",
            "is required when kui.auth.type is 'form'; configure at least one account, whose hash comes " +
              "from './mill services.identity.app.runMain kui.identity.app.HashPassword'"
          )
          .invalidNel
      case AuthType.Oidc if draft.oidc.isEmpty =>
        ConfigReader
          .problem(
            lookup,
            s"$OidcPrefix",
            "is required when kui.auth.type is 'oidc'; configure the issuer, clientId, clientSecret and " +
              "redirectUri of the provider"
          )
          .invalidNel
      case _ => draft.validNel
    }

  /** Two configured accounts whose canonical names collide are not merged; the later entry silently
    * overwrites the earlier one inside `ConfiguredUserDirectory.fromRecords`.
    */
  private def rejectDuplicateUserNames(
      lookup: Lookup,
      users: List[(Int, UserDraft)]
  ): Problems[List[UserDraft]] =
    users
      .groupBy((_, entry) => AccountName.canonical(entry.name))
      .toList
      .sortBy((canonical, _) => canonical)
      .collect {
        case (canonical, clashing) if clashing.sizeIs > 1 =>
          val indices = clashing.map((index, _) => index).sorted
          ConfigReader.problem(
            lookup,
            s"$UsersPrefix.${indices.head}.name",
            s"'$canonical' names more than one user (entries ${indices.mkString(", ")}); " +
              "usernames are matched case-insensitively, so give each account a distinct name"
          )
      } match {
      case Nil => users.map((_, entry) => entry).validNel
      case first :: rest => cats.data.Validated.Invalid(cats.data.NonEmptyList(first, rest))
    }

  private def user(lookup: Lookup, index: Int): Problems[(Int, UserDraft)] = {
    val prefix = s"$UsersPrefix.$index"
    val name = ConfigReader
      .required(lookup, s"$prefix.name", "a login name")
      .andThen { raw =>
        UserName.from(raw) match {
          case Right(userName) => userName.value.validNel
          case Left(reason) => ConfigReader.problem(lookup, s"$prefix.name", reason.message).invalidNel
        }
      }
    (
      name,
      ConfigReader
        .required(
          lookup,
          s"$prefix.passwordHash",
          "an encoded password hash, or env:NAME / file:PATH pointing at one"
        )
        .map(SecretRef.parse),
      ConfigReader.boolean(lookup, s"$prefix.mustChangePassword", fallback = false)
    ).mapN((validName, hash, mustChange) =>
      index -> UserDraft(validName, hash, ConfigReader.list(lookup, s"$prefix.groups").toSet, mustChange)
    )
  }

  private val OidcLeaves: List[String] =
    List(
      "issuer",
      "clientId",
      "clientSecret",
      "redirectUri",
      "scopes",
      "usernameClaim",
      "groupsClaim",
      "label",
      "allowUnverifiedEmailWhenAbsent"
    )

  /** The OIDC block, which is absent for most deployments and complete for the rest.
    *
    * Any legal `kui.auth.oidc.*` leaf being configured activates validation of the whole block, so omitting
    * `issuer` while setting `clientId`/`clientSecret`/`redirectUri`/`scopes`/claims is reported as an
    * incomplete configuration rather than silently dropped.
    */
  private def oidc(lookup: Lookup, policy: UrlPolicy): Problems[Option[OidcDraft]] = {
    val configured = OidcLeaves.exists(leaf => ConfigReader.optional(lookup, s"$OidcPrefix.$leaf").isDefined)
    if !configured then none[OidcDraft].validNel
    else
      (
        ConfigReader
          .required(
            lookup,
            s"$OidcPrefix.issuer",
            "the OpenID Connect issuer URL, such as https://accounts.example.com"
          )
          .andThen(validateIssuer(lookup, _, policy)),
        ConfigReader.required(
          lookup,
          s"$OidcPrefix.clientId",
          "the client id registered with the provider"
        ),
        ConfigReader
          .required(
            lookup,
            s"$OidcPrefix.clientSecret",
            "the client secret, normally as env:NAME or file:PATH"
          )
          .map(SecretRef.parse),
        ConfigReader
          .required(
            lookup,
            s"$OidcPrefix.redirectUri",
            "the address this deployment serves the callback on, registered with the provider"
          )
          .andThen(validateRedirectUri(lookup, _)),
        ConfigReader.boolean(lookup, s"$OidcPrefix.allowUnverifiedEmailWhenAbsent", fallback = false)
      ).mapN { (issuer, clientId, clientSecret, redirectUri, allowUnverifiedEmailWhenAbsent) =>
        val configuredScopes = ConfigReader.list(lookup, s"$OidcPrefix.scopes") match {
          case Nil => OidcConfig.DefaultScopes
          case listed => listed
        }
        OidcDraft(
          issuer = issuer,
          clientId = clientId,
          clientSecret = clientSecret,
          redirectUri = redirectUri,
          // `openid` is added rather than demanded: a provider asked for a plain OAuth 2 flow returns no
          // ID token, KUI then has no verified identity, and the operator's mistake would surface as a
          // login that succeeds at the provider and fails here.
          scopes =
            if configuredScopes.contains(OidcConfig.RequiredScope) then configuredScopes
            else OidcConfig.RequiredScope :: configuredScopes,
          usernameClaim =
            ConfigReader.withDefault(lookup, s"$OidcPrefix.usernameClaim", OidcConfig.DefaultUsernameClaim),
          groupsClaim = ConfigReader.optional(lookup, s"$OidcPrefix.groupsClaim"),
          label = ConfigReader.withDefault(lookup, s"$OidcPrefix.label", "your identity provider"),
          allowUnverifiedEmailWhenAbsent = allowUnverifiedEmailWhenAbsent
        )
      }.map(_.some)
  }

  private def validateIssuer(lookup: Lookup, raw: String, policy: UrlPolicy): Problems[String] =
    SafeUrl.from(raw, policy) match {
      case Left(error) => ConfigReader.problem(lookup, s"$OidcPrefix.issuer", error.message).invalidNel
      case Right(safe) =>
        val uri = URI.create(safe.value)
        val scheme = Option(uri.getScheme).map(_.toLowerCase(Locale.ROOT))
        val requiresHttps = !policy.allowPrivate && !policy.allowLoopback
        if requiresHttps && !scheme.contains("https") then
          ConfigReader
            .problem(
              lookup,
              s"$OidcPrefix.issuer",
              "must use the https scheme in production (set KUI_ALLOW_PRIVATE_UPSTREAMS=true only for local development)"
            )
            .invalidNel
        else if Option(uri.getRawQuery).isDefined || Option(uri.getRawFragment).isDefined then
          ConfigReader
            .problem(
              lookup,
              s"$OidcPrefix.issuer",
              "must not contain a query string or fragment (OpenID Connect Discovery 1.0 §3)"
            )
            .invalidNel
        else safe.value.validNel
    }

  /** Redirect URIs target KUI's own browser-facing callback URL (which may legitimately be localhost or a
    * private cluster address), so loopback/private hosts are allowed while non-HTTP(S) schemes, missing
    * hosts, embedded credentials, and fragment components (RFC 6749 §3.1.2) are refused.
    */
  private def validateRedirectUri(lookup: Lookup, raw: String): Problems[String] =
    SafeUrl.from(raw, UrlPolicy.Dev) match {
      case Left(error) => ConfigReader.problem(lookup, s"$OidcPrefix.redirectUri", error.message).invalidNel
      case Right(safe) =>
        if Option(URI.create(safe.value).getRawFragment).isDefined then
          ConfigReader
            .problem(
              lookup,
              s"$OidcPrefix.redirectUri",
              "must not contain a fragment component (RFC 6749 §3.1.2)"
            )
            .invalidNel
        else safe.value.validNel
    }

  /** Follows the `env:` and `file:` references the draft carries.
    *
    * A failure names the reference and never its value — `references environment variable X, which is not
    * set` — which is [[SecretRef.resolve]]'s guarantee and the reason a password hash travels as a
    * [[SecretRef]] this far instead of as a string somebody could log on the way.
    */
  def resolve[F[_]: Sync](draft: Draft, env: Map[String, String]): F[Problems[AuthConfig]] =
    resolve[F](draft, env, _ => None)

  /** Follows the `env:` and `file:` references the draft carries, attributing any resolution problem to the
    * layer (`Cli`, `Env`, or `File`) that supplied the reference.
    */
  def resolve[F[_]: Sync](
      draft: Draft,
      env: Map[String, String],
      lookup: Lookup
  ): F[Problems[AuthConfig]] =
    for {
      users <- draft.users.zipWithIndex.traverse { (user, index) =>
        val key = s"$UsersPrefix.$index.passwordHash"
        SecretRef
          .resolve[F](user.passwordHash, env)
          .map {
            case Right(secret) =>
              FormUserConfig(user.name, secret, user.groups, user.mustChangePassword).validNel
            case Left(reason) =>
              ConfigProblem(
                key,
                reason,
                lookup(key).map(_._1).getOrElse(ConfigSourceName.Default)
              ).invalidNel
          }
      }
      oidcConfig <- draft.oidc.traverse { provider =>
        val key = s"$OidcPrefix.clientSecret"
        SecretRef
          .resolve[F](provider.clientSecret, env)
          .map {
            case Right(secret) =>
              OidcConfig(
                issuer = provider.issuer,
                clientId = provider.clientId,
                clientSecret = secret,
                redirectUri = provider.redirectUri,
                scopes = provider.scopes,
                usernameClaim = provider.usernameClaim,
                groupsClaim = provider.groupsClaim,
                label = provider.label,
                allowUnverifiedEmailWhenAbsent = provider.allowUnverifiedEmailWhenAbsent
              ).validNel
            case Left(reason) =>
              ConfigProblem(
                key,
                reason,
                lookup(key).map(_._1).getOrElse(ConfigSourceName.Default)
              ).invalidNel
          }
      }
    } yield (ConfigReader.all(users), oidcConfig.sequence).mapN((accounts, provider) =>
      AuthConfig(draft.authType, accounts, provider, draft.trustedProxies)
    )
}
