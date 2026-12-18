package kui.identity.api

import java.time.Instant
import java.util.Base64

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.data.NonEmptyList
import cats.effect.{IO, Ref}
import io.circe.parser.parse
import io.circe.{Encoder, Json}
import org.typelevel.otel4s.metrics.MeterProvider
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.model.Uri
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.contracts.KuiEndpoint
import kui.http.principal.{PrincipalVerification, SecuredRoutes}
import kui.identity.application.*
import kui.identity.domain.*
import kui.kernel.error.KuiError
import kui.kernel.{RoleName, Secret, ServiceId, UserName}
import kui.observability.Telemetry
import kui.security.*
import kui.security.audit.{AuthAuditSink, AuthenticationRecord}
import kui.testkit.fakes.FakeStructuredLogger

/** `kui-identity-service` over Tapir's stub interpreter: the routes `IdentityApi.routes` builds and the
  * interceptor chain `IdentityApi.interceptors` builds, with real use cases over counting fakes and no
  * socket.
  *
  * The fakes count what they were asked, because the claims this service has to keep are about *order*: an
  * unsigned or misdirected call is refused before a password is compared or a provider is contacted, and the
  * only way to see that from outside is to ask the thing on the far side of the use case whether it was used.
  */
object IdentityTestServer {

  val Password: String = "correct horse battery staple"

  val Ada: UserName = UserName.unsafe("ada")

  val Operators: RoleName = RoleName.unsafe("operators")

  /** What the fake provider puts in front of every authorization URL. */
  val AuthorizeUrl: String = "https://accounts.example.com/authorize"

  /** An exception message nobody outside this process may ever read. */
  val Canary: String = "canary-secret-from-the-directory"

  /** Thirty-two bytes, which is the shortest key HS256 accepts. */
  private def key(byte: Byte): SigningKey =
    SigningKey("test-1", Secret(Array.fill[Byte](32)(byte)), Instant.parse("2020-01-01T00:00:00Z"))

  private def codecWith(byte: Byte): PrincipalCodec[IO] =
    JwsPrincipalCodec
      .make[IO](NonEmptyList.of(key(byte)), "kui-gateway")
      .getOrElse(throw new IllegalStateException("the test signing key is too short for HS256"))

  /** The gateway's codec: the one the service under test trusts. */
  val codec: PrincipalCodec[IO] = codecWith(7)

  /** A codec with the same key id and a different secret: a token whose signature nobody here trusts. */
  val forger: PrincipalCodec[IO] = codecWith(9)

  // -----------------------------------------------------------------------------------------------
  // Fakes
  // -----------------------------------------------------------------------------------------------

  /** Passwords compared as base64 of their bytes; PBKDF2 is `Pbkdf2PasswordHasherSuite`'s subject. */
  final class CountingHasher(val calls: Ref[IO, Int]) extends PasswordHasher[IO] {

    def hash(password: Secret[String]): IO[PasswordHash] =
      calls.update(_ + 1).as(PasswordHash(PasswordAlgorithm.Current, 1, "c2FsdA", encode(password.value)))

    def verify(password: Secret[String], against: PasswordHash): IO[Boolean] =
      calls.update(_ + 1).as(against.hashBase64 == encode(password.value))
  }

  private def encode(raw: String): String =
    Base64.getUrlEncoder.withoutPadding.encodeToString(raw.getBytes("UTF-8"))

  def account(mustChangePassword: Boolean = false, groups: Set[String] = Set.empty): UserRecord =
    UserRecord(
      Ada,
      PasswordHash(PasswordAlgorithm.Current, 1, "c2FsdA", encode(Password)),
      groups,
      mustChangePassword
    )

  /** A directory that counts lookups, remembers writes, and can be told to throw. */
  final class CountingDirectory(
      state: Ref[IO, Map[String, UserRecord]],
      val lookups: Ref[IO, Int],
      broken: Boolean
  ) extends UserDirectory[IO] {

    def find(username: String): IO[Option[UserRecord]] =
      lookups.update(_ + 1) >>
        (if broken then IO.raiseError(new IllegalStateException(Canary))
         else state.get.map(_.get(username.trim.toLowerCase)))

    def update(record: UserRecord): IO[Either[UpdateRefused, Unit]] =
      state.update(_ + (record.name.value.toLowerCase -> record)).as(Right(()))

    def snapshot: IO[Map[String, UserRecord]] = state.get
  }

  /** A provider that hands out a fixed address and turns any code into Ada, counting both halves. */
  final class CountingProvider(
      val starts: Ref[IO, List[String]],
      val completions: Ref[IO, List[String]],
      groups: Set[String]
  ) extends OidcProviderPort[IO] {

    def start(state: String): IO[Either[KuiError, (String, PendingLogin)]] =
      starts
        .update(_ :+ state)
        .as(Right(s"$AuthorizeUrl?state=$state" -> PendingLogin("the-nonce", Secret("the-verifier"))))

    def complete(code: String, pending: PendingLogin): IO[Either[KuiError, Identity]] =
      completions.update(_ :+ code).as(Right(Identity(Ada, groups)))
  }

  final class RecordingAudit(val entries: Ref[IO, List[AuthenticationRecord]]) extends AuthAuditSink[IO] {
    def record(entry: AuthenticationRecord): IO[Unit] = entries.update(_ :+ entry)
  }

  final case class Rig(
      backend: Backend[IO],
      routes: List[ServerEndpoint[Any, IO]],
      directory: CountingDirectory,
      hasher: CountingHasher,
      provider: CountingProvider,
      challenges: SingleUseTokens[IO, UserName]
  ) {

    /** Every call that reached a dependency a use case consults: the directory, the hasher, the provider. */
    def dependencyCalls: IO[Int] =
      for {
        found <- directory.lookups.get
        hashed <- hasher.calls.get
        started <- provider.starts.get
        completed <- provider.completions.get
      } yield found + hashed + started.size + completed.size
  }

  /** The service, assembled the way `IdentityWiring` assembles it, minus the socket. */
  def rig(
      config: IdentityConfig,
      accounts: List[UserRecord] = List(account()),
      brokenDirectory: Boolean = false,
      providerGroups: Set[String] = Set.empty
  ): IO[Rig] =
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.identity")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- IdentityApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      state <- Ref.of[IO, Map[String, UserRecord]](accounts.map(a => a.name.value.toLowerCase -> a).toMap)
      lookups <- Ref.of[IO, Int](0)
      directory = new CountingDirectory(state, lookups, brokenDirectory)
      hasher <- Ref.of[IO, Int](0).map(new CountingHasher(_))
      starts <- Ref.of[IO, List[String]](Nil)
      completions <- Ref.of[IO, List[String]](Nil)
      provider = new CountingProvider(starts, completions, providerGroups)
      audit <- Ref.of[IO, List[AuthenticationRecord]](Nil).map(new RecordingAudit(_))
      challenges <- SingleUseTokens.make[IO, UserName]()
      pending <- SingleUseTokens.make[IO, PendingLogin]()
      routes = IdentityApi.routes[IO](
        new SettingsUseCase[IO](config),
        new LoginUseCase[IO](config, directory, hasher, challenges, audit, logger),
        new ChangePasswordUseCase[IO](config, directory, hasher, challenges, audit),
        new PermissionsUseCase[IO](config),
        new OidcLoginUseCase[IO](config, provider, pending, audit, logger),
        Nil,
        codec,
        rejections,
        logger
      )
    } yield Rig(
      TapirStubInterpreter(interceptors, BackendStub[IO](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend(),
      routes,
      directory,
      hasher,
      provider,
      challenges
    )

  // -----------------------------------------------------------------------------------------------
  // Requests
  // -----------------------------------------------------------------------------------------------

  val settingsPath: String = "/identity/settings"
  val loginPath: String = "/identity/login"
  val passwordPath: String = "/identity/password"
  val permissionsPath: String = "/identity/permissions"
  val oidcStartPath: String = "/identity/oidc/start"
  val oidcCallbackPath: String = "/identity/oidc/callback"

  def address(path: String): Uri = Uri.unsafeParse(s"http://identity$path")

  /** The digest the gateway puts in a token for a body: SHA-256 over the canonical bytes (ADR-020 Amd. 1). */
  def bodyDigest[A: Encoder](method: String, path: String, body: A): RequestDigest =
    RequestDigests.of(method, path, SecuredRoutes.bodyBytes(body))

  /** A token for one call, with every claim a case might want to get wrong exposed as a parameter. */
  def token(
      digest: RequestDigest,
      roles: Set[RoleName] = Set.empty,
      audience: ServiceId = IdentityApi.Id,
      validFor: FiniteDuration = 60.seconds,
      issuedAgo: FiniteDuration = 0.seconds,
      signer: PrincipalCodec[IO] = codec
  ): IO[SignedPrincipal] =
    IO.realTimeInstant.flatMap { now =>
      val issuedAt = now.minusSeconds(issuedAgo.toSeconds)

      signer.sign(
        PrincipalClaims(
          subject = Ada,
          roles = roles,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = issuedAt,
          expiresAt = issuedAt.plusSeconds(validFor.toSeconds),
          audience = audience,
          requestDigest = digest
        )
      )
    }

  def send(rig: Rig, request: Request[Either[String, String]]): IO[Response[String]] =
    request.response(asStringAlways).send(rig.backend)

  /** A body-less call, signed over its request line. */
  def get(rig: Rig, path: String, roles: Set[RoleName] = Set.empty): IO[Response[String]] =
    token(RequestDigest.ofRequestLine("GET", path), roles).flatMap(signed =>
      send(rig, basicRequest.get(address(path)).header(KuiEndpoint.PrincipalHeader, signed.value))
    )

  def postEmpty(rig: Rig, path: String): IO[Response[String]] =
    token(RequestDigest.ofRequestLine("POST", path)).flatMap(signed =>
      send(rig, basicRequest.post(address(path)).header(KuiEndpoint.PrincipalHeader, signed.value))
    )

  /** A bodied call, sent with exactly the bytes the token was signed over. */
  def post[A: Encoder](rig: Rig, path: String, body: A): IO[Response[String]] =
    token(bodyDigest("POST", path, body)).flatMap(signed => postSigned(rig, path, body, signed))

  def postSigned[A: Encoder](rig: Rig, path: String, body: A, signed: SignedPrincipal): IO[Response[String]] =
    postRaw(rig, path, new String(SecuredRoutes.bodyBytes(body), "UTF-8"), Some(signed))

  def postRaw(rig: Rig, path: String, body: String, signed: Option[SignedPrincipal]): IO[Response[String]] = {
    val base = basicRequest.post(address(path)).body(body).contentType("application/json")
    send(rig, signed.fold(base)(token => base.header(KuiEndpoint.PrincipalHeader, token.value)))
  }

  def json(response: Response[String]): Json =
    parse(response.body)
      .fold(failure => sys.error(s"not JSON: ${failure.message} in ${response.body}"), identity)
}
