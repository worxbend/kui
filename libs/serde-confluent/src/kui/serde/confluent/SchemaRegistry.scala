package kui.serde.confluent

import java.util.Locale

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.data.NonEmptyList
import cats.effect.Async
import cats.syntax.all.*
import io.circe.parser
import sttp.client4.*
import sttp.model.{StatusCode, Uri}

import kui.config.{SafeUrl, UrlPolicy}
import kui.http.upstream.{UpstreamClient, UpstreamConfig, UpstreamCredentials, UpstreamFailure}
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.kernel.{PositiveInt, Secret}
import kui.serde.SchemaDescription

/** Which of the three registry schema languages a schema is written in.
  *
  * The registry spells these `AVRO`, `JSON` and `PROTOBUF`, and omits the field entirely when the answer is
  * Avro — the format predates the other two. The omission is handled here, once, rather than at each call
  * site, because a missing field that silently means something specific is exactly the kind of thing that is
  * handled correctly in two places out of three.
  */
enum SchemaType {
  case Avro, Json, Protobuf

  /** The registry's own spelling, kept so that an operator comparing KUI's screen with their registry sees
    * the same word (`SchemaDescription.schemaType`).
    */
  def label: String = this match {
    case Avro => "AVRO"
    case Json => "JSON"
    case Protobuf => "PROTOBUF"
  }
}

object SchemaType {

  def fromRegistry(raw: Option[String]): Either[String, SchemaType] =
    raw.map(_.trim.toUpperCase(Locale.ROOT)) match {
      case None | Some("") | Some("AVRO") => Right(Avro)
      case Some("JSON") => Right(Json)
      case Some("PROTOBUF") => Right(Protobuf)
      case Some(other) =>
        Left(
          s"the registry described this schema as '$other', which is not one of the three types KUI " +
            "knows (AVRO, JSON, PROTOBUF)"
        )
    }

  given CanEqual[SchemaType, SchemaType] = CanEqual.derived
}

/** One schema, as the registry holds it.
  *
  * `definition` is the schema text verbatim — the Avro JSON, the JSON Schema document, the `.proto` source —
  * and not a parsed form. Parsing belongs to whichever codec is about to use it, and keeping the text is what
  * lets the "view schema" panel show an operator the same characters their registry shows them.
  */
final case class RegistrySchema(id: Int, schemaType: SchemaType, definition: String) {

  def describe(jsonSchema: Option[String]): SchemaDescription =
    SchemaDescription(schemaType.label, definition, jsonSchema)
}

object RegistrySchema {
  given CanEqual[RegistrySchema, RegistrySchema] = CanEqual.derived
}

/** How KUI proves to a registry that it is allowed to ask.
  *
  * Basic and bearer, never both: a registry configured with two credentials is a registry whose operator does
  * not know which one is in use, and the one that silently loses is the one they will change when the other
  * expires (ADR-014).
  *
  * `External` represents caller-managed credentials (such as OAuth client credentials) that must be supplied
  * explicitly via [[SchemaRegistry.httpWithCredentials]] or [[SchemaRegistrySerdeFactory.withCredentials]].
  * Passing `External` to static [[SchemaRegistry.http]] or [[SchemaRegistrySerdeFactory.apply]] fails closed
  * with an authentication error rather than downgrading to anonymous requests.
  */
enum SchemaRegistryAuth {
  case Anonymous
  case Basic(user: String, password: String)
  case Bearer(token: String)
  case External

  final override def toString: String = this match {
    case Anonymous => "Anonymous"
    case Basic(user, _) => s"Basic($user, ***)"
    case Bearer(_) => "Bearer(***)"
    case External => "External"
  }
}

object SchemaRegistryAuth {

  def basic(user: String, password: Secret[String]): SchemaRegistryAuth =
    Basic(user, password.value)

  def bearer(token: Secret[String]): SchemaRegistryAuth =
    Bearer(token.value)

  given CanEqual[SchemaRegistryAuth, SchemaRegistryAuth] = CanEqual.derived
}

/** Everything KUI needs in order to talk to one cluster's registry.
  *
  * @param urls
  *   in preference order. More than one is a registry cluster, and `libs/http`'s `Failover` is what makes the
  *   second address useful (CL-008).
  * @param schemaCacheSize
  *   how many schemas to hold by id. A schema id is immutable, so a cached schema can never be wrong, only
  *   unused — which is why this cache has a size and no expiry.
  * @param urlPolicy
  *   the same address restriction `libs/http` applies to every other upstream (`ARCHITECTURE.md` ss14). It
  *   has to be a field rather than the default, because a schema registry is very often the one upstream that
  *   legitimately lives on `localhost` or on a private network — the quickstart's does — and
  *   `UrlPolicy.Strict` refuses both. The operator's `KUI_ALLOW_PRIVATE_UPSTREAMS` decides it; passing
  *   `Strict` unconditionally here would mean the relaxation they switched on had no effect.
  * @param subjectCacheTtl
  *   how long the *latest* version of a subject may be reused. This one must expire: registering a new
  *   version is how a schema evolves, and a KUI that cached the latest version forever would keep producing
  *   against a schema the topic has moved on from.
  */
final case class SchemaRegistryConfig(
    urls: NonEmptyList[SafeUrl],
    auth: SchemaRegistryAuth = SchemaRegistryAuth.Anonymous,
    callTimeout: FiniteDuration = 10.seconds,
    urlPolicy: UrlPolicy = UrlPolicy.Strict,
    schemaCacheSize: Long = 1000L,
    subjectCacheTtl: FiniteDuration = 30.seconds
) {

  /** The registry as `libs/http` sees it: an upstream with a name, a bulkhead, a breaker and a failover list.
    *
    * The registry gets KUI's resilience stack rather than its own for the reason `Failover`'s own comment
    * gives — it was written with this upstream in mind. A registry that stops answering must degrade the
    * serde picker and nothing else.
    */
  def upstream: UpstreamConfig =
    UpstreamConfig(
      name = SchemaRegistry.UpstreamName,
      urls = urls,
      callTimeout = callTimeout,
      // Reads only, and every one of them idempotent: fetching a schema by id twice returns the same schema.
      maxRetries = 2,
      maxConcurrent = PositiveInt.unsafe(16),
      urlPolicy = urlPolicy
    )

  override def toString: String =
    s"SchemaRegistryConfig(${urls.toList.map(_.value).mkString(", ")}, $auth, $callTimeout, " +
      s"$urlPolicy, $schemaCacheSize, $subjectCacheTtl)"
}

/** The registry, reduced to the three questions decoding and encoding actually ask.
  *
  * Deliberately not the whole REST surface. ADR-014 splits the registry in two: *management* — subjects,
  * versions, compatibility, modes, contexts — belongs to the future `kui-schema-service`, which exposes it as
  * a screen; *wire format* belongs here, and needs only enough of the API to turn a schema id into a schema
  * and a topic into its current schema. Putting the management calls here as well would give KUI two registry
  * clients that both drift, and the one nobody is looking at would drift further.
  */
trait SchemaRegistry[F[_]] {

  /** The schema a record was written with. The id comes out of the record's own header. */
  def schemaById(id: Int): F[Either[KuiError, RegistrySchema]]

  /** The schema a record would be written with now, for one subject.
    *
    * `None` rather than an error when the subject does not exist: a topic with no registered schema is an
    * ordinary topic, not a broken one, and it is how `canSerialize` answers "no" without inventing a failure.
    */
  def latestForSubject(subject: String): F[Either[KuiError, Option[RegistrySchema]]]
}

object SchemaRegistry {

  /** The name this upstream is known by in metrics, spans and errors. A name, never a URL. */
  val UpstreamName: String = "schema-registry"

  /** Default ceiling for one Schema Registry HTTP response body. */
  val DefaultMaxResponseBytes: Long = 10L * 1024L * 1024L

  /** What KUI accepts from the registry: the vendor type first, then plain JSON for compatible registries. */
  val AcceptHeader: String =
    "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json, application/json"

  private val MaxSubjectLength: Int = 255

  /** The default `TopicNameStrategy` subject: the topic, a dash, then `key` or `value`.
    *
    * The other two Confluent strategies (`RecordNameStrategy`, `TopicRecordNameStrategy`) need the record's
    * own type name, which is inside the payload KUI has not decoded yet, so they cannot be applied on the
    * read path at all. They are a produce-time option and belong with the produce form, not here.
    */
  def subjectFor(topic: String, targetLabel: String): String = s"$topic-$targetLabel"

  /** The registry over HTTP.
    *
    * @param backend
    *   the *resilient* backend from `UpstreamClient`, not a raw one. Everything about timeouts, retries,
    *   failover and the circuit breaker is already in it, which is why nothing in this file mentions any of
    *   them.
    * @param baseUrl
    *   the registry's address. Only its *origin* — scheme, host, port — is used to build a request, and any
    *   path it carries is deliberately ignored here: `UpstreamClient` rebases every request onto the address
    *   it chose and prefixes that address's own path (`Failover.rebase`), so a registry published under a
    *   prefix such as `http://registry:8080/apis/ccompat/v7` would otherwise get the prefix twice and answer
    *   404 to every lookup. Which host a request actually goes to is the backend's decision in any case,
    *   because failover may send it to the second address.
    */
  def http[F[_]: Async](backend: Backend[F], baseUrl: SafeUrl, auth: SchemaRegistryAuth): SchemaRegistry[F] =
    http[F](backend, baseUrl, auth, DefaultMaxResponseBytes)

  def http[F[_]: Async](
      backend: Backend[F],
      baseUrl: SafeUrl,
      auth: SchemaRegistryAuth,
      maxResponseBytes: Long
  ): SchemaRegistry[F] =
    credentialsFor[F](auth) match {
      case Right(credentials) =>
        httpWithCredentials[F](backend, baseUrl, credentials, maxResponseBytes)
      case Left(error) =>
        failing[F](error)
    }

  /** The registry over HTTP authenticated through [[UpstreamCredentials]], supporting both static credentials
    * and dynamic OAuth client-credentials token providers.
    */
  def httpWithCredentials[F[_]: Async](
      backend: Backend[F],
      baseUrl: SafeUrl,
      credentials: UpstreamCredentials[F],
      maxResponseBytes: Long = DefaultMaxResponseBytes
  ): SchemaRegistry[F] =
    new Http[F](backend, baseUrl, credentials, math.max(1L, maxResponseBytes))

  private[confluent] val ExternalAuthError: KuiError =
    InfrastructureError.AuthFailed(UpstreamName)

  private[confluent] def credentialsFor[F[_]: Async](
      auth: SchemaRegistryAuth
  ): Either[KuiError, UpstreamCredentials[F]] =
    auth match {
      case SchemaRegistryAuth.Anonymous => Right(UpstreamCredentials.anonymous[F])
      case SchemaRegistryAuth.Basic(user, password) =>
        Right(UpstreamCredentials.basic[F](user, Secret(password)))
      case SchemaRegistryAuth.Bearer(token) => Right(UpstreamCredentials.bearer[F](Secret(token)))
      case SchemaRegistryAuth.External => Left(ExternalAuthError)
    }

  private def failing[F[_]: Async](error: KuiError): SchemaRegistry[F] =
    new SchemaRegistry[F] {
      def schemaById(id: Int): F[Either[KuiError, RegistrySchema]] =
        if id <= 0 then
          Async[F].pure(
            Left(
              ApplicationError.Invalid(
                s"schema id must be positive, got $id",
                List(FieldError.of("id", "must be greater than 0"))
              )
            )
          )
        else Async[F].pure(Left(error))

      def latestForSubject(subject: String): F[Either[KuiError, Option[RegistrySchema]]] =
        validateSubject(subject) match {
          case Left(invalid) => Async[F].pure(Left(invalid))
          case Right(_) => Async[F].pure(Left(error))
        }
    }

  private def validateSubject(subject: String): Either[KuiError, String] = {
    val trimmed = subject.trim
    if trimmed.isEmpty then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not be blank",
          List(FieldError.of("subject", "must not be blank"))
        )
      )
    else if subject.length > MaxSubjectLength then
      Left(
        ApplicationError.Invalid(
          s"schema registry subject must be at most $MaxSubjectLength characters",
          List(FieldError.of("subject", s"must be at most $MaxSubjectLength characters"))
        )
      )
    else if subject == "." || subject == ".." || trimmed == "." || trimmed == ".." then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not be a dot path segment",
          List(FieldError.of("subject", "must not be '.' or '..'"))
        )
      )
    else if subject.exists(ch => ch == '/' || ch == '\\' || ch == '?' || ch == '#') then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not contain '/', '\\', '?' or '#'",
          List(FieldError.of("subject", "must not contain '/', '\\', '?' or '#'"))
        )
      )
    else if subject.exists(ch => Character.isISOControl(ch) || ch == '\u2028' || ch == '\u2029') then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not contain control characters",
          List(FieldError.of("subject", "must not contain control characters"))
        )
      )
    else Right(subject)
  }

  final private class Http[F[_]: Async](
      backend: Backend[F],
      baseUrl: SafeUrl,
      credentials: UpstreamCredentials[F],
      maxResponseBytes: Long
  ) extends SchemaRegistry[F] {

    /** The origin of the configured address, with its path, query and fragment dropped for the reason given
      * above.
      */
    private val root: Uri =
      Uri
        .parse(baseUrl.value)
        .getOrElse(uri"http://schema-registry.invalid")
        .withPath(Nil)
        .withParams(Map.empty)
        .fragment(None)

    def schemaById(id: Int): F[Either[KuiError, RegistrySchema]] =
      if id <= 0 then
        Async[F].pure(
          Left(
            ApplicationError.Invalid(
              s"schema id must be positive, got $id",
              List(FieldError.of("id", "must be greater than 0"))
            )
          )
        )
      else
        get(root.addPath("schemas", "ids", id.toString)).map(_.flatMap {
          case None =>
            Left(
              ApplicationError.NotFound("schema", id.toString, ErrorCode.SchemaNotFound): KuiError
            )
          case Some(body) => parseSchema(body, Some(id))
        })

    def latestForSubject(subject: String): F[Either[KuiError, Option[RegistrySchema]]] =
      validateSubject(subject) match {
        case Left(error) => Async[F].pure(Left(error))
        case Right(valid) =>
          get(root.addPath("subjects", valid, "versions", "latest")).map(_.flatMap {
            case None => Right(None)
            case Some(body) => parseSchema(body, None).map(Some(_))
          })
      }

    /** One GET. `None` is a 404, which both callers treat as an answer rather than a failure.
      *
      * The two "not found" cases are not the same thing and both arrive as 404: a subject that has never been
      * registered, and a schema id that does not exist. Which of them a 404 means is the caller's business,
      * so this returns the absence and says nothing about what it means.
      */
    private def get(uri: Uri): F[Either[KuiError, Option[String]]] = {
      val request = basicRequest
        .get(uri)
        .followRedirects(false)
        .header("Accept", AcceptHeader)
        // sttp's JVM backend enforces this while receiving the stream, before `asStringAlways` buffers an
        // unbounded body.
        .maxResponseBodyLength(maxResponseBytes)
        .response(asStringAlways)

      credentials
        .authenticate(request)
        .flatMap {
          case Left(failure) =>
            Async[F].pure(Left(UpstreamCredentials.toKuiError(UpstreamName, failure)))
          case Right(authenticatedRequest) =>
            authenticatedRequest
              .send(backend)
              .map { response =>
                // BackendStub does not enforce request options, and non-JVM backends may only expose a
                // materialized body, so enforce the UTF-8 byte ceiling defensively here as well.
                if UpstreamClient.exceedsUtf8ByteLimit(response.body, maxResponseBytes) then
                  Left(responseTooLarge)
                else if response.code == StatusCode.NotFound then Right(None)
                else if response.code.isSuccess then Right(Some(response.body))
                else if response.code == StatusCode.Unauthorized || response.code == StatusCode.Forbidden then
                  Left(InfrastructureError.AuthFailed(UpstreamName))
                else Left(InfrastructureError.Upstream(UpstreamName, response.code.code))
              }
        }
        .recover {
          // The resilient backend carries its typed error inside this one exception rather than losing it in
          // a message. Anything else really is unexpected and is reported as an unreachable upstream, which
          // is the honest description of "the call did not produce a response".
          case UpstreamFailure(error) => Left(error)
          case failure if UpstreamClient.isResponseLimitCause(failure) => Left(responseTooLarge)
          case failure: Exception =>
            Left(InfrastructureError.Unreachable(UpstreamName, UpstreamClient.safeFailureCause(failure)))
        }
    }

    /** The registry's `{schema, schemaType, id}` object.
      *
      * `expectedId` is supplied on the by-id path because the response to `GET /schemas/ids/{id}` does not
      * repeat the id, and the caller already knows it. On the by-subject path the response does carry one and
      * it is the only place the id can come from.
      */
    private def parseSchema(body: String, expectedId: Option[Int]): Either[KuiError, RegistrySchema] =
      parser.parse(body).left.map(_ => malformed("it is not JSON")).flatMap { json =>
        val cursor = json.hcursor
        for {
          definition <- cursor
            .get[String]("schema")
            .left
            .map(_ => malformed("it has no 'schema' field holding the schema text"))
          rawType <- cursor
            .get[Option[String]]("schemaType")
            .left
            .map(_ => malformed("its 'schemaType' field is not a string"))
          schemaType <- SchemaType.fromRegistry(rawType).left.map(malformed)
          id <- expectedId match {
            case Some(expected) => Right(expected)
            case None =>
              cursor
                .get[Int]("id")
                .left
                .map(_ => malformed("it has no 'id' field"))
          }
          validId <-
            if id > 0 then Right(id)
            else Left(malformed(s"its 'id' field must be positive, got $id"))
        } yield RegistrySchema(validId, schemaType, definition)
      }

    private def responseTooLarge: KuiError =
      InfrastructureError.Remote(
        ErrorCode.UpstreamUnavailable,
        s"$UpstreamName response exceeded its configured size limit",
        Nil
      )

    /** The registry answered, and the answer was not one KUI can use.
      *
      * `Remote` and not `Unreachable`: `Unreachable.message` deliberately names only the upstream, because a
      * connection failure's text routinely contains hosts and credentials, so the explanation would be
      * dropped on the floor. This failure's text is written here from the shape of the response and contains
      * nothing the registry sent, so it is safe to show — and it is the only thing that tells an operator
      * their "registry" is in fact a proxy's error page.
      */
    private def malformed(why: String): KuiError =
      InfrastructureError.Remote(
        ErrorCode.UpstreamUnavailable,
        s"the schema registry's answer could not be understood: $why",
        Nil
      )
  }
}
