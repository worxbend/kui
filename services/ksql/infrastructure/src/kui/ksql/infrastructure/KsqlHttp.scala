package kui.ksql.infrastructure

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.concurrent.Channel
import fs2.{Pipe, Stream}
import io.circe.{parser, Json}
import sttp.capabilities.Effect
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.model.{StatusCode, Uri}

import kui.config.SafeUrl
import kui.http.upstream.{UpstreamClient, UpstreamFailure}
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.ksql.application.KsqlClient
import kui.ksql.domain.*

/** ksqlDB's REST API, as KUI's own client.
  *
  * ==Which API this assumes==
  *
  * ksqlDB **0.14 and later**, which is Confluent Platform 6.1 and later, over HTTP/1.1. Two endpoints are
  * used and no others:
  *
  *   - `POST /ksql` — everything that finishes and is not a query: `SHOW`, `CREATE`, `DROP`, `TERMINATE`,
  *     `INSERT`. It answers a JSON array of entities, one per statement sent.
  *   - `POST /query` — the queries. It answers a JSON array whose first element is a `header` carrying the
  *     result schema and whose remaining elements are `row` objects, **chunked as they are produced**. For a
  *     pull query the array completes; for a push query it does not, which is the whole reason this client
  *     reads it as a stream of lines rather than as a document.
  *
  * `/query-stream` — the newer, better endpoint — is deliberately not used: it requires HTTP/2, and the
  * transport this process shares with every other upstream is HTTP/1.1. ADR-055 §2 records that and names
  * what changing it would cost.
  *
  * ==Two roots, and they are not the same, which is a trap this file exists to make visible==
  *
  * [[callRoot]] has the configured **path stripped**, because the requests built from it go through the
  * resilient backend, whose `Failover.rebase` replaces the scheme and authority and *prefixes the base URL's
  * own path*. A request built against the full configured URL therefore has that path applied twice, which
  * for a ksqlDB behind an ingress at `/ksql` produces `/ksql/ksql/ksql` and a 404 that looks exactly like an
  * address that is not a ksqlDB. `RegistryHttp` cost that service a milestone by getting this wrong.
  *
  * [[streamRoot]] keeps the path, because the push query does **not** go through the resilient backend and
  * nothing rebases it. It cannot go through that backend: a `StreamRequest` needs a `StreamBackend`, and — as
  * important — a bulkhead permit held for the length of a push query is a permit held for minutes, which
  * would let three open queries starve every other call to the same server. So a push query has the timeout
  * and the cancellation chain and it does not have the breaker; ADR-055 §5 states that trade with its cost.
  *
  * ==Nothing here throws==
  *
  * Every method answers a `KuiError` on the left, including the stream, whose left is its terminal element. A
  * server that is down, slow, starting up or rejecting KUI's credentials arrives as a value, because the
  * caller has to keep the rest of the product working while this one upstream is broken.
  */
final class KsqlHttp[F[_]: Async](
    calls: Backend[F],
    streaming: StreamBackend[F, Fs2Streams[F]],
    baseUrl: SafeUrl,
    streamTimeout: FiniteDuration,
    credentials: KsqlCredentials[F],
    maxStatementResponseBytes: Long,
    maxPullQueryResponseBytes: Long
) extends KsqlClient[F] {

  def this(
      calls: Backend[F],
      streaming: StreamBackend[F, Fs2Streams[F]],
      baseUrl: SafeUrl,
      streamTimeout: FiniteDuration,
      credentials: KsqlCredentials[F]
  ) = this(
    calls,
    streaming,
    baseUrl,
    streamTimeout,
    credentials,
    KsqlHttp.MaxStatementResponseBytes,
    KsqlHttp.MaxPullQueryResponseBytes
  )

  import KsqlHttp.*

  private val statementResponseLimit: Long = math.max(1L, maxStatementResponseBytes)
  private val pullQueryResponseLimit: Long = math.max(1L, maxPullQueryResponseBytes)

  /** The address the pooled, broker-protected calls are built against: **path stripped**. */
  private val callRoot: Uri =
    Uri.parse(baseUrl.value).getOrElse(uri"http://ksqldb.invalid").withWholePath("")

  /** The address the push query is built against: **path kept**, because nothing rebases it. */
  private val streamRoot: Uri = Uri.parse(baseUrl.value).getOrElse(uri"http://ksqldb.invalid")

  def objects: F[Either[KuiError, KsqlObjects]] =
    statement(ListingStatements).map(_.flatMap(entities => Right(objectsFrom(entities))))

  def execute(statement: KsqlStatement): F[Either[KuiError, StatementOutcome]] =
    if statement.push then
      // The port's contract says a push query never reaches here. If one does it is a defect in the
      // caller, and the adapter says so rather than opening an unbounded response and buffering it into
      // a document that will never be complete.
      ApplicationError
        .InvalidState(
          "a push query reached the ksqlDB statement adapter; it is answered by the stream endpoint"
        )
        .asLeft[StatementOutcome]
        .pure[F]
    else if statement.query then pullQuery(statement)
    else this.statement(statement.canonical).map(_.flatMap(commandOutcome))

  /** The push query, as frames.
    *
    * `interruptAfter` is `kui.clusters.<n>.ksql.streamTimeout` and is the reason that key exists: a push
    * query does not finish, so a browser tab somebody left open would otherwise hold a query running on the
    * server for as long as the process lives. The interruption produces a normal end of stream, which the
    * `api` layer turns into ADR-035's `done` with reason `budget` — a different sentence from the `exhausted`
    * that [[QueryFrame.Ended]] carries, because "your five minutes are up" and "the query finished" are
    * different things to tell somebody watching a live topic.
    */
  def rows(statement: KsqlStatement): Stream[F, Either[KuiError, QueryFrame]] =
    Stream
      .eval(Channel.bounded[F, Either[KuiError, QueryFrame]](StreamChannelCapacity))
      .flatMap { channel =>
        Stream
          .eval(
            Async[F].defer(
              credentials.authenticateStream(
                basicRequest
                  .post(streamRoot.addPath(QueryPath))
                  .body(payloadFor(statement.canonical))
                  .contentType(MediaType)
                  .header("Accept", MediaType)
                  // Push queries may stop reading before HTTP chunk EOF (on QueryFrame.Ended, in-stream
                  // error, or downstream close); forbid keep-alive reuse so a half-read chunked socket is
                  // always shut down rather than recycled into the streaming pool.
                  .header("Connection", "close")
                  .followRedirects(false)
                  .readTimeout(Duration.Inf)
                  .response(streamResponseAs(channel))
              )
            )
          )
          .flatMap {
            case Left(error) => Stream.emit(error.asLeft[QueryFrame])
            case Right(request) => startQueryPump(request, channel)
          }
      }
      .handleErrorWith(failure => Stream.emit(thrown(failure).asLeft[QueryFrame]))

  private def streamResponseAs(
      channel: Channel[F, Either[KuiError, QueryFrame]]
  ): StreamResponseAs[Option[String], Fs2Streams[F] & Effect[F]] =
    fromMetadata(
      ignore.map(_ => none[String]),
      ConditionalResponseAs(
        _.isSuccess,
        asStreamAlways(Fs2Streams[F]) { body =>
          body
            .through(boundedLines(MaxStreamFrameBytes))
            .map {
              case Left(error) => Some(Left(error))
              case Right(line) => frameOf(line)
            }
            .unNone
            .takeThrough {
              case Right(_: QueryFrame.Ended) | Left(_) => false
              case Right(_) => true
            }
            .evalMap(channel.send)
            .takeWhile(_.isRight)
            .compile
            .drain
            .as(none[String])
        }
      ),
      ConditionalResponseAs(
        _ => true,
        asStreamAlways(Fs2Streams[F]) { body =>
          // A failure status on a stream arrives before any frame, so it is the whole answer.
          // Drain under a strict byte ceiling inside the managed response scope to recover ksqlDB's
          // own sentence about what was wrong.
          body
            .take(MaxErrorResponseBytes)
            .through(fs2.text.utf8.decode)
            .compile
            .string
            .map(Some(_))
        }
      )
    )

  private def startQueryPump(
      request: StreamRequest[Option[String], Fs2Streams[F] & Effect[F]],
      channel: Channel[F, Either[KuiError, QueryFrame]]
  ): Stream[F, Either[KuiError, QueryFrame]] = {
    val pump: F[Unit] =
      request
        .send(streaming)
        .flatMap { response =>
          response.body.traverse_(errorBody =>
            channel.send(errorFrom(response.code, errorBody).asLeft[QueryFrame]).void
          )
        }
        .handleErrorWith(failure => channel.send(thrown(failure).asLeft[QueryFrame]).void)
        .guarantee(channel.close.void)

    Stream
      .resource(
        pump.background *> Resource.onFinalize(channel.close.void)
      )
      .flatMap(_ => channel.stream)
      .interruptAfter(streamTimeout)
  }

  // -----------------------------------------------------------------------------------------------
  // POST /ksql
  // -----------------------------------------------------------------------------------------------

  /** One or more statements through `/ksql`, answered as the entities ksqlDB rendered. */
  private def statement(text: String): F[Either[KuiError, List[Json]]] =
    send(
      basicRequest
        .post(callRoot.addPath(KsqlPath))
        .body(payloadFor(text))
        .contentType(MediaType),
      maxResponseBytes = statementResponseLimit
    ).map(_.flatMap(KsqlJsonCodec.entitiesOf))

  /** A pull query through `/query`, read to the end because a pull query has one.
    *
    * Unlike the push query above, this does not stream — a pull query's array completes, so it is read whole
    * and parsed as a document. "Whole" still has a ceiling: [[KsqlHttp.MaxPullQueryResponseBytes]] bounds how
    * much of ksqlDB's answer this call will hold in memory, the same way a request body is bounded elsewhere
    * (`CompatibilityCheckUseCase.MaxDefinitionBytes`), because a `SELECT * FROM <large topic>` with no
    * `LIMIT` would otherwise let one request buffer an unbounded amount of ksqlDB's JSON into this process's
    * heap — a process every other cluster's schema, connect and cluster calls share.
    */
  private def pullQuery(statement: KsqlStatement): F[Either[KuiError, StatementOutcome]] =
    send(
      basicRequest
        .post(callRoot.addPath(QueryPath))
        .body(payloadFor(statement.canonical))
        .contentType(MediaType),
      maxResponseBytes = pullQueryResponseLimit
    ).map(_.flatMap(KsqlJsonCodec.decodePullQuery))

  private def payloadFor(text: String): String =
    Json.obj("ksql" -> Json.fromString(text), "streamsProperties" -> Json.obj()).noSpaces

  /** Authenticate, send, and turn everything that is not a usable response into a typed error.
    *
    * The server's response body is **read** on a failure and reduced to its own `message` field, which is
    * where ksqlDB writes the sentence it wrote for a human — `line 1:8: mismatched input 'FROM'` or
    * `Cannot drop ORDERS. The following queries read from this source: [...]`. ADR-034 forbids echoing an
    * upstream body wholesale; one field it wrote for this purpose is the difference between "ksqlDB said no,
    * and here is why" and a status code.
    */
  private def send(
      request: Request[Either[String, String]],
      maxResponseBytes: Long
  ): F[Either[KuiError, String]] =
    Async[F]
      .defer(
        credentials
          .authenticate(
            request
              .header("Accept", MediaType)
              .followRedirects(false)
              .maxResponseBodyLength(maxResponseBytes)
              .response(asStringAlways)
          )
          .flatMap {
            case Left(error) => error.asLeft[String].pure[F]
            case Right(authenticated) =>
              authenticated
                .send(calls)
                .map { response =>
                  // Http4sBackend enforces `maxResponseBodyLength` stream-wise before materialization;
                  // keep a defensive UTF-8 byte check for BackendStub and non-streaming transports.
                  if UpstreamClient.exceedsUtf8ByteLimit(response.body, maxResponseBytes) then
                    Left(responseTooLarge(maxResponseBytes))
                  else if response.code.isSuccess then Right(response.body)
                  else Left(errorFrom(response.code, response.body))
                }
          }
      )
      .recover {
        // Response-limit violations wrapped by UpstreamClient carry a private marker and must be
        // classified as ErrorCode.UpstreamKsql before the generic UpstreamFailure arm.
        case failure: UpstreamFailure if UpstreamClient.isResponseLimitFailure(failure) =>
          Left(responseTooLarge(maxResponseBytes))
        case failure if UpstreamClient.isResponseLimitCause(failure) =>
          Left(responseTooLarge(maxResponseBytes))
        // The resilient backend carries its typed error inside this one exception rather than losing
        // it in a message. A response past `maxResponseBytes` is reported the same way a malformed one
        // is, because both are "ksqlDB answered something this call cannot use", not an unreachable
        // upstream. Anything else is genuinely unexpected and is reported as an upstream that did not
        // produce a response, which is the honest description.
        case UpstreamFailure(error) => Left(error)
        case NonFatal(failure) => Left(thrown(failure))
      }

  private def responseTooLarge(limit: Long): KuiError =
    KsqlJsonCodec.malformed(s"its answer was larger than the $limit-byte limit KUI enforces on this call")

  private def upstreamName: String = UpstreamName

  private def thrown(failure: Throwable): KuiError =
    failure match {
      case UpstreamFailure(error) => error
      case other =>
        InfrastructureError.Unreachable(
          upstreamName,
          UpstreamClient.safeFailureCause(other)
        )
    }

  /** A failure status, classified.
    *
    * The `400` arm is the one with a rule attached: a ksqlDB `400` is almost always **the operator's own
    * statement being wrong**, and reporting it as an upstream failure would tell them their ksqlDB is broken
    * when what happened is that they typed `SELCT`. It reaches the browser as `KUI-VALIDATION` carrying
    * ksqlDB's own sentence, which is the one thing they can act on.
    *
    * `ErrorCode.UpstreamKsql` — declared in wave 1 and unused until now — is what a ksqlDB that answered
    * something else gets. It is not widened and no new code is added (house rule 3).
    */
  private def errorFrom(status: StatusCode, body: String): KuiError = {
    val detail = parser
      .parse(body)
      .toOption
      .flatMap(json =>
        json.hcursor
          .get[String]("message")
          .toOption
          .orElse(json.hcursor.downField("error").get[String]("message").toOption)
      )
      .flatMap(sanitizeUpstreamMessage)

    if status == StatusCode.BadRequest then {
      val reason = detail.getOrElse("the ksqlDB cluster refused this statement and gave no reason")
      ApplicationError.Invalid(reason, List(FieldError.of("statement", reason)))
    } else if status == StatusCode.Unauthorized || status == StatusCode.Forbidden then
      InfrastructureError.AuthFailed(upstreamName)
    else if status == StatusCode.NotFound then
      // A 404 on `/ksql` is not an absence: that path exists on every ksqlDB server there has ever been.
      // It is an address that is not a ksqlDB — most often a proxy or an ingress pointed at the wrong
      // service — and saying so is what an operator can act on.
      InfrastructureError.Remote(
        ErrorCode.UpstreamUnavailable,
        "the address configured for this cluster's ksqlDB answered 404 for POST /ksql, so it does not " +
          "look like a ksqlDB server",
        Nil
      )
    else
      detail match {
        case None => InfrastructureError.Upstream(upstreamName, status.code)
        case Some(message) =>
          InfrastructureError.Remote(
            ErrorCode.UpstreamKsql,
            s"the ksqlDB cluster answered ${status.code}: $message",
            Nil
          )
      }
  }
}

object KsqlHttp {

  /** The name this upstream is known by in errors and metrics. A name, never a URL. */
  val UpstreamName: String = "ksqldb"

  val KsqlPath: String = "ksql"
  val QueryPath: String = "query"

  /** The most bytes a single `/ksql` statement or listing answer may occupy before this call gives up on it.
    */
  val MaxStatementResponseBytes: Long = 16L * 1024 * 1024

  /** The most bytes a single pull-query answer may occupy before this call gives up on it.
    *
    * A pull query completes and is read whole (see [[KsqlHttp.pullQuery]]), unlike a push query, which
    * streams. Without a ceiling, an operator-written `SELECT` with no `LIMIT` over a large topic would let
    * one request hold an unbounded slice of ksqlDB's JSON in this process's heap — the same process that
    * answers every other cluster's schema, connect and cluster calls.
    */
  val MaxPullQueryResponseBytes: Long = 16L * 1024 * 1024

  /** The most bytes read from a non-2xx push-query error response body before parsing its message. */
  val MaxErrorResponseBytes: Long = 64L * 1024

  /** The most bytes buffered for a single newline-delimited push-query frame before terminating the stream.
    */
  val MaxStreamFrameBytes: Int = 1024 * 1024

  /** Bounded hand-off capacity between the HTTP response pump and downstream SSE subscribers. */
  private val StreamChannelCapacity: Int = 16

  /** Splits an upstream byte stream into UTF-8 lines while enforcing a strict per-line byte ceiling so a
    * hostile or newline-free upstream cannot exhaust JVM heap.
    */
  private[infrastructure] def boundedLines[F[_]](
      maxLineBytes: Int
  ): Pipe[F, Byte, Either[KuiError, String]] =
    KsqlStreamFraming.boundedLines[F](maxLineBytes)

  /** ksqlDB's own media type, sent and accepted.
    *
    * The versioned one rather than `application/json`, because it is what pins the *response* shape: a server
    * that later changes its default representation answers this one unchanged, and a client that asked for
    * plain JSON would silently start receiving something else.
    */
  val MediaType: String = "application/vnd.ksql.v1+json"

  /** The four listings, in one request.
    *
    * One round trip rather than four, because §3.16's pane is one pane and `ConnectEndpoints`' argument
    * applies: four requests for one screen is how four panels come to disagree. ksqlDB runs them in order and
    * answers one entity per statement, so the order here is the order they are read back in.
    */
  val ListingStatements: String = "SHOW STREAMS; SHOW TABLES; SHOW QUERIES; SHOW TOPICS;"

  /** What a name looks like when the server returned a row and did not name it. */
  def unnamed(kind: String): String = KsqlJsonCodec.unnamed(kind)

  /** Every entity of a listing response, turned into objects. */
  def objectsFrom(entities: List[Json]): KsqlObjects = KsqlJsonCodec.objectsFrom(entities)

  /** What a statement that was not a query produced. */
  def statusFrom(entities: List[Json]): StatementOutcome = KsqlJsonCodec.statusFrom(entities)

  /** HTTP acceptance is not command completion. Unknown command states fail closed. */
  def commandOutcome(entities: List[Json]): Either[KuiError, StatementOutcome] =
    KsqlJsonCodec.commandOutcome(entities)

  /** One line of a chunked `/query` response, as a frame. */
  def frameOf(line: String): Option[Either[KuiError, QueryFrame]] = KsqlJsonCodec.frameOf(line)

  /** Bounds and sanitizes an upstream JSON error message before it enters error envelopes, SSE frames,
    * `/capabilities` reasons, or audit details. Delegates to [[UpstreamClient.sanitizeUpstreamMessage]].
    */
  private[infrastructure] def sanitizeUpstreamMessage(raw: String): Option[String] =
    UpstreamClient.sanitizeUpstreamMessage(raw)

  /** `{"header":{…}}`, `{"row":{"columns":[…]}}` or `{"finalMessage":…}`; anything else is skipped. */
  def frameOfJson(json: Json): Option[QueryFrame] = KsqlJsonCodec.frameOfJson(json)

  /** One cell, rendered. */
  def cellOf(value: Json): Option[String] = KsqlJsonCodec.cellOf(value)

  /** The column names out of a ksqlDB schema string. */
  def columnsOf(schema: String): List[String] = KsqlJsonCodec.columnsOf(schema)
}
