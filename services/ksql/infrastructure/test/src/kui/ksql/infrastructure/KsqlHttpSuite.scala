package kui.ksql.infrastructure

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.{Deferred, IO, Ref, Resource}
import com.sun.net.httpserver.HttpServer
import fs2.{Chunk, Stream}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StreamBackendStub, StubBody}
import sttp.client4.{Backend, StreamBackend}
import sttp.model.StatusCode

import kui.config.{HttpTlsConfig, SafeUrl, UrlPolicy}
import kui.http.upstream.{
  BoundedResponse,
  CircuitState,
  HttpTls,
  UpstreamClient,
  UpstreamConfig,
  UpstreamFailure
}
import kui.kernel.ServiceId
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.ksql.domain.*
import kui.observability.Telemetry
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** What the client does with each answer a ksqlDB server can give.
  *
  * A stub rather than a running ksqlDB: every promise here is a promise about a *response*, and a real ksqlDB
  * is the slowest possible way to produce one — and cannot be made to produce most of them at all. The server
  * KUI has to survive is the one that names a stream it will not describe, the one that answers a 400 because
  * the operator typed `SELCT`, and the one behind an ingress that answers 404 for everything.
  */
final class KsqlHttpSuite extends KuiIOSuite {

  private val base: SafeUrl = SafeUrl.unsafe("http://ksqldb:8088")

  test("HTTP 200 command ERROR is a failed execution") {
    val body = """[{"@type":"currentStatus","commandStatus":{"status":"ERROR","message":"cannot create"}}]"""
    server { case "/ksql" => (StatusCode.Ok, body) }
      .execute(KsqlStatement.parse("CREATE STREAM X (ID STRING);").toOption.get)
      .map(result => assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamKsql), clue = result))
  }

  test("HTTP 200 queued and executing commands are pending, not complete") {
    import cats.syntax.all.*
    List("QUEUED", "PARSING", "EXECUTING", "RUNNING").traverse_ { status =>
      val body =
        s"""[{"@type":"currentStatus","commandId":"stream/X/create","commandStatus":{"status":"$status","message":"working"}}]"""
      server { case "/ksql" => (StatusCode.Ok, body) }
        .execute(KsqlStatement.parse("CREATE STREAM X (ID STRING);").toOption.get)
        .map(result => assertEquals(result.map(_.wire), Right("pending")))
    }
  }

  List("SUCCESS", "RUNNING", "TERMINATED").foreach { status =>
    test(s"$status without @type preserves the server message and command ID") {
      val body =
        s"""[{"commandId":"stream/X/create","commandStatus":{"status":"$status","message":"server message"}}]"""
      val expected = if status == "RUNNING" then
        StatementOutcome.Pending("server message", Some("stream/X/create"))
      else StatementOutcome.Status("server message", Some("stream/X/create"))
      server { case "/ksql" => (StatusCode.Ok, body) }
        .execute(KsqlStatement.parse("CREATE STREAM X AS SELECT * FROM Y;").toOption.get)
        .map(result => assertEquals(result, Right(expected)))
    }
  }

  test("a terminal entity does not hide another command still queued") {
    val body = """[
      {"commandId":"stream/X/create","commandStatus":{"status":"QUEUED","message":"queued"}},
      {"commandId":"stream/Y/create","commandStatus":{"status":"TERMINATED","message":"terminated"}}
    ]"""
    server { case "/ksql" => (StatusCode.Ok, body) }
      .execute(KsqlStatement.parse("CREATE STREAM X (ID STRING);").toOption.get)
      .map(result => assertEquals(result, Right(StatementOutcome.Pending("queued", Some("stream/X/create")))))
  }

  test("a command status document with no state cannot claim completion") {
    val body = """[{"@type":"currentStatus","commandId":"stream/X/create"}]"""
    server { case "/ksql" => (StatusCode.Ok, body) }
      .execute(KsqlStatement.parse("CREATE STREAM X (ID STRING);").toOption.get)
      .map(result => assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamKsql), clue = result))
  }

  test("pull-query in-body errors fail even after rows were received") {
    val body =
      """[{"header":{"schema":"`ID` STRING"}},{"row":{"columns":["1"]}},{"errorMessage":{"message":"query failed"}}]"""
    server { case "/query" => (StatusCode.Ok, body) }
      .execute(KsqlStatement.parse("SELECT * FROM X;").toOption.get)
      .map(result => assertEquals(result.left.toOption.map(_.message), Some("query failed")))
  }

  test("pull-query short-circuits on the first in-body error and preserves the first header") {
    val body =
      """[{"header":{"schema":"`A` STRING"}},{"errorMessage":{"message":"first error"}},{"errorMessage":{"message":"second error"}}]"""
    server { case "/query" => (StatusCode.Ok, body) }
      .execute(KsqlStatement.parse("SELECT * FROM X;").toOption.get)
      .map(result => assertEquals(result.left.toOption.map(_.message), Some("first error")))
  }

  test("boundedLines handles multi-line chunks, split CRLF/UTF-8, exact bounds, and mid-chunk overflow") {
    val euro = "\u20ac".getBytes(StandardCharsets.UTF_8) // 3 bytes: E2 82 AC
    val chunks: Stream[IO, Byte] = Stream
      .emits(
        List(
          Chunk.array("first\r\nsecond\npart1".getBytes(StandardCharsets.UTF_8)),
          Chunk.array("-part2\r".getBytes(StandardCharsets.UTF_8)),
          Chunk.array(Array('\n'.toByte, euro(0))),
          Chunk.array(Array(euro(1), euro(2), '\r'.toByte, '\n'.toByte)),
          Chunk.array("tail\r".getBytes(StandardCharsets.UTF_8))
        )
      )
      .flatMap(Stream.chunk)

    val exactAndOverflow: Stream[IO, Byte] = Stream.chunk(
      Chunk.array("1234\n12345\nafter\n".getBytes(StandardCharsets.UTF_8))
    )

    for {
      parsed <- chunks.through(KsqlHttp.boundedLines[IO](16)).compile.toList
      bounded <- exactAndOverflow.through(KsqlHttp.boundedLines[IO](4)).compile.toList
      crOnly <- Stream
        .chunk(Chunk.array(Array('\r'.toByte, '\n'.toByte, '\r'.toByte)))
        .covary[IO]
        .through(KsqlHttp.boundedLines[IO](4))
        .compile
        .toList
    } yield {
      assertEquals(
        parsed,
        List(Right("first"), Right("second"), Right("part1-part2"), Right("\u20ac"), Right("tail"))
      )
      assertEquals(bounded.size, 2)
      assertEquals(bounded.head, Right("1234"))
      assertEquals(bounded.last.left.toOption.map(_.code), Some(ErrorCode.UpstreamKsql))
      assertEquals(crOnly, List(Right(""), Right("")))
    }
  }

  private def server(
      respond: PartialFunction[String, (StatusCode, String)],
      streamBody: String = "",
      streamStatus: StatusCode = StatusCode.Ok,
      address: SafeUrl = base
  ): KsqlHttp[IO] = {
    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        val path = "/" + request.uri.path.mkString("/")
        val (status, body) = respond.applyOrElse(path, (_: String) => (StatusCode.NotFound, ""))
        IO.pure(ResponseStub.adjust(body, status): sttp.client4.Response[StubBody])
      }

    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.pure(
            ResponseStub.adjust(
              Stream.emits(streamBody.getBytes("UTF-8").toList).covary[IO],
              streamStatus
            ): sttp.client4.Response[StubBody]
          )
        )

    new KsqlHttp[IO](
      calls,
      streaming,
      address,
      scala.concurrent.duration.Duration(30, "seconds"),
      KsqlCredentials.anonymous[IO]
    )
  }

  /** The four listings ksqlDB answers for `SHOW STREAMS; SHOW TABLES; SHOW QUERIES; SHOW TOPICS;`.
    *
    * ==Every order in it is deliberately wrong==
    *
    * ksqlDB answers in its metastore's iteration order, which is a hash order, so the ordering this client
    * imposes has to be visible in what it answers. The streams arrive `PAYMENTS, ORDERS` and the whole
    * document arrives tables-before-streams, so neither the server's order nor its reverse is the order the
    * assertion expects.
    *
    * `BROKEN` is a stream with **no `topic`**, which is what a `SHOW STREAMS` row from a server this build
    * has never seen looks like: it is `unreadable` rather than a row with an empty topic in it.
    */
  private val listings: String =
    """[
      |  { "@type": "tables",
      |    "tables": [
      |      { "name": "USERS", "topic": "users", "valueFormat": "AVRO", "isWindowed": false }
      |    ] },
      |  { "@type": "streams",
      |    "streams": [
      |      { "name": "PAYMENTS", "topic": "payments", "valueFormat": "JSON" },
      |      { "name": "ORDERS", "topic": "orders", "valueFormat": "JSON" },
      |      { "name": "BROKEN" }
      |    ] },
      |  { "@type": "queries",
      |    "queries": [
      |      { "id": "CSAS_ORDERS_5", "queryString": "CREATE STREAM X AS SELECT * FROM ORDERS;",
      |        "sinks": ["X"] }
      |    ] },
      |  { "@type": "kafka_topics",
      |    "topics": [ { "name": "orders", "replicaInfo": [3, 3] } ] }
      |]""".stripMargin

  test("a server that names two streams and a table reaches the domain with each object's kind") {
    // The required case, at the adapter's own boundary. Two streams, one table, one query and one topic
    // out of one round trip, each with the kind the screen draws its glyph from.
    server { case "/ksql" => (StatusCode.Ok, listings) }.objects.map {
      case Right(objects) =>
        assertEquals(
          objects.items.map(item => s"${item.kind.wire}:${item.name}"),
          List("stream:ORDERS", "stream:PAYMENTS", "table:USERS", "query:CSAS_ORDERS_5", "topic:orders")
        )
        assertEquals(objects.of(KsqlObjectKind.Stream).size, 2)
        assertEquals(objects.of(KsqlObjectKind.Table).size, 1)
      case Left(error) => fail(s"the listing failed: ${error.message}")
    }
  }

  test("each kind keeps the facts that kind has") {
    server { case "/ksql" => (StatusCode.Ok, listings) }.objects.map {
      case Right(objects) =>
        assertEquals(
          objects.items.collectFirst { case stream: KsqlObject.Stream => stream: KsqlObject },
          Some(KsqlObject.Stream("ORDERS", "orders", Some("JSON")): KsqlObject)
        )
        assertEquals(
          objects.items.collectFirst { case table: KsqlObject.Table => table: KsqlObject },
          Some(KsqlObject.Table("USERS", "users", Some("AVRO"), windowed = false): KsqlObject)
        )
        assertEquals(
          objects.items.collectFirst { case query: KsqlObject.Query => query.sinks },
          Some(List("X"))
        )
        // `replicaInfo` is one entry per partition, each the replica count — so two partitions with three
        // replicas each, and not three partitions.
        assertEquals(
          objects.items.collectFirst { case topic: KsqlObject.Topic =>
            (topic.partitions, topic.replication)
          },
          Some((2, 3))
        )
      case Left(error) => fail(s"the listing failed: ${error.message}")
    }
  }

  test("a row the server named and would not describe is unreadable rather than dropped") {
    server { case "/ksql" => (StatusCode.Ok, listings) }.objects.map {
      case Right(objects) =>
        assertEquals(objects.unreadable, List("BROKEN"))
        assert(!objects.items.exists(_.name == "BROKEN"))
        assert(objects.partial)
      case Left(error) => fail(s"the listing failed: ${error.message}")
    }
  }

  test("an entity kind this build has never seen is ignored rather than counted as unreadable") {
    // A future ksqlDB adding a listing to its answer must not put a permanent false row on the screen of
    // every deployment that upgraded.
    val extra = """[{ "@type": "connectors", "connectors": [ { "name": "x" } ] }]"""

    server { case "/ksql" => (StatusCode.Ok, extra) }.objects.map {
      case Right(objects) => assertEquals((objects.items, objects.unreadable), (Nil, Nil))
      case Left(error) => fail(s"the listing failed: ${error.message}")
    }
  }

  test("a 400 is the operator's own statement being wrong, and it carries ksqlDB's sentence") {
    // Reporting it as an upstream failure would tell them their ksqlDB is broken when what happened is
    // that they typed `SELCT`. It reaches the browser as KUI-VALIDATION with the server's own words.
    val refusal = """{"@type":"statement_error","error_code":40001,"message":"line 1:1: mismatched input"}"""

    server { case "/ksql" => (StatusCode.BadRequest, refusal) }.objects.map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assert(clue(error.message).contains("mismatched input"))
      case Right(other) => fail(s"expected a refusal, got $other")
    }
  }

  test("a 404 is an address that is not a ksqlDB, and says so") {
    // `/ksql` exists on every ksqlDB server there has ever been, so a 404 is a proxy or an ingress pointed
    // at the wrong service — which is what an operator can act on.
    server(PartialFunction.empty).objects.map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
        assert(clue(error.message).contains("does not look like a ksqlDB server"))
      case Right(other) => fail(s"expected a failure, got $other")
    }
  }

  test("a 401 is KUI's credentials being rejected and not the server being down") {
    server { case "/ksql" => (StatusCode.Unauthorized, "") }.objects.map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamAuth)
      case Right(other) => fail(s"expected a failure, got $other")
    }
  }

  test("a 5xx with a message is KUI-UPSTREAM-KSQL, the code declared in wave 1 for exactly this") {
    val failure = """{"message":"Server is not ready"}"""

    server { case "/ksql" => (StatusCode.ServiceUnavailable, failure) }.objects.map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamKsql)
        assert(clue(error.message).contains("Server is not ready"))
      case Right(other) => fail(s"expected a failure, got $other")
    }
  }

  test("an answer that is not the array of entities is a failure and not an empty listing") {
    // An empty listing would say "this ksqlDB has no streams", which is a claim about a server that in
    // fact said something KUI could not read.
    server { case "/ksql" => (StatusCode.Ok, """{"not":"an array"}""") }.objects.map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamKsql)
      case Right(other) => fail(s"expected a failure, got $other")
    }
  }

  test("a statement answers the server's own sentence and its command id") {
    val status =
      """[{"@type":"currentStatus","commandId":"stream/ORDERS/create",
        |  "commandStatus":{"status":"SUCCESS","message":"Stream created and running"}}]""".stripMargin

    val statement = KsqlStatement.parse("CREATE STREAM ORDERS (ID STRING);").toOption.get

    server { case "/ksql" => (StatusCode.Ok, status) }.execute(statement).map {
      case Right(StatementOutcome.Status(message, entity)) =>
        assertEquals(message, "Stream created and running")
        assertEquals(entity, Some("stream/ORDERS/create"))
      case other => fail(s"expected a status, got $other")
    }
  }

  test("a pull query answers columns and rows, and a SQL NULL stays a NULL") {
    val answer =
      """[{"header":{"queryId":"q","schema":"`ID` STRING, `TOTAL` DOUBLE, `NOTE` STRING"}},
        |{"row":{"columns":["17",42.5,null]}},
        |{"finalMessage":"Limit Reached"}]""".stripMargin

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS WHERE ID = '17';").toOption.get

    server { case "/query" => (StatusCode.Ok, answer) }.execute(statement).map {
      case Right(StatementOutcome.Rows(columns, rows)) =>
        assertEquals(columns, List("ID", "TOTAL", "NOTE"))
        // A number renders as its compact JSON and a NULL stays `None`: a table that drew `null` as the
        // word "null" would say something about a value nobody has.
        assertEquals(rows, List(List(Some("17"), Some("42.5"), None)))
      case other => fail(s"expected rows, got $other")
    }
  }

  test("a pull query answer past the byte ceiling fails instead of being buffered whole") {
    // One byte past `MaxPullQueryResponseBytes`, so this asserts the ceiling is actually enforced rather
    // than merely declared: a regression that widens it to "unbounded" again should fail this test without
    // needing gigabytes of heap to prove it.
    val oversized = "x" * (KsqlHttp.MaxPullQueryResponseBytes.toInt + 1)
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS;").toOption.get

    server { case "/query" => (StatusCode.Ok, oversized) }.execute(statement).map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamKsql)
        assert(
          error.message.toLowerCase.contains("larger") || error.message.toLowerCase.contains("limit"),
          s"expected the size ceiling named in the error, got: ${error.message}"
        )
      case Right(other) => fail(s"expected the oversized answer to be refused, got $other")
    }
  }

  test("a pull query answer exactly at the byte ceiling is accepted") {
    // JSON permits trailing whitespace, which makes this a valid empty query answer at the exact byte
    // boundary rather than merely a direct unit test of the shared reader.
    val atLimit = "[]" + (" " * (KsqlHttp.MaxPullQueryResponseBytes.toInt - 2))
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS;").toOption.get

    server { case "/query" => (StatusCode.Ok, atLimit) }.execute(statement).map {
      case Right(StatementOutcome.Rows(columns, rows)) =>
        assertEquals(columns, Nil)
        assertEquals(rows, Nil)
      case other => fail(s"expected the exact-limit answer to be accepted, got $other")
    }
  }

  test("a push query that reached this adapter is a caller defect and says so rather than buffering") {
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    server(PartialFunction.empty).execute(statement).map {
      case Left(error) => assertEquals(error.code, ErrorCode.InvalidState)
      case Right(other) => fail(s"expected a refusal, got $other")
    }
  }

  test("a push query's frames arrive one line at a time, header first") {
    // The shape of a chunked `/query` response: a JSON array written incrementally, one element per line
    // with the array's punctuation around it. Reading it as a document would need it to be complete, and
    // a push query's never is.
    val chunks =
      "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING, `TOTAL` DOUBLE\"}},\n" +
        "{\"row\":{\"columns\":[\"17\",42.5]}},\n" +
        "{\"row\":{\"columns\":[\"18\",null]}},\n"

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    server(PartialFunction.empty, streamBody = chunks)
      .rows(statement)
      .compile
      .toList
      .map(frames =>
        assertEquals(
          frames,
          List(
            Right(QueryFrame.Header(List("ID", "TOTAL"))),
            Right(QueryFrame.Row(QueryRow(List(Some("17"), Some("42.5"))))),
            Right(QueryFrame.Row(QueryRow(List(Some("18"), None))))
          )
        )
      )
  }

  test("a push query that the server finished ends `exhausted` rather than simply stopping") {
    val chunks =
      "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n" +
        "{\"finalMessage\":\"Limit Reached\"}]"

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES LIMIT 1;").toOption.get

    server(PartialFunction.empty, streamBody = chunks)
      .rows(statement)
      .compile
      .toList
      .map(frames => assertEquals(frames.last, Right(QueryFrame.Ended(exhausted = true))))
  }

  test("a push query refused before it started arrives as one terminal failure, not an empty stream") {
    // An empty stream would reach the browser as "this query matched nothing", which is the most
    // misleading thing the screen could say about a query that was refused.
    val refusal = """{"@type":"statement_error","message":"Cannot execute push query"}"""
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    server(PartialFunction.empty, streamBody = refusal, streamStatus = StatusCode.BadRequest)
      .rows(statement)
      .compile
      .toList
      .map { frames =>
        assertEquals(frames.size, 1)
        assertEquals(frames.head.left.toOption.map(_.code), Some(ErrorCode.Validation))
      }
  }

  test("an error frame mid-stream is a failure rather than a row nobody can read") {
    val chunks =
      "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n" +
        "{\"errorMessage\":{\"message\":\"the query was terminated\"}},\n"

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    server(PartialFunction.empty, streamBody = chunks)
      .rows(statement)
      .compile
      .toList
      .map(frames => assertEquals(frames.last.left.toOption.map(_.code), Some(ErrorCode.UpstreamKsql)))
  }

  test("the schema's column names survive a nested type, which a naive comma split does not") {
    // `` `V` ARRAY<STRUCT<`A` INT, `B` INT>> `` is one column, and splitting on every comma would make
    // four columns out of two — and then every row would be drawn under the wrong headings.
    assertEquals(
      KsqlHttp.columnsOf("`K` STRING KEY, `V` ARRAY<STRUCT<`A` INT, `B` INT>>, `W` DECIMAL(4, 2)"),
      List("K", "V", "W")
    )
    assertEquals(KsqlHttp.columnsOf("`ID` STRING"), List("ID"))
    assertEquals(KsqlHttp.columnsOf(""), Nil)
  }

  test("a cell renders as text, and only a JSON null becomes a NULL") {
    assertEquals(KsqlHttp.cellOf(io.circe.Json.Null), None)
    assertEquals(KsqlHttp.cellOf(io.circe.Json.fromString("x")), Some("x"))
    assertEquals(KsqlHttp.cellOf(io.circe.Json.fromInt(3)), Some("3"))
    assertEquals(KsqlHttp.cellOf(io.circe.Json.True), Some("true"))
    // The literal string "null" is a value somebody stored, and it is not a NULL.
    assertEquals(KsqlHttp.cellOf(io.circe.Json.fromString("null")), Some("null"))
  }

  test("a push query is ended by its own stream budget rather than running until the process does") {
    // W9-A1: `interruptAfter(streamTimeout)` was held by nothing. Every fixture in this file passes a
    // thirty-second budget over a body of two or three lines, so the interruption was never reached — and
    // multiplying the budget by ten thousand left all nineteen cases here and all 4,299 in the repository
    // green. The key `kui.clusters.<n>.ksql.streamTimeout` exists for exactly this branch: a push query does
    // not finish, so a tab somebody left open holds a query running on the operator's ksqlDB until the KUI
    // process dies.
    //
    // A header and then silence is what an idle push query over a quiet topic *is*, so the stream under
    // test never ends on its own: the assertion is that it ends anyway.
    val header = "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n"

    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))

    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.pure(
            ResponseStub.adjust(
              Stream.emits(header.getBytes("UTF-8").toList).covary[IO] ++ Stream.never[IO],
              StatusCode.Ok
            ): sttp.client4.Response[StubBody]
          )
        )

    val client = new KsqlHttp[IO](
      calls,
      streaming,
      base,
      scala.concurrent.duration.Duration(250, "milliseconds"),
      KsqlCredentials.anonymous[IO]
    )

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    client
      .rows(statement)
      .compile
      .toList
      // Five seconds is twenty budgets: a stream still open then is one the budget is not ending, and a
      // timeout here fails the case rather than hanging the module.
      .timeout(scala.concurrent.duration.Duration(5, "seconds"))
      .map(frames => assertEquals(frames, List(Right(QueryFrame.Header(List("ID"))))))
  }

  test("a topic row whose replicaInfo is empty is unreadable rather than an exception") {
    // W9-A1: `.filter(_.nonEmpty)` is the only thing standing between `counts.head` and a
    // NoSuchElementException, and every fixture in this file gave `replicaInfo` two entries. Deleting the
    // filter left the whole repository green. ksqlDB publishes `replicaInfo` per partition, so a topic with
    // no partitions visible to it — mid-deletion, or a server that answered the field as `[]` — is a row
    // this client must name rather than one that throws inside a listing the screen is waiting for.
    val answer =
      """[{ "@type": "kafka_topics", "topics": [ { "name": "vanishing", "replicaInfo": [] } ] }]"""

    server { case "/ksql" => (StatusCode.Ok, answer) }.objects.map {
      case Right(objects) =>
        assertEquals(objects.items, Nil)
        assertEquals(objects.unreadable, List("vanishing"))
      case Left(error) => fail(s"the listing failed instead of naming the row: ${error.message}")
    }
  }

  test("a 403 is KUI's credentials being rejected, exactly as a 401 is") {
    // W9-A1: the `|| status == StatusCode.Forbidden` arm had no case. A ksqlDB behind an authenticating
    // proxy answers 403 for a principal it knows and will not serve, and reporting that as a generic
    // upstream failure tells an operator their server is broken when what is wrong is KUI's credentials.
    server { case "/ksql" => (StatusCode.Forbidden, "") }.objects.map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamAuth)
      case Right(other) => fail(s"expected an auth failure, got $other")
    }
  }

  test("a configured path is applied once, not twice") {
    // `RegistryHttp`'s defect, which cost that service a milestone: the resilient backend prefixes the
    // base URL's own path, so a request built against the full configured URL has it applied twice — and
    // a ksqlDB behind an ingress at `/ksql` answers 404 for `/ksql/ksql/ksql`.
    val seen = scala.collection.mutable.ListBuffer.empty[String]

    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        seen += "/" + request.uri.path.mkString("/")
        IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody])
      }

    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.pure(
            ResponseStub.adjust(Stream.empty.covaryAll[IO, Byte], StatusCode.Ok): sttp.client4.Response[
              StubBody
            ]
          )
        )

    val client = new KsqlHttp[IO](
      calls,
      streaming,
      SafeUrl.unsafe("http://ingress/ksql"),
      scala.concurrent.duration.Duration(30, "seconds"),
      KsqlCredentials.anonymous[IO]
    )

    client.objects.map(_ => assertEquals(seen.toList, List("/ksql")))
  }

  test("a failure that is not a response names the exception's kind and its own words, and nothing else") {
    // W10-A1: `thrown` builds its sentence from `getClass.getSimpleName` and `getMessage`, and a plain
    // `toString` was green across the whole module. The two differ in exactly the place that matters: a
    // `toString` publishes whatever the exception class chose to print — a package path at best, and at
    // worst a connection failure's own text, which routinely carries the URL it was dialling with the
    // password still in it. The rule is that this sentence is *composed here* from two known fields.
    val silent = new RuntimeException()

    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](silent))

    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.pure(
            ResponseStub.adjust(Stream.empty.covaryAll[IO, Byte], StatusCode.Ok): sttp.client4.Response[
              StubBody
            ]
          )
        )

    new KsqlHttp[IO](
      calls,
      streaming,
      base,
      scala.concurrent.duration.Duration(30, "seconds"),
      KsqlCredentials.anonymous[IO]
    ).objects.map {
      case Left(kui.kernel.error.InfrastructureError.Unreachable(upstream, cause)) =>
        assertEquals(upstream, KsqlHttp.UpstreamName)
        // `cause` reaches the log, so it carries only a static class name and never exception-controlled text.
        assertEquals(cause, "RuntimeException")
      case other => fail(s"expected an unreachable upstream, got $other")
    }
  }

  test("a statement answered as a document with a top-level message shows that message") {
    // W10-A1: `statusFrom`'s middle arm — `commandStatus` absent, a top-level `message` present — had no
    // case, and deleting it left the module green. ksqlDB writes that shape for a `TERMINATE` and for
    // several warnings, and without the arm the screen reads "the ksqlDB cluster answered a
    // currentStatus rather than a status" over a server that said exactly what happened.
    val entity =
      io.circe.parser
        .parse("""{"@type":"warning_entity","message":"Query terminated","statementText":"TERMINATE q;"}""")
        .fold(error => fail(error.getMessage), identity)

    KsqlHttp.statusFrom(List(entity)) match {
      case StatementOutcome.Status(message, entityId) =>
        assertEquals(message, "Query terminated")
        assertEquals(entityId, Some("warning_entity"))
      case other => fail(s"expected the server's own sentence, got $other")
    }
  }

  test("both of the error shapes a query stream can carry are failures rather than skipped frames") {
    // W10-A1: `frameOf` reads three shapes and only one of them had a case. A frame this function does
    // not recognise as an error falls through to `frameOfJson`, which answers `None` — so the frame is
    // *dropped* and the query ends looking like a query that simply stopped. Silence is the worst
    // possible rendering of "the server refused your statement".
    def messageOf(line: String): Option[String] =
      KsqlHttp.frameOf(line).flatMap(_.left.toOption).map(_.message)

    // The older shape: `errorMessage` as a string rather than as an object.
    assertEquals(
      messageOf("""{"errorMessage":"the query was terminated"}"""),
      Some("the query was terminated")
    )
    // The typed shape: an `@type` that ends in `error`, with the sentence beside it.
    assertEquals(
      messageOf("""{"@type":"generic_error","error_code":40001,"message":"Cannot query a stream"}"""),
      Some("Cannot query a stream")
    )
    // And the nested one, which already had a case, so that the three stay asserted together.
    assertEquals(
      messageOf("""{"errorMessage":{"message":"the query was terminated"}}"""),
      Some("the query was terminated")
    )
  }

  test("a comma inside a quoted column name does not become a column boundary") {
    // W10-A1: `columnsOf` tracks backticks as well as `<>` and `()`, and the quoted half had no case —
    // the existing fixture's commas are all inside a nested type. ksqlDB quotes any identifier that is not
    // a bare word, and a column somebody called `A,B` would otherwise split the schema into two headings
    // and draw every row under the wrong one.
    assertEquals(KsqlHttp.columnsOf("`A,B` STRING, `C` INT"), List("A,B", "C"))
  }

  test("unquoted STRUCT columns, doubled-backtick escapes, and unmatched closers parse cleanly") {
    assertEquals(
      KsqlHttp.columnsOf("V STRUCT<`A` INT, `B` INT>"),
      List("V")
    )
    assertEquals(
      KsqlHttp.columnsOf("`K` STRING KEY, V STRUCT<`A` INT, `B` INT>, W ARRAY<STRUCT<`X` STRING>>"),
      List("K", "V", "W")
    )
    assertEquals(
      KsqlHttp.columnsOf("V<`A` INT>, W(10)"),
      List("V", "W")
    )
    assertEquals(
      KsqlHttp.columnsOf("`A``B` STRING, `C````D` INT, `E``F,G` DOUBLE"),
      List("A`B", "C``D", "E`F,G")
    )
    assertEquals(
      KsqlHttp.columnsOf("A INT>, B STRING, C DOUBLE), D BIGINT"),
      List("A", "B", "C", "D")
    )
  }

  test("a refusal whose message is blank is reported as a refusal with no reason, not as a blank one") {
    // W10-A1: the `.filter(_.nonEmpty)` on the parsed detail had no case, and removing it left the module
    // green. A ksqlDB — or a proxy in front of one — that answers 400 with a `message` of whitespace would
    // then put an empty sentence on the screen, which is the shape the definition of done forbids: a
    // figure or a sentence that is drawn as nothing at all.
    server { case "/ksql" => (StatusCode.BadRequest, """{"message":"   "}""") }.objects.map {
      case Left(error) =>
        assertEquals(error.message, "the ksqlDB cluster refused this statement and gave no reason")
      case Right(other) => fail(s"expected a refusal, got $other")
    }
  }

  test("a /ksql statement response past the byte ceiling fails and configures maxResponseBodyLength") {
    val oversized = "x" * (KsqlHttp.MaxStatementResponseBytes.toInt + 1)

    for {
      seenMax <- Ref.of[IO, Option[Long]](None)
      calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          seenMax
            .set(request.options.maxResponseBodyLength)
            .as(ResponseStub.adjust(oversized, StatusCode.Ok): sttp.client4.Response[StubBody])
        }
      streaming: StreamBackend[IO, Fs2Streams[IO]] =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ => IO.pure(ResponseStub.adjust(Stream.empty.covaryAll[IO, Byte], StatusCode.Ok)))
      client = new KsqlHttp[IO](
        calls,
        streaming,
        base,
        scala.concurrent.duration.Duration(30, "seconds"),
        KsqlCredentials.anonymous[IO]
      )
      result <- client.objects
      configuredMax <- seenMax.get
    } yield {
      assertEquals(configuredMax, Some(KsqlHttp.MaxStatementResponseBytes))
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.UpstreamKsql))
    }
  }

  test("a non-2xx push-query error body is capped at MaxErrorResponseBytes without exhausting memory") {
    val infiniteErrorBody: Stream[IO, Byte] =
      Stream.chunk(Chunk.array(Array.fill[Byte](8192)('e'.toByte))).repeat
    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))
    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(infiniteErrorBody, StatusCode.InternalServerError)))
    val client = new KsqlHttp[IO](
      calls,
      streaming,
      base,
      scala.concurrent.duration.Duration(30, "seconds"),
      KsqlCredentials.anonymous[IO]
    )
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    client
      .rows(statement)
      .compile
      .toList
      .timeout(scala.concurrent.duration.Duration(5, "seconds"))
      .map { frames =>
        assertEquals(frames.size, 1)
        assertEquals(frames.head.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
      }
  }

  test("a newline-free push-query stream exceeding MaxStreamFrameBytes fails cleanly with UpstreamKsql") {
    val header = "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n"
    val infiniteLine: Stream[IO, Byte] =
      Stream.chunk(Chunk.array(header.getBytes("UTF-8"))) ++
        Stream.chunk(Chunk.array(Array.fill[Byte](8192)('a'.toByte))).repeat
    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))
    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(infiniteLine, StatusCode.Ok)))
    val client = new KsqlHttp[IO](
      calls,
      streaming,
      base,
      scala.concurrent.duration.Duration(30, "seconds"),
      KsqlCredentials.anonymous[IO]
    )
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    client
      .rows(statement)
      .compile
      .toList
      .timeout(scala.concurrent.duration.Duration(5, "seconds"))
      .map { frames =>
        assertEquals(frames.headOption, Some(Right(QueryFrame.Header(List("ID")))))
        assertEquals(frames.lastOption.flatMap(_.left.toOption.map(_.code)), Some(ErrorCode.UpstreamKsql))
        assertEquals(frames.size, 2)
      }
  }

  test(
    "HttpTls loopback serves /ksql and /query normally and maps oversized chunked bodies to UpstreamKsql"
  ) {
    val ksqlCalls = new AtomicInteger(0)
    val queryCalls = new AtomicInteger(0)
    val smallListing =
      """[{"@type":"streams","streams":[{"name":"ORDERS","topic":"orders","valueFormat":"JSON"}]}]"""
    val smallQuery = """[{"header":{"schema":"`ID` STRING"}},{"row":{"columns":["17"]}}]"""
    val oversizedBody = "[" + ("{\"k\":\"value\"}," * 40) + "{\"end\":1}]"

    val httpServer: Resource[IO, HttpServer] = Resource.make(IO.blocking {
      val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val _ = running.createContext(
        "/ksql",
        exchange => {
          val n = ksqlCalls.incrementAndGet()
          val payload = if n == 1 then smallListing else oversizedBody
          val bytes = payload.getBytes(StandardCharsets.UTF_8)
          exchange.getResponseHeaders.add("Content-Type", KsqlHttp.MediaType)
          exchange.sendResponseHeaders(200, if n == 1 then bytes.length.toLong else 0L)
          val out = exchange.getResponseBody
          out.write(bytes)
          out.close()
          exchange.close()
        }
      )
      val _ = running.createContext(
        "/query",
        exchange => {
          val n = queryCalls.incrementAndGet()
          val payload = if n == 1 then smallQuery else oversizedBody
          val bytes = payload.getBytes(StandardCharsets.UTF_8)
          exchange.getResponseHeaders.add("Content-Type", KsqlHttp.MediaType)
          exchange.sendResponseHeaders(200, if n == 1 then bytes.length.toLong else 0L)
          val out = exchange.getResponseBody
          out.write(bytes)
          out.close()
          exchange.close()
        }
      )
      running.start()
      running
    })(running => IO.blocking(running.stop(0)))

    val pullStatement = KsqlStatement.parse("SELECT * FROM ORDERS WHERE ID = '17';").toOption.get

    httpServer.use { running =>
      val url = SafeUrl.unsafe(s"http://127.0.0.1:${running.getAddress.getPort}")
      val config = UpstreamConfig(
        name = KsqlHttp.UpstreamName,
        urls = NonEmptyList.one(url),
        maxRetries = 2,
        urlPolicy = UrlPolicy.Dev
      )
      for {
        logger <- FakeStructuredLogger[IO]
        outcome <- HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev).use { transport =>
          UpstreamClient
            .resource[IO](config, transport, Telemetry.noop[IO], ServiceId.unsafe("ksql"), logger)
            .use { upstream =>
              val client = new KsqlHttp[IO](
                upstream.backend,
                transport,
                url,
                scala.concurrent.duration.Duration(30, "seconds"),
                KsqlCredentials.anonymous[IO],
                maxStatementResponseBytes = 256L,
                maxPullQueryResponseBytes = 256L
              )
              for {
                normalObjects <- client.objects
                oversizedObjects <- client.objects
                normalPull <- client.execute(pullStatement)
                oversizedPull <- client.execute(pullStatement)
                breakerState <- upstream.currentState
              } yield (normalObjects, oversizedObjects, normalPull, oversizedPull, breakerState)
            }
        }
      } yield {
        assertEquals(outcome._1.map(_.items.map(_.name)), Right(List("ORDERS")))
        outcome._2 match {
          case Left(InfrastructureError.Remote(code, message, Nil)) =>
            assertEquals(code, ErrorCode.UpstreamKsql)
            assert(message.contains("256-byte limit"), message)
          case other =>
            fail(s"expected UpstreamKsql size-limit error on /ksql, got $other")
        }
        assertEquals(
          outcome._3,
          Right(StatementOutcome.Rows(List("ID"), List(List(Some("17")))))
        )
        outcome._4 match {
          case Left(InfrastructureError.Remote(code, message, Nil)) =>
            assertEquals(code, ErrorCode.UpstreamKsql)
            assert(message.contains("256-byte limit"), message)
          case other =>
            fail(s"expected UpstreamKsql size-limit error on /query, got $other")
        }
        assertEquals(ksqlCalls.get(), 2)
        assertEquals(queryCalls.get(), 2)
        assertEquals(outcome._5, CircuitState.Closed)
      }
    }
  }

  test("BoundedResponse.LimitExceeded and multi-byte UTF-8 overflow map to UpstreamKsql") {
    val limit = 16L
    val wrappedLimitCalls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.raiseError(new RuntimeException("wrapped", BoundedResponse.LimitExceeded(limit))))
    // 10 Euro signs = 10 UTF-16 code units (<= 16), 30 UTF-8 bytes (> 16).
    val multibyteBody = "[\"" + ("\u20ac" * 10) + "\"]"
    val multibyteCalls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust(multibyteBody, StatusCode.Ok)))
    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(Stream.empty.covaryAll[IO, Byte], StatusCode.Ok)))

    val fromCauseClient = new KsqlHttp[IO](
      wrappedLimitCalls,
      streaming,
      base,
      scala.concurrent.duration.Duration(30, "seconds"),
      KsqlCredentials.anonymous[IO],
      maxStatementResponseBytes = limit,
      maxPullQueryResponseBytes = limit
    )
    val fromUtf8Client = new KsqlHttp[IO](
      multibyteCalls,
      streaming,
      base,
      scala.concurrent.duration.Duration(30, "seconds"),
      KsqlCredentials.anonymous[IO],
      maxStatementResponseBytes = limit,
      maxPullQueryResponseBytes = limit
    )

    for {
      fromCause <- fromCauseClient.objects
      fromUtf8 <- fromUtf8Client.objects
    } yield {
      fromCause match {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamKsql)
          assert(message.contains(s"$limit-byte limit"), message)
        case other => fail(s"expected UpstreamKsql size-limit error, got $other")
      }
      fromUtf8 match {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamKsql)
          assert(message.contains(s"$limit-byte limit"), message)
        case other => fail(s"expected UpstreamKsql size-limit error for UTF-8 body, got $other")
      }
    }
  }

  test("rows turns exceptions raised during authenticateStream into typed Left frames") {
    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))
    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(Stream.empty.covaryAll[IO, Byte], StatusCode.Ok)))

    def failingCreds(error: Throwable): KsqlCredentials[IO] = new KsqlCredentials[IO] {
      def authenticate(
          request: sttp.client4.Request[String]
      ): IO[Either[KuiError, sttp.client4.Request[String]]] =
        IO.raiseError(error)
      def authenticateStream[T, S](
          request: sttp.client4.StreamRequest[T, S]
      ): IO[Either[KuiError, sttp.client4.StreamRequest[T, S]]] =
        IO.raiseError(error)
    }

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get
    val timeoutError = InfrastructureError.Timeout("ksqldb-oauth", 2000L)

    val fromRuntime = new KsqlHttp[IO](
      calls,
      streaming,
      base,
      scala.concurrent.duration.Duration(30, "seconds"),
      failingCreds(new IllegalStateException("token-secret=hunter2"))
    )
    val fromUpstream = new KsqlHttp[IO](
      calls,
      streaming,
      base,
      scala.concurrent.duration.Duration(30, "seconds"),
      failingCreds(UpstreamFailure(timeoutError))
    )

    for {
      runtimeFrames <- fromRuntime.rows(statement).compile.toList
      upstreamFrames <- fromUpstream.rows(statement).compile.toList
    } yield {
      runtimeFrames match {
        case List(Left(InfrastructureError.Unreachable(upstream, cause))) =>
          assertEquals(upstream, KsqlHttp.UpstreamName)
          assertEquals(cause, "IllegalStateException")
          assert(!cause.contains("hunter2"), cause)
        case other => fail(s"expected single Unreachable frame, got $other")
      }
      assertEquals(upstreamFrames, List(Left(timeoutError)))
    }
  }

  test("rows halts immediately after an error frame and never emits trailing rows") {
    val chunks =
      "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n" +
        "{\"errorMessage\":{\"message\":\"the query was terminated\"}},\n" +
        "{\"row\":{\"columns\":[\"should-never-appear\"]}},\n"

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    server(PartialFunction.empty, streamBody = chunks)
      .rows(statement)
      .compile
      .toList
      .map { frames =>
        assertEquals(frames.size, 2, clue = frames)
        assertEquals(frames.head, Right(QueryFrame.Header(List("ID"))))
        assertEquals(frames.last.left.toOption.map(_.code), Some(ErrorCode.UpstreamKsql))
      }
  }

  test("cancelling or timing out rows over loopback HttpTls(streaming = 1) releases the streaming slot") {
    val headerLine = "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n"
    val rowLine = "{\"row\":{\"columns\":[\"17\"]}},\n"
    val finalLine = "{\"finalMessage\":\"Limit Reached\"}]\n"
    val calls = new AtomicInteger(0)

    val loopback: Resource[IO, (HttpServer, CountDownLatch)] =
      for {
        pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(exec =>
          IO.blocking(exec.shutdownNow()).void
        )
        releaseStalled <- Resource.eval(IO.delay(new CountDownLatch(1)))
        running <- Resource.make(IO.blocking {
          val srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          srv.setExecutor(pool)
          val _ = srv.createContext(
            "/query",
            exchange => {
              val n = calls.incrementAndGet()
              val _ = exchange.getRequestBody.readAllBytes()
              exchange.getResponseHeaders.add("Content-Type", KsqlHttp.MediaType)
              exchange.sendResponseHeaders(200, 0L)
              val out = exchange.getResponseBody
              if n <= 3 then {
                // First 3 calls send headers + header frame and stall until client cancels/times out.
                out.write(headerLine.getBytes(StandardCharsets.UTF_8))
                out.flush()
                val _ = releaseStalled.await(15L, TimeUnit.SECONDS)
              } else {
                // Final verification call completes cleanly; succeeds only if the sole streaming slot was freed.
                out.write((headerLine + rowLine + finalLine).getBytes(StandardCharsets.UTF_8))
                out.flush()
              }
              out.close()
              exchange.close()
            }
          )
          srv.start()
          srv
        })(srv => IO.blocking(srv.stop(0)))
        _ <- Resource.onFinalize(IO.delay(releaseStalled.countDown()))
      } yield (running, releaseStalled)

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get
    val callsStub: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))

    loopback.use { case (running, _) =>
      val url = SafeUrl.unsafe(s"http://127.0.0.1:${running.getAddress.getPort}")
      val capacity = HttpTls.Capacity(finite = 1, streaming = 1, queuedPerPool = 0)
      HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev, capacity).use { transport =>
        val shortTimeout = new KsqlHttp[IO](
          callsStub,
          transport,
          url,
          120.millis,
          KsqlCredentials.anonymous[IO]
        )
        val longTimeout = new KsqlHttp[IO](
          callsStub,
          transport,
          url,
          5.seconds,
          KsqlCredentials.anonymous[IO]
        )

        for {
          // 1. Downstream stops after header via `.take(1)`.
          taken <- longTimeout.rows(statement).take(1).compile.toList
          // 2. Fiber cancelled while streaming an open response.
          gotHeader <- Deferred[IO, Unit]
          fiber <- longTimeout
            .rows(statement)
            .evalTap(_ => gotHeader.complete(()).void)
            .compile
            .drain
            .start
          _ <- gotHeader.get
          _ <- fiber.cancel
          // 3. Stream interrupted by `streamTimeout`.
          timedOut <- shortTimeout.rows(statement).compile.toList
          // 4. With streaming = 1 and queuedPerPool = 0, any leaked slot immediately fails with CapacityExceeded.
          fresh <- longTimeout.rows(statement).compile.toList.timeout(5.seconds)
        } yield {
          assertEquals(taken, List(Right(QueryFrame.Header(List("ID")))))
          assertEquals(timedOut, List(Right(QueryFrame.Header(List("ID")))))
          assertEquals(
            fresh,
            List(
              Right(QueryFrame.Header(List("ID"))),
              Right(QueryFrame.Row(QueryRow(List(Some("17"))))),
              Right(QueryFrame.Ended(exhausted = true))
            )
          )
        }
      }
    }
  }

  test("objects, pull queries, and streaming rows disable followRedirects and map 302/307 to typed errors") {
    val pullStmt = KsqlStatement.parse("SELECT * FROM ORDERS;").toOption.get
    val pushStmt = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    for {
      callRedirects <- Ref.of[IO, List[Boolean]](Nil)
      streamRedirects <- Ref.of[IO, List[Boolean]](Nil)
      statusRef <- Ref.of[IO, StatusCode](StatusCode.Found)
      callsStub: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          callRedirects.update(_ :+ request.options.followRedirects) *>
            statusRef.get.map(code => ResponseStub.adjust("", code): sttp.client4.Response[StubBody])
        }
      streamingStub: StreamBackend[IO, Fs2Streams[IO]] =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { request =>
            streamRedirects.update(_ :+ request.options.followRedirects) *>
              statusRef.get.map(code =>
                ResponseStub.adjust(Stream.empty.covaryAll[IO, Byte], code): sttp.client4.Response[StubBody]
              )
          }
      client = new KsqlHttp[IO](
        callsStub,
        streamingStub,
        base,
        30.seconds,
        KsqlCredentials.anonymous[IO]
      )
      objects302 <- client.objects
      pull302 <- client.execute(pullStmt)
      rows302 <- client.rows(pushStmt).compile.toList
      _ <- statusRef.set(StatusCode.TemporaryRedirect)
      objects307 <- client.objects
      rows307 <- client.rows(pushStmt).compile.toList
      seenCallRedirects <- callRedirects.get
      seenStreamRedirects <- streamRedirects.get
    } yield {
      assertEquals(seenCallRedirects, List(false, false, false))
      assertEquals(seenStreamRedirects, List(false, false))
      assertEquals(objects302.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
      assertEquals(pull302.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
      assertEquals(rows302.map(_.left.toOption.map(_.code)), List(Some(ErrorCode.UpstreamUnusable)))
      assertEquals(objects307.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
      assertEquals(rows307.map(_.left.toOption.map(_.code)), List(Some(ErrorCode.UpstreamUnusable)))
    }
  }

  test("errorFrom, commandOutcome, and decodeFrame bound and sanitize upstream JSON error messages") {
    val exact1024 = "a" * 1024
    val over1025 = "b" * 1025
    val surrogateAtBoundary = ("c" * 1020) + "\uD83D\uDE00" + "trailing"
    val withControls = "line1\r\nline2\u0000\u001b[31m\u007f\u0085\u2028\u2029end"
    val controlOnly = "\u0085\u2028\u2029"

    def assertNoControls(text: String): Unit =
      assert(
        !text.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
        s"unexpected control char in: $text"
      )

    def assertValidUtf16(text: String): Unit =
      0.until(text.length).foreach { i =>
        val c = text.charAt(i)
        if Character.isHighSurrogate(c) then
          assert(
            i + 1 < text.length && Character.isLowSurrogate(text.charAt(i + 1)),
            s"unpaired high surrogate at $i"
          )
      }

    val createStmt = KsqlStatement.parse("CREATE STREAM X (ID STRING);").toOption.get
    val pushStmt = KsqlStatement.parse("SELECT * FROM X EMIT CHANGES;").toOption.get

    def jsonMsg(field: String, value: String): String =
      io.circe.Json.obj(field -> io.circe.Json.fromString(value)).noSpaces

    for {
      exact400 <- server { case "/ksql" => (StatusCode.BadRequest, jsonMsg("message", exact1024)) }.objects
      over400 <- server { case "/ksql" => (StatusCode.BadRequest, jsonMsg("message", over1025)) }.objects
      surr400 <- server { case "/ksql" =>
        (StatusCode.BadRequest, jsonMsg("message", surrogateAtBoundary))
      }.objects
      ctrl500 <- server { case "/ksql" =>
        (StatusCode.InternalServerError, jsonMsg("message", withControls))
      }.objects
      ctrlOnly400 <- server { case "/ksql" =>
        (StatusCode.BadRequest, jsonMsg("message", controlOnly))
      }.objects
      cmdError <- server { case "/ksql" =>
        (
          StatusCode.Ok,
          io.circe.Json
            .arr(
              io.circe.Json.obj(
                "@type" -> io.circe.Json.fromString("currentStatus"),
                "commandStatus" -> io.circe.Json.obj(
                  "status" -> io.circe.Json.fromString("ERROR"),
                  "message" -> io.circe.Json.fromString(over1025 + withControls)
                )
              )
            )
            .noSpaces
        )
      }.execute(createStmt)
      cmdErrorIn <- server { case "/ksql" =>
        (
          StatusCode.Ok,
          io.circe.Json
            .arr(
              io.circe.Json.obj(
                "@type" -> io.circe.Json.fromString("generic_error"),
                "message" -> io.circe.Json.fromString(surrogateAtBoundary)
              )
            )
            .noSpaces
        )
      }.execute(createStmt)
      frameErr <- server(
        PartialFunction.empty,
        streamBody = "[" + jsonMsg("errorMessage", withControls + over1025) + "]\n"
      ).rows(pushStmt).compile.toList
      frameBlankErr <- server(
        PartialFunction.empty,
        streamBody = "[" + jsonMsg("errorMessage", controlOnly) + "]\n"
      ).rows(pushStmt).compile.toList
    } yield {
      assertEquals(exact400.left.toOption.map(_.message), Some(exact1024))

      val overMsg = over400.left.toOption.map(_.message).getOrElse(fail("expected Left"))
      assertEquals(overMsg.length, 1024)
      assert(overMsg.endsWith("..."), overMsg)

      val surrMsg = surr400.left.toOption.map(_.message).getOrElse(fail("expected Left"))
      assert(surrMsg.length <= 1024, surrMsg.length.toString)
      assert(surrMsg.endsWith("..."), surrMsg)
      assertValidUtf16(surrMsg)

      val ctrl500Msg = ctrl500.left.toOption.map(_.message).getOrElse(fail("expected Left"))
      assertNoControls(ctrl500Msg)
      assert(ctrl500Msg.contains("line1") && ctrl500Msg.contains("end"), ctrl500Msg)

      assertEquals(
        ctrlOnly400.left.toOption.map(_.message),
        Some("the ksqlDB cluster refused this statement and gave no reason")
      )

      val cmdErrMsg = cmdError.left.toOption.map(_.message).getOrElse(fail("expected Left"))
      assert(cmdErrMsg.length <= 1024 && cmdErrMsg.endsWith("..."), cmdErrMsg)
      assertNoControls(cmdErrMsg)

      val cmdInMsg = cmdErrorIn.left.toOption.map(_.message).getOrElse(fail("expected Left"))
      assert(cmdInMsg.length <= 1024 && cmdInMsg.endsWith("..."), cmdInMsg)
      assertValidUtf16(cmdInMsg)

      val frameErrMsg = frameErr.headOption.flatMap(_.left.toOption).map(_.message).getOrElse(fail("Left"))
      assert(frameErrMsg.length <= 1024 && frameErrMsg.endsWith("..."), frameErrMsg)
      assertNoControls(frameErrMsg)

      val frameBlankMsg =
        frameBlankErr.headOption.flatMap(_.left.toOption).map(_.message).getOrElse(fail("Left"))
      assert(frameBlankMsg.nonEmpty, frameBlankMsg)
      assertNoControls(frameBlankMsg)
    }
  }

  test("HTTP 400 rejections populate a FieldError on 'statement' with the refusal message") {
    val refusal = """{"@type":"statement_error","error_code":40001,"message":"line 1:1: mismatched input"}"""
    val pushStmt = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get

    for {
      withMessage <- server { case "/ksql" => (StatusCode.BadRequest, refusal) }.objects
      blankMessage <- server { case "/ksql" => (StatusCode.BadRequest, """{"message":"   "}""") }.objects
      streamRefusal <- server(
        PartialFunction.empty,
        streamBody = refusal,
        streamStatus = StatusCode.BadRequest
      ).rows(pushStmt).compile.toList
    } yield {
      val errors = List(
        withMessage.left.toOption.getOrElse(fail("expected Left for withMessage")),
        blankMessage.left.toOption.getOrElse(fail("expected Left for blankMessage")),
        streamRefusal.headOption.flatMap(_.left.toOption).getOrElse(fail("expected Left for streamRefusal"))
      )
      errors.foreach { error =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.map(_.field), List(Some("statement")))
        assertEquals(error.details.flatMap(_.restrictions), List(error.message))
      }
    }
  }

  test("rows halts immediately on QueryFrame.Ended even when upstream body stays open with trailing lines") {
    val payload =
      "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n" +
        "{\"row\":{\"columns\":[\"17\"]}},\n" +
        "{\"finalMessage\":\"Limit Reached\"}]\n" +
        "{\"row\":{\"columns\":[\"should-never-appear\"]}},\n"

    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))

    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.pure(
            ResponseStub.adjust(
              Stream.emits(payload.getBytes(StandardCharsets.UTF_8).toList).covary[IO] ++ Stream.never[IO],
              StatusCode.Ok
            ): sttp.client4.Response[StubBody]
          )
        )

    val client = new KsqlHttp[IO](
      calls,
      streaming,
      base,
      30.seconds,
      KsqlCredentials.anonymous[IO]
    )
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES LIMIT 1;").toOption.get

    client
      .rows(statement)
      .compile
      .toList
      .timeout(5.seconds)
      .map { frames =>
        assertEquals(
          frames,
          List(
            Right(QueryFrame.Header(List("ID"))),
            Right(QueryFrame.Row(QueryRow(List(Some("17"))))),
            Right(QueryFrame.Ended(exhausted = true))
          )
        )
      }
  }

  test(
    "rows releases HttpTls(streaming = 1) slot immediately on QueryFrame.Ended even if server stays open"
  ) {
    val headerLine = "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n"
    val rowLine = "{\"row\":{\"columns\":[\"17\"]}},\n"
    val finalLine = "{\"finalMessage\":\"Limit Reached\"}]\n"
    val calls = new AtomicInteger(0)

    val loopback: Resource[IO, (HttpServer, CountDownLatch)] =
      for {
        pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(exec =>
          IO.blocking(exec.shutdownNow()).void
        )
        releaseStalled <- Resource.eval(IO.delay(new CountDownLatch(1)))
        running <- Resource.make(IO.blocking {
          val srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          srv.setExecutor(pool)
          val _ = srv.createContext(
            "/query",
            exchange => {
              val n = calls.incrementAndGet()
              val _ = exchange.getRequestBody.readAllBytes()
              exchange.getResponseHeaders.add("Content-Type", KsqlHttp.MediaType)
              exchange.sendResponseHeaders(200, 0L)
              val out = exchange.getResponseBody
              out.write((headerLine + rowLine + finalLine).getBytes(StandardCharsets.UTF_8))
              out.flush()
              if n == 1 then {
                // Keep the chunked response open after sending finalMessage; client must halt and free its slot.
                val _ = releaseStalled.await(15L, TimeUnit.SECONDS)
              }
              out.close()
              exchange.close()
            }
          )
          srv.start()
          srv
        })(srv => IO.blocking(srv.stop(0)))
        _ <- Resource.onFinalize(IO.delay(releaseStalled.countDown()))
      } yield (running, releaseStalled)

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES LIMIT 1;").toOption.get
    val callsStub: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))

    loopback.use { case (running, _) =>
      val url = SafeUrl.unsafe(s"http://127.0.0.1:${running.getAddress.getPort}")
      val capacity = HttpTls.Capacity(finite = 1, streaming = 1, queuedPerPool = 0)
      HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev, capacity).use { transport =>
        val client = new KsqlHttp[IO](
          callsStub,
          transport,
          url,
          10.seconds,
          KsqlCredentials.anonymous[IO]
        )
        val expected = List(
          Right(QueryFrame.Header(List("ID"))),
          Right(QueryFrame.Row(QueryRow(List(Some("17"))))),
          Right(QueryFrame.Ended(exhausted = true))
        )

        for {
          first <- client.rows(statement).compile.toList.timeout(5.seconds)
          // Allow Http4sBackend's detached response-lifecycle fiber to finish releasing the pool permit
          // after `first` completes normally, then verify the sole streaming slot is free (streaming = 1,
          // queuedPerPool = 0 fails immediately with CapacityExceeded if the slot or socket leaked).
          _ <- IO.sleep(100.millis)
          second <- client.rows(statement).compile.toList.timeout(5.seconds)
        } yield {
          assertEquals(first, expected)
          assertEquals(second, expected)
        }
      }
    }
  }

  test("stopping early on a fast multi-frame push query closes the channel first and halts upstream reads") {
    val headerLine = "[{\"header\":{\"queryId\":\"q\",\"schema\":\"`ID` STRING\"}},\n"
    val rowLine = "{\"row\":{\"columns\":[\"17\"]}},\n"
    val callsStub: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))

    for {
      pulled <- Ref.of[IO, Int](0)
      infiniteRows: Stream[IO, Byte] =
        Stream.chunk(Chunk.array(headerLine.getBytes(StandardCharsets.UTF_8))) ++
          Stream
            .eval(pulled.update(_ + 1).as(Chunk.array(rowLine.getBytes(StandardCharsets.UTF_8))))
            .repeat
            .flatMap(Stream.chunk)
      streamingStub: StreamBackend[IO, Fs2Streams[IO]] =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ =>
            IO.pure(ResponseStub.adjust(infiniteRows, StatusCode.Ok): sttp.client4.Response[StubBody])
          )
      client = new KsqlHttp[IO](
        callsStub,
        streamingStub,
        base,
        30.seconds,
        KsqlCredentials.anonymous[IO]
      )
      statement = KsqlStatement.parse("SELECT * FROM ORDERS EMIT CHANGES;").toOption.get
      taken <- client.rows(statement).take(1).compile.toList.timeout(5.seconds)
      pulledAfter <- pulled.get
      _ <- IO.sleep(20.millis)
      pulledLater <- pulled.get
    } yield {
      assertEquals(taken, List(Right(QueryFrame.Header(List("ID")))))
      assertEquals(pulledLater, pulledAfter, "upstream pump must stop pulling once channel closes")
    }
  }

  test("pull-query fails closed with UpstreamKsql on non-array non-error JSON and unrecognized-only arrays") {
    import cats.syntax.all.*

    val statement = KsqlStatement.parse("SELECT * FROM ORDERS;").toOption.get
    val malformedPayloads = List(
      "{}",
      """{"status":"ok"}""",
      "true",
      "42",
      "null",
      """{"header":{"schema":"`ID` STRING"}}""",
      "[123]",
      """[{"unknown":true}]""",
      "[null, {}]"
    )

    malformedPayloads.traverse_ { body =>
      server { case "/query" => (StatusCode.Ok, body) }
        .execute(statement)
        .map(result =>
          assertEquals(
            result.left.map(_.code),
            Left(ErrorCode.UpstreamKsql),
            clue = s"payload '$body' must fail closed, got $result"
          )
        )
    }
  }

  test("pull-query preserves single-object HTTP 200 error payloads and valid empty or framed arrays") {
    val statement = KsqlStatement.parse("SELECT * FROM ORDERS;").toOption.get

    for {
      nestedErr <- server { case "/query" =>
        (StatusCode.Ok, """{"errorMessage":{"message":"single-object query failure"}}""")
      }.execute(statement)
      typedErr <- server { case "/query" =>
        (StatusCode.Ok, """{"@type":"generic_error","message":"cannot execute pull query"}""")
      }.execute(statement)
      endedOnly <- server { case "/query" =>
        (StatusCode.Ok, """[{"finalMessage":"Limit Reached"}]""")
      }.execute(statement)
      headerPlusUnknown <- server { case "/query" =>
        (StatusCode.Ok, """[{"header":{"schema":"`ID` STRING"}},{"unknown":true}]""")
      }.execute(statement)
    } yield {
      assertEquals(
        nestedErr.left.map(e => (e.code, e.message)),
        Left((ErrorCode.UpstreamKsql, "single-object query failure"))
      )
      assertEquals(
        typedErr.left.map(e => (e.code, e.message)),
        Left((ErrorCode.UpstreamKsql, "cannot execute pull query"))
      )
      assertEquals(endedOnly, Right(StatementOutcome.Rows(Nil, Nil)))
      assertEquals(headerPlusUnknown, Right(StatementOutcome.Rows(List("ID"), Nil)))
    }
  }

  test(
    "send converts raised, synchronously-thrown, and NonFatal credential failures into typed Left errors"
  ) {
    val calls: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))
    val streaming: StreamBackend[IO, Fs2Streams[IO]] =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(Stream.empty.covaryAll[IO, Byte], StatusCode.Ok)))

    def credsOf(
        auth: sttp.client4.Request[String] => IO[Either[KuiError, sttp.client4.Request[String]]]
    ): KsqlCredentials[IO] = new KsqlCredentials[IO] {
      def authenticate(
          request: sttp.client4.Request[String]
      ): IO[Either[KuiError, sttp.client4.Request[String]]] = auth(request)
      def authenticateStream[T, S](
          request: sttp.client4.StreamRequest[T, S]
      ): IO[Either[KuiError, sttp.client4.StreamRequest[T, S]]] =
        IO.pure(Right(request))
    }

    val timeoutError = InfrastructureError.Timeout("ksqldb-oauth", 2000L)

    def clientWith(creds: KsqlCredentials[IO]): KsqlHttp[IO] =
      new KsqlHttp[IO](
        calls,
        streaming,
        base,
        scala.concurrent.duration.Duration(30, "seconds"),
        creds
      )

    for {
      fromRaised <- clientWith(
        credsOf(_ => IO.raiseError(new IllegalStateException("secret=hunter2")))
      ).objects
      fromSyncThrow <- clientWith(
        credsOf(_ => throw new IllegalStateException("sync-secret=hunter2"))
      ).objects
      fromUpstream <- clientWith(credsOf(_ => IO.raiseError(UpstreamFailure(timeoutError)))).objects
      fromLimit <- clientWith(credsOf(_ => IO.raiseError(BoundedResponse.LimitExceeded(64L)))).objects
      fromNonFatalError <- clientWith(
        credsOf(_ => IO.raiseError(new AssertionError("non-fatal-error")))
      ).objects
    } yield {
      assertEquals(fromRaised.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assert(!fromRaised.left.exists(_.message.contains("hunter2")), fromRaised.toString)

      assertEquals(fromSyncThrow.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assert(!fromSyncThrow.left.exists(_.message.contains("hunter2")), fromSyncThrow.toString)

      assertEquals(fromUpstream, Left(timeoutError))
      assertEquals(fromLimit.left.map(_.code), Left(ErrorCode.UpstreamKsql))
      assertEquals(fromNonFatalError.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
    }
  }

  test(
    "boundedLines handles 1-byte chunks, buffer growth/shrink across large lines, empty chunks, and concurrent reuse"
  ) {
    import cats.syntax.all.*

    val line4096 = "a" * 4096
    val oneByteChunks: Stream[IO, Byte] =
      Stream
        .emits((line4096 + "\n" + "b" * 4097 + "\n").getBytes(StandardCharsets.UTF_8))
        .chunkLimit(1)
        .flatMap(Stream.chunk)

    // Exercise growth past the 64 KiB shrink threshold, then subsequent multi-chunk and single-chunk lines.
    val largeLine = "x" * 70000
    val growThenShrink: Stream[IO, Byte] =
      Stream
        .emits(
          List(
            Chunk.empty[Byte],
            Chunk.array(largeLine.substring(0, 35000).getBytes(StandardCharsets.UTF_8)),
            Chunk.empty[Byte],
            Chunk.array(
              (largeLine.substring(35000) + "\r\nsmall-single\npartA").getBytes(StandardCharsets.UTF_8)
            ),
            Chunk.array("partB\n".getBytes(StandardCharsets.UTF_8))
          )
        )
        .flatMap(Stream.chunk)

    val reusable = growThenShrink.through(KsqlHttp.boundedLines[IO](80000))

    for {
      byOne <- oneByteChunks.through(KsqlHttp.boundedLines[IO](4096)).compile.toList
      concurrent <- (reusable.compile.toList, reusable.compile.toList).parTupled
      emptyResult <- Stream.empty.covaryAll[IO, Byte].through(KsqlHttp.boundedLines[IO](16)).compile.toList
    } yield {
      assertEquals(byOne.size, 2)
      assertEquals(byOne.head, Right(line4096))
      assertEquals(byOne.last.left.toOption.map(_.code), Some(ErrorCode.UpstreamKsql))

      val expected = List(Right(largeLine), Right("small-single"), Right("partApartB"))
      assertEquals(concurrent._1, expected)
      assertEquals(concurrent._2, expected)
      assertEquals(emptyResult, Nil)
    }
  }
}
