package kui.connect.infrastructure

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.Duration

import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import com.sun.net.httpserver.HttpServer
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.client4.Backend
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.model.{Method, StatusCode}

import kui.config.{HttpTlsConfig, SafeUrl, UrlPolicy}
import kui.connect.domain.*
import kui.http.upstream.{
  BoundedResponse,
  CircuitState,
  HttpTls,
  UpstreamClient,
  UpstreamConfig,
  UpstreamFailure
}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.{ConnectName, ConnectorName, ServiceId}
import kui.observability.Telemetry
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** What the client does with each answer a Kafka Connect cluster can give.
  *
  * A stub rather than a running worker: every promise here is a promise about a *response*, and a real
  * Connect cluster is the slowest possible way to produce one — and cannot be made to produce most of them at
  * all. The worker KUI has to survive is the one mid-rebalance, the one that lists a connector and refuses
  * its status, and the one from 2018 that has never heard of `?expand=`.
  */
final class ConnectHttpSuite extends KuiIOSuite {

  private val base: SafeUrl = SafeUrl.unsafe("http://kafka-connect:8083")
  private val payments: ConnectName = ConnectName.unsafe("payments")
  private val elastic: ConnectorName = ConnectorName.unsafe("elastic-sink")

  private def worker(
      respond: PartialFunction[String, (StatusCode, String)],
      address: SafeUrl = base
  ): ConnectHttp[IO] = {
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        val path = "/" + request.uri.path.mkString("/")
        val (status, body) = respond.applyOrElse(path, (_: String) => (StatusCode.NotFound, ""))
        IO.pure(ResponseStub.adjust(body, status): sttp.client4.Response[StubBody])
      }
    new ConnectHttp[IO](backend, address, payments, ConnectCredentials.anonymous[IO])
  }

  /** The trace an Elasticsearch sink writes when its cluster is unreachable, as JSON escapes it.
    *
    * Held apart from the document below only so that neither line runs past this codebase's column limit:
    * `\\n` and `\\t` here are the two characters JSON wants, not a real newline, so the fixture is a document
    * a worker could actually have sent.
    */
  private val elasticTrace: String =
    "org.apache.kafka.connect.errors.ConnectException: connection refused to es-01:9200" +
      "\\n\\tat org.apache.kafka.connect.runtime.WorkerSinkTask.poll(WorkerSinkTask.java:329)"

  /** The expanded document Kafka 2.3 and later answer: one key per connector, each with its status.
    *
    * ==Every order in it is deliberately wrong==
    *
    * Circe hands back the worker's own key order and a Connect herder is under no obligation to keep one, so
    * the three orderings this client imposes have to be visible in what it answers. The keys here are
    * `elastic-sink, orders-source, archive-sink`, whose reverse (`archive, orders, elastic`) is *not* the
    * sorted order (`archive, elastic, orders`) — while the previous fixture's keys reversed to exactly the
    * sorted list, so `.sortBy(_.name.value)` could be replaced with `.reverse` and all 129 cases stayed
    * green. `orders-source`'s tasks are listed `1, 0, 2` for the same reason: sorted reads `0, 1, 2`,
    * reversed reads `2, 0, 1`, and the worker's own order reads `1, 0, 2`, so no two of the three agree.
    *
    * `archive-sink` carries **no `tasks` key at all**, which is what a paused or freshly created connector
    * genuinely sends, and is the other rule this fixture is the input to: it must be a connector with zero
    * tasks and not an `unreadable` one.
    */
  private val expanded: String =
    s"""{
      |  "elastic-sink": {
      |    "info": { "name": "elastic-sink", "type": "sink" },
      |    "status": {
      |      "name": "elastic-sink",
      |      "connector": { "state": "RUNNING", "worker_id": "10.0.0.1:8083" },
      |      "tasks": [
      |        { "id": 0, "state": "FAILED", "worker_id": "10.0.0.2:8083", "trace": "$elasticTrace" }
      |      ],
      |      "type": "sink"
      |    }
      |  },
      |  "orders-source": {
      |    "info": { "name": "orders-source", "type": "source" },
      |    "status": {
      |      "name": "orders-source",
      |      "connector": { "state": "RUNNING", "worker_id": "10.0.0.1:8083" },
      |      "tasks": [
      |        { "id": 1, "state": "RUNNING", "worker_id": "10.0.0.2:8083", "trace": "" },
      |        { "id": 0, "state": "RUNNING", "worker_id": "10.0.0.1:8083" },
      |        { "id": 2, "state": "RUNNING", "worker_id": "10.0.0.3:8083", "trace": "" }
      |      ],
      |      "type": "source"
      |    }
      |  },
      |  "archive-sink": {
      |    "status": {
      |      "name": "archive-sink",
      |      "connector": { "state": "PAUSED", "worker_id": "10.0.0.1:8083" }
      |    }
      |  }
      |}""".stripMargin

  private val rebalanceBody: String =
    """{"error_code":409,"message":"Cannot complete request momentarily due to stale configuration """ +
      """(typically caused by a concurrent config change)"}"""

  test("a worker that names three connectors reaches the domain with each task's own state") {
    // The required case, at the boundary the states actually cross. Tasks arrive in id order however the
    // worker listed them, because two screens reading one document must not order them differently.
    worker { case "/connectors" => (StatusCode.Ok, expanded) }.connectors.map {
      case Right(facts) =>
        assertEquals(
          facts.connectors.map(_.name.value),
          List("archive-sink", "elastic-sink", "orders-source")
        )
        assertEquals(
          facts.connectors.map(_.tasks.map(task => s"${task.id.value}:${task.state.wire}")),
          List(Nil, List("0:FAILED"), List("0:RUNNING", "1:RUNNING", "2:RUNNING"))
        )
        assertEquals(facts.connectors.map(_.runningTasks), List(0, 0, 3))
        assertEquals(facts.unreadable, Nil)
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("a task that failed carries the worker's own trace, and the reason is its first line") {
    // Required case. Never a word KUI chose: the sentence is a slice of the worker's text, and the whole
    // trace travels beside it so that nobody has to open a worker's log to read what KUI already has.
    worker { case "/connectors" => (StatusCode.Ok, expanded) }.connectors.map {
      case Right(facts) =>
        val failed = facts.connectors
          .find(_.name.value == "elastic-sink")
          .flatMap(_.tasks.headOption)
          .getOrElse(fail("the fixture has no failed task"))

        assertEquals(
          failed.reason,
          Some("org.apache.kafka.connect.errors.ConnectException: connection refused to es-01:9200")
        )
        assert(clue(failed.trace.getOrElse("")).contains("WorkerSinkTask.poll"))
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("an empty trace on a healthy task is no trace at all") {
    // Connect writes `"trace": ""` on a task that has not failed. An empty reason would put an empty
    // sentence under a healthy connector.
    worker { case "/connectors" => (StatusCode.Ok, expanded) }.connectors.map {
      case Right(facts) =>
        val healthy = facts.connectors.find(_.name.value == "orders-source").toList.flatMap(_.tasks)

        assertEquals(healthy.flatMap(_.trace), Nil)
        assertEquals(healthy.flatMap(_.reason), Nil)
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("a worker that named no type leaves the direction unknown rather than guessing") {
    worker { case "/connectors" => (StatusCode.Ok, expanded) }.connectors.map {
      case Right(facts) =>
        assertEquals(
          facts.connectors.map(connector => connector.name.value -> connector.kind.wire).toMap,
          Map("orders-source" -> "source", "elastic-sink" -> "sink", "archive-sink" -> "")
        )
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("a rebalancing worker is KUI-CONNECT-REBALANCING and an application error, not an outage") {
    // The rule this packet owns, at the point the 409 is classified. `ApplicationError` is what keeps it
    // out of the capability registry entirely (ADR-039 §6): a business refusal must never dim a feature.
    worker { case "/connectors" => (StatusCode.Conflict, rebalanceBody) }.connectors.map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.ConnectRebalancing)
        assertNotEquals(error.code, ErrorCode.UpstreamUnavailable)
        assert(error.isInstanceOf[kui.kernel.error.ApplicationError])
        assert(clue(error.message).contains("rebalancing"))
        assert(clue(error.message).contains("stale configuration"))
      case Right(facts) => fail(s"expected a rebalance refusal, got $facts")
    }
  }

  test("a pre-2.3 worker that answers a bare list is read one status at a time, in name order") {
    // **The rule this packet owns**, on the second of the two readers. `perConnector` sorts the names it
    // was given and the connectors come back in that order; the worker's own array order is `elastic,
    // orders, archive`, whose reverse is `archive, orders, elastic` and whose sort is `archive, elastic,
    // orders` — so no two of the three agree and `names.sorted` cannot be replaced by `names.reverse` or
    // dropped. The previous fixture named two connectors whose reverse *was* their sorted order, which is
    // why that replacement left all 129 cases green.
    worker {
      case "/connectors" => (StatusCode.Ok, """["elastic-sink","orders-source","archive-sink"]""")
      case "/connectors/orders-source/status" =>
        (
          StatusCode.Ok,
          """{"name":"orders-source","connector":{"state":"RUNNING"},"tasks":[{"id":0,"state":"RUNNING"}]}"""
        )
      case "/connectors/elastic-sink/status" =>
        (StatusCode.Ok, """{"name":"elastic-sink","connector":{"state":"PAUSED"},"tasks":[]}""")
      case "/connectors/archive-sink/status" =>
        (StatusCode.Ok, """{"name":"archive-sink","connector":{"state":"PAUSED"}}""")
    }.connectors.map {
      case Right(facts) =>
        assertEquals(
          facts.connectors.map(_.name.value),
          List("archive-sink", "elastic-sink", "orders-source")
        )
        assertEquals(facts.unreadable, Nil)
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("the expanded document's connectors arrive in name order and not in the worker's key order") {
    // **The rule this packet owns**, on the first of the two readers, and it compares two connectors'
    // positions rather than asserting a whole list — which is what makes it a statement about *order*
    // rather than about content. A Connect herder rebuilds its status map on every rebalance, so the key
    // order changes between polls; a panel that drew rows in that order would reshuffle under an operator
    // reading it, and `Connector.reason`'s own promise about task-id order rests on the same argument one
    // level down.
    worker { case "/connectors" => (StatusCode.Ok, expanded) }.connectors.map {
      case Right(facts) =>
        val names = facts.connectors.map(_.name.value)

        assert(names.indexOf("archive-sink") < names.indexOf("elastic-sink"), clue = names)
        assert(names.indexOf("elastic-sink") < names.indexOf("orders-source"), clue = names)
        assertEquals(names, names.sorted, clue = "the worker's key order reached the domain")
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("one connector's tasks arrive in id order whatever order the worker listed them in") {
    // **The rule this packet owns.** `tasksFrom` sorts by task id, and two positions are compared rather
    // than a list asserted. `Connector.reason` picks *the first failed task in id order* so that the card
    // and the drawer cannot name different tasks; if this sort went away, the input to that rule would be
    // whatever order Circe handed back and the two screens would disagree between polls.
    worker { case "/connectors" => (StatusCode.Ok, expanded) }.connectors.map {
      case Right(facts) =>
        val tasks = facts.connectors.find(_.name.value == "orders-source").toList.flatMap(_.tasks)
        val ids = tasks.map(_.id.value)

        assertEquals(ids, List(0, 1, 2))
        assert(ids.indexOf(0) < ids.indexOf(1), clue = ids)
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("a connector with no tasks key is a connector with no tasks, not an unreadable one") {
    // **The rule this packet owns.** `tasksFrom`'s `case None => Some(Nil)`, which the fixture's paused
    // `archive-sink` is the input to. Answering `None` there makes a paused or freshly created connector
    // — the case the code's own comment names out loud — vanish from the list and reappear in the screen's
    // *"KUI could not describe it"* row, which is a KUI defect reported as a broken connector.
    //
    // A connector whose `tasks` key is present and unreadable is still unreadable — `a task list KUI
    // cannot read makes the connector unreadable` further down holds that half — and the two together are
    // what make the distinction a rule rather than a leniency.
    worker { case "/connectors" => (StatusCode.Ok, expanded) }.connectors.map {
      case Right(facts) =>
        val paused = facts.connectors
          .find(_.name.value == "archive-sink")
          .getOrElse(fail("the paused connector with no tasks key was dropped from the list"))

        assertEquals(paused.tasks, Nil)
        assertEquals(paused.taskCount, 0)
        assertEquals(paused.state.wire, "PAUSED")
        assertEquals(facts.unreadable, Nil)
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("a connector the worker will not describe is named rather than dropped") {
    // A connector missing from a list looks like a connector that was deleted, and one worker of a Connect
    // cluster being wedged loses the status of its own share while the rest answer normally.
    worker {
      case "/connectors" => (StatusCode.Ok, """["orders-source","elastic-sink"]""")
      case "/connectors/orders-source/status" =>
        (StatusCode.Ok, """{"name":"orders-source","connector":{"state":"RUNNING"},"tasks":[]}""")
    }.connectors.map {
      case Right(facts) =>
        assertEquals(facts.connectors.map(_.name.value), List("orders-source"))
        assertEquals(facts.unreadable, List("elastic-sink"))
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("a connector whose expanded entry has no status is unreadable rather than absent") {
    worker { case "/connectors" =>
      (StatusCode.Ok, """{"elastic-sink":{"info":{"name":"elastic-sink"}}}""")
    }.connectors.map {
      case Right(facts) =>
        assertEquals(facts.connectors, Nil)
        assertEquals(facts.unreadable, List("elastic-sink"))
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("the connectors KUI could not describe are listed in name order too, by both readers") {
    // The fourth ordering in this file, and the one that had no case. W8-02 rebuilt the fixtures for the
    // three orderings above — the expanded document's connectors, one connector's tasks, and
    // `perConnector`'s roster — and `unreadable`'s own `.sorted` one line below the first of them stayed
    // measured by nothing: replacing it with `.reverse` left all 138 connect cases green.
    //
    // The list is not decoration. It is the *"KUI could not describe it"* row on the connectors screen,
    // and it reshuffles between polls for exactly the reason the connectors list does: circe hands back
    // the worker's own key order and a Connect herder rebuilds its status map on every rebalance.
    //
    // Three names, in an order that is neither the sorted one nor its reverse: the document reads
    // `elastic, orders, archive`, sorted reads `archive, elastic, orders`, the document reversed reads
    // `archive, orders, elastic` and the sort reversed reads `orders, elastic, archive`. No two of the
    // four agree, which is what it takes for `.sorted` to be the only expression that answers.
    //
    // Both readers are driven here because they reach `unreadable` by different routes — `expanded`
    // sorts the list it collected, `perConnector` inherits the order from `names.sorted` — and a rule
    // held in one reader and not the other is the shape §3.14 is about: two screens reading one worker.
    val undescribable =
      """{
        |  "elastic-sink": { "info": { "name": "elastic-sink" } },
        |  "orders-source": { "info": { "name": "orders-source" } },
        |  "archive-sink": { "info": { "name": "archive-sink" } }
        |}""".stripMargin

    // The bare-list worker refuses every status request: three names, no connector readable. The stub
    // answers 404 to anything it does not match, so naming only `/connectors` is that refusal.
    for {
      fromExpanded <- worker { case "/connectors" => (StatusCode.Ok, undescribable) }.connectors
      fromList <- worker { case "/connectors" =>
        (StatusCode.Ok, """["elastic-sink","orders-source","archive-sink"]""")
      }.connectors
    } yield (fromExpanded, fromList) match {
      case (Right(expandedFacts), Right(listedFacts)) =>
        assertEquals(expandedFacts.connectors, Nil)
        assertEquals(listedFacts.connectors, Nil)

        List(expandedFacts.unreadable, listedFacts.unreadable).foreach { unreadable =>
          assert(
            unreadable.indexOf("archive-sink") < unreadable.indexOf("elastic-sink"),
            s"the worker's own order survived into the unreadable list: $unreadable"
          )
          assertEquals(unreadable, unreadable.sorted)
          assertEquals(unreadable, List("archive-sink", "elastic-sink", "orders-source"))
        }
      case (other, another) => fail(s"expected two sets of facts, got $other and $another")
    }
  }

  test("a task list KUI cannot read makes the connector unreadable rather than a connector with 0 tasks") {
    // All or nothing per connector: a connector drawn with three of its four tasks reports `3/3 tasks`
    // over a cluster with four, and the task quietly dropped is the one that was failing.
    worker { case "/connectors" =>
      (
        StatusCode.Ok,
        """{"elastic-sink":{"status":{"connector":{"state":"RUNNING"},""" +
          """"tasks":[{"id":-1,"state":"RUNNING"}]}}}"""
      )
    }.connectors.map {
      case Right(facts) =>
        assertEquals(facts.connectors, Nil)
        assertEquals(facts.unreadable, List("elastic-sink"))
      case Left(error) => fail(s"expected connectors, got $error")
    }
  }

  test("a 404 on the connector list is an address that is not a Connect worker") {
    // `/connectors` exists on every Connect worker there has ever been, so this is a proxy or an ingress
    // pointed at the wrong service — which is a sentence an operator can act on.
    worker { case "/never" => (StatusCode.Ok, "") }.connectors.map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
        assert(clue(error.message).contains("GET /connectors"))
        assert(clue(error.message).contains("does not look like a Kafka Connect worker"))
      case Right(facts) => fail(s"expected a failure, got $facts")
    }
  }

  test("a 404 on the root version probe during restart names GET / rather than GET /connectors") {
    worker { case "/never" => (StatusCode.Ok, "") }
      .operate(elastic, ConnectorOperation.Restart)
      .map {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.UpstreamUnavailable)
          assert(clue(error.message).contains("GET /"))
          assert(!clue(error.message).contains("GET /connectors"))
        case Right(_) => fail("expected a failure")
      }
  }

  test("pre-3.0 legacy restart on a missing connector returns 409 Conflict instead of 503") {
    Ref.of[IO, List[String]](Nil).flatMap { asked =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val path = "/" + request.uri.path.mkString("/")
          val response = path match {
            case "/" => (StatusCode.Ok, """{"version":"2.8.0"}""")
            case "/connectors/elastic-sink/status" =>
              (StatusCode.NotFound, """{"error_code":404,"message":"Connector elastic-sink not found"}""")
            case _ => (StatusCode.Ok, "")
          }
          asked
            .update(_ :+ s"${request.method.method} $path")
            .as(ResponseStub.adjust(response._2, response._1): sttp.client4.Response[StubBody])
        }

      for {
        result <- new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
          .operate(elastic, ConnectorOperation.Restart)
        calls <- asked.get
      } yield {
        result match {
          case Left(error: ApplicationError.Conflict) =>
            assertEquals(error.code, ErrorCode.InvalidState)
            assert(clue(error.message).contains("elastic-sink"))
            assert(clue(error.message).contains("payments"))
          case other => fail(s"expected ApplicationError.Conflict, got $other")
        }
        assertEquals(calls, List("GET /", "GET /connectors/elastic-sink/status"))
      }
    }
  }

  test("dot-segment, delimiter, blank, and control-char connector names are refused with zero HTTP calls") {
    val badNames = List(
      ".",
      "..",
      " . ",
      " .. ",
      "../admin",
      "orders/sink",
      "orders\\sink",
      "orders?expand=status",
      "orders#frag",
      "orders\u0000sink",
      "orders\nsink",
      "orders\u007fsink",
      "   "
    )

    for {
      calls <- Ref.of[IO, Int](0)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          calls.update(_ + 1).as(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody])
        )
      client = new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
      _ <- badNames.traverse_ { raw =>
        val connector = ConnectorName.unsafe(raw)
        List(ConnectorOperation.Pause, ConnectorOperation.Resume, ConnectorOperation.Restart).traverse_ { op =>
          client.operate(connector, op).map {
            case Left(error: ApplicationError.Invalid) =>
              assertEquals(error.code, ErrorCode.Validation, clue = s"$raw / $op")
              assertEquals(error.details.flatMap(_.field), List("connectorName"), clue = s"$raw / $op")
            case other => fail(s"expected ApplicationError.Invalid for '$raw' / $op, got $other")
          }
        }
      }
      totalCalls <- calls.get
    } yield assertEquals(totalCalls, 0)
  }

  test("pre-2.3 perConnector classifies invalid worker-reported names as unreadable without sending GET") {
    val badNames = List(".", "..", "../admin", "a/b", "a\\b", "a?x=1", "a#frag", "a\u0000b", "   ")
    val goodName = "orders.v1-sink"
    val jsonArray = io.circe.Json
      .arr((goodName :: badNames).map(io.circe.Json.fromString)*)
      .noSpaces

    for {
      requested <- Ref.of[IO, List[String]](Nil)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val path = "/" + request.uri.path.mkString("/")
          val response = path match {
            case "/connectors" => (StatusCode.Ok, jsonArray)
            case "/connectors/orders.v1-sink/status" =>
              (StatusCode.Ok, """{"name":"orders.v1-sink","connector":{"state":"RUNNING"},"tasks":[]}""")
            case _ => (StatusCode.NotFound, "")
          }
          requested
            .update(_ :+ path)
            .as(ResponseStub.adjust(response._2, response._1): sttp.client4.Response[StubBody])
        }
      result <- new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO]).connectors
      paths <- requested.get
    } yield {
      result match {
        case Right(facts) =>
          assertEquals(facts.connectors.map(_.name.value), List(goodName))
          assertEquals(facts.unreadable, badNames.sorted)
        case Left(error) => fail(s"expected ConnectorFacts, got $error")
      }
      assertEquals(paths, List("/connectors", s"/connectors/$goodName/status"))
    }
  }

  test(
    "expanded listing classifies invalid worker-reported connector names as unreadable, matching perConnector"
  ) {
    val badNames = List(".", "..", "../admin", "a/b", "a\\b", "a?x=1", "a#frag", "a\u0000b", "   ", "c" * 256)
    val goodName = "orders.v1-sink"

    def statusEntry(name: String): io.circe.Json =
      io.circe.Json.obj(
        "status" -> io.circe.Json.obj(
          "name" -> io.circe.Json.fromString(name),
          "connector" -> io.circe.Json.obj("state" -> io.circe.Json.fromString("RUNNING")),
          "tasks" -> io.circe.Json.arr()
        )
      )

    val expandedDoc = io.circe.Json
      .obj((goodName :: badNames).map(name => name -> statusEntry(name))*)
      .noSpaces

    val legacyArray = io.circe.Json
      .arr((goodName :: badNames).map(io.circe.Json.fromString)*)
      .noSpaces

    for {
      fromExpanded <- worker { case "/connectors" => (StatusCode.Ok, expandedDoc) }.connectors
      fromLegacy <- worker {
        case "/connectors" => (StatusCode.Ok, legacyArray)
        case "/connectors/orders.v1-sink/status" =>
          (StatusCode.Ok, """{"name":"orders.v1-sink","connector":{"state":"RUNNING"},"tasks":[]}""")
      }.connectors
    } yield {
      assertEquals(fromExpanded, fromLegacy)
      fromExpanded match {
        case Right(facts) =>
          assertEquals(facts.connectors.map(_.name.value), List(goodName))
          assertEquals(facts.unreadable, badNames.sorted)
        case Left(error) => fail(s"expected ConnectorFacts, got $error")
      }
    }
  }

  test("legitimate dotted connector names like orders.v1-sink are accepted for operate") {
    val dotted = ConnectorName.unsafe("orders.v1-sink")
    worker { case "/connectors/orders.v1-sink/pause" => (StatusCode.Accepted, "") }
      .operate(dotted, ConnectorOperation.Pause)
      .assertEquals(Right(()))
  }

  test("credentials that are rejected are KUI's problem and say so") {
    worker { case "/connectors" => (StatusCode.Unauthorized, "") }.connectors.map(answer =>
      assertEquals(answer.left.map(_.code), Left(ErrorCode.UpstreamAuth))
    )
  }

  test("a transport failure never copies a credential-bearing URL into its diagnostic") {
    val canary = "https://user:connect-secret@connect.internal"
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.raiseError(new java.net.ConnectException(canary)))

    new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO]).connectors.map {
      case Left(InfrastructureError.Unreachable(upstream, cause)) =>
        assertEquals(upstream, ConnectHttp.upstreamName(payments))
        assertEquals(cause, "ConnectException")
        assert(!cause.contains("connect-secret"), cause)
      case other => fail(s"expected an unreachable upstream, got $other")
    }
  }

  test("requests are built relative to the root, because failover puts the base path back on") {
    // `RegistryHttp`'s defect, which cost the schema service a milestone: `Failover.rebase` replaces the
    // scheme and authority and *prefixes the base URL's own path*, so a client that also built its
    // requests against the full configured URL had that path applied twice. A Connect cluster behind an
    // ingress at `/connect` would have produced `/connect/connect/connectors` and an honest 404.
    Ref.of[IO, String]("").flatMap { asked =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          asked
            .set("/" + request.uri.path.mkString("/"))
            .as(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody])
        }

      new ConnectHttp[IO](
        backend,
        SafeUrl.unsafe("http://gateway.internal/connect"),
        payments,
        ConnectCredentials.anonymous[IO]
      ).connectors >> asked.get.assertEquals("/connectors")
    }
  }

  test("legacy restart explicitly restarts every task, including running tasks") {
    Ref.of[IO, List[String]](Nil).flatMap { asked =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val path = "/" + request.uri.path.mkString("/")
          val body = path match {
            case "/" => """{"version":"2.2.2"}"""
            case "/connectors/elastic-sink/status" =>
              """{"tasks":[{"id":0,"state":"FAILED"},{"id":2,"state":"RUNNING"}]}"""
            case _ => ""
          }
          asked
            .update(_ :+ s"${request.method.method} $path")
            .as(ResponseStub.adjust(body, StatusCode.Ok): sttp.client4.Response[StubBody])
        }
      for {
        result <- new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
          .operate(elastic, ConnectorOperation.Restart)
        calls <- asked.get
      } yield {
        assertEquals(result, Right(()))
        assertEquals(
          calls.filter(_.startsWith("POST")),
          List(
            "POST /connectors/elastic-sink/restart",
            "POST /connectors/elastic-sink/tasks/0/restart",
            "POST /connectors/elastic-sink/tasks/2/restart"
          )
        )
      }
    }
  }

  test("a legacy task restart failure is not reported as a successful connector restart") {
    worker {
      case "/" => (StatusCode.Ok, """{"version":"2.2.2"}""")
      case "/connectors/elastic-sink/status" => (StatusCode.Ok, """{"tasks":[{"id":0}]}""")
      case "/connectors/elastic-sink/restart" => (StatusCode.NoContent, "")
      case "/connectors/elastic-sink/tasks/0/restart" => (StatusCode.Conflict, rebalanceBody)
    }.operate(elastic, ConnectorOperation.Restart)
      .map(answer => assertEquals(answer.left.map(_.code), Left(ErrorCode.ConnectRebalancing)))
  }

  test("a legacy worker without task identities is refused before any mutation") {
    Ref.of[IO, List[String]](Nil).flatMap { asked =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          asked
            .update(_ :+ request.method.method)
            .as(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody])
        }
      for {
        answer <- new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
          .operate(elastic, ConnectorOperation.Restart)
        methods <- asked.get
      } yield {
        assertEquals(answer.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
        assert(clue(answer.left.map(_.message).swap.getOrElse("")).contains("task identities"))
        assertEquals(methods, List("GET", "GET"))
      }
    }
  }

  test("a restart asks for the tasks too, and asks for all of them") {
    // Both parameters are the opposite of the API's defaults, and both are the point: `includeTasks=false`
    // restarts the connector and leaves its dead tasks dead, which is the state §7.7's operator is
    // pressing the button to get out of.
    Ref.of[IO, String]("").flatMap { asked =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          asked
            .set(s"${request.method.method} ${request.uri.toString}")
            .as(
              ResponseStub
                .adjust("""{"version":"3.0.0"}""", StatusCode.Accepted): sttp.client4.Response[StubBody]
            )
        }

      new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
        .operate(elastic, ConnectorOperation.Restart) >>
        asked.get.map { line =>
          assert(clue(line).startsWith(Method.POST.method))
          assert(clue(line).contains("/connectors/elastic-sink/restart"))
          assert(clue(line).contains("includeTasks=true"))
          assert(clue(line).contains("onlyFailed=false"))
        }
    }
  }

  test("pause and resume are the worker's own two verbs and nothing else") {
    Ref.of[IO, List[String]](Nil).flatMap { asked =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          asked
            .update(_ :+ s"${request.method.method} /${request.uri.path.mkString("/")}")
            .as(ResponseStub.adjust("", StatusCode.Accepted): sttp.client4.Response[StubBody])
        }

      val client = new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])

      client.operate(elastic, ConnectorOperation.Pause) >>
        client.operate(elastic, ConnectorOperation.Resume) >>
        asked.get.assertEquals(
          List("PUT /connectors/elastic-sink/pause", "PUT /connectors/elastic-sink/resume")
        )
    }
  }

  test("an operation on a connector the worker does not have names the connector it could not find") {
    // There is no KUI-CONNECTOR-NOT-FOUND in the shipped vocabulary and house rule 3 forbids adding one.
    // A 501 would say this deployment cannot do it at all, which is false; a 409 naming the connector is
    // the answer the alerts service already gives for an event id that names nothing.
    worker { case "/never" => (StatusCode.Ok, "") }
      .operate(elastic, ConnectorOperation.Pause)
      .map {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.InvalidState)
          assert(clue(error.message).contains("elastic-sink"))
          assert(clue(error.message).contains("payments"))
        case Right(_) => fail("expected a refusal")
      }
  }

  test("an operation refused mid-rebalance is the rebalance refusal, not a failed restart") {
    worker {
      case "/" => (StatusCode.Ok, """{"version":"3.0.0"}""")
      case "/connectors/elastic-sink/restart" => (StatusCode.Conflict, rebalanceBody)
    }
      .operate(elastic, ConnectorOperation.Restart)
      .map(answer => assertEquals(answer.left.map(_.code), Left(ErrorCode.ConnectRebalancing)))
  }

  test("an answer that is neither a list nor an expanded document is reported as not understood") {
    worker { case "/connectors" => (StatusCode.Ok, "\"yes\"") }.connectors.map {
      case Left(error) => assert(clue(error.message).contains("could not understand"))
      case Right(facts) => fail(s"expected a failure, got $facts")
    }
  }

  test("the upstream is named per Connect cluster, so a dashboard says which one is failing") {
    assertEquals(ConnectHttp.upstreamName(payments), "kafka-connect.payments")
  }

  test("requests carry DefaultMaxResponseBytes by default and honor a custom ceiling") {
    for {
      seen <- Ref.of[IO, List[Option[Long]]](Nil)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          seen
            .update(_ :+ request.options.maxResponseBodyLength)
            .as(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody])
        }
      defaultClient = new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
      customClient = new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO], 4096L)
      clampedClient = new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO], 0L)
      _ <- defaultClient.connectors
      _ <- customClient.connectors
      _ <- clampedClient.connectors
      observed <- seen.get
    } yield assertEquals(
      observed,
      List(Some(ConnectHttp.DefaultMaxResponseBytes), Some(4096L), Some(1L))
    )
  }

  test("oversized Connect responses (ASCII and multi-byte UTF-8) are rejected without leaking bodies") {
    val limit = 64L
    val oversizedAscii = s"""{"secret-canary":"${"a" * 80}"}"""
    // 25 3-byte UTF-8 characters = 75 bytes (> 64), even though String.length is only 39 chars.
    val oversizedUtf8 = s"""{"euro":"${"\u20ac" * 25}"}"""

    def clientFor(body: String, status: StatusCode): ConnectHttp[IO] = {
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(body, status): sttp.client4.Response[StubBody]))
      new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO], limit)
    }

    for {
      ascii <- clientFor(oversizedAscii, StatusCode.Ok).connectors
      utf8 <- clientFor(oversizedUtf8, StatusCode.Ok).connectors
      oversizedError <- clientFor(oversizedAscii, StatusCode.InternalServerError).connectors
    } yield List(ascii, utf8, oversizedError).foreach {
      case Left(InfrastructureError.Remote(code, message, Nil)) =>
        assertEquals(code, ErrorCode.UpstreamUnavailable)
        assert(message.contains("payments"), message)
        assert(message.contains("64-byte limit"), message)
        assert(!message.contains("secret-canary"), message)
      case other => fail(s"expected size-limit Remote failure, got $other")
    }
  }

  test("StreamMaxLengthExceededException from the backend becomes a size-limit Remote failure") {
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.raiseError[sttp.client4.Response[StubBody]](
          new RuntimeException("stream failed", new StreamMaxLengthExceededException(64L))
        )
      )

    new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO], 64L).connectors.map {
      case Left(InfrastructureError.Remote(code, message, Nil)) =>
        assertEquals(code, ErrorCode.UpstreamUnavailable)
        assert(message.contains("payments"), message)
        assert(message.contains("64-byte limit"), message)
      case other => fail(s"expected size-limit Remote failure, got $other")
    }
  }

  test("BoundedResponse.LimitExceeded from the backend becomes a size-limit Remote failure") {
    val failures: List[Throwable] = List(
      BoundedResponse.LimitExceeded(64L),
      new RuntimeException("bounded reader failed", BoundedResponse.LimitExceeded(64L))
    )

    failures.traverse_ { failure =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](failure))

      new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO], 64L).connectors.map {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains("payments"), message)
          assert(message.contains("64-byte limit"), message)
        case other => fail(s"expected size-limit Remote failure for $failure, got $other")
      }
    }
  }

  test("real HttpTls + UpstreamClient loopback accepts bounded bodies and rejects oversized streams") {
    val oversizedBody = "{" + ("\"k\":\"v\"," * 500) + "\"end\":1}"
    val requests = new AtomicInteger(0)

    val server: Resource[IO, HttpServer] = Resource.make(IO.blocking {
      val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val _ = running.createContext(
        "/connectors",
        exchange => {
          val n = requests.incrementAndGet()
          val payload =
            if n == 1 then "{}"
            else oversizedBody
          val bytes = payload.getBytes(StandardCharsets.UTF_8)
          exchange.getResponseHeaders.add("Content-Type", "application/json")
          exchange.sendResponseHeaders(200, bytes.length.toLong)
          val out = exchange.getResponseBody
          out.write(bytes)
          out.close()
          exchange.close()
        }
      )
      running.start()
      running
    })(running => IO.blocking(running.stop(0)))

    server.use { running =>
      val url = SafeUrl.unsafe(s"http://127.0.0.1:${running.getAddress.getPort}")
      val config = UpstreamConfig(
        name = ConnectHttp.upstreamName(payments),
        urls = NonEmptyList.one(url),
        maxRetries = 2,
        urlPolicy = UrlPolicy.Dev
      )
      for {
        logger <- FakeStructuredLogger[IO]
        outcome <- HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev).use { transport =>
          UpstreamClient
            .resource[IO](config, transport, Telemetry.noop[IO], ServiceId.unsafe("connect"), logger)
            .use { upstream =>
              val client = new ConnectHttp[IO](
                upstream.backend,
                url,
                payments,
                ConnectCredentials.anonymous[IO],
                maxResponseBytes = 128L
              )
              for {
                small <- client.connectors
                large <- client.connectors
                breakerState <- upstream.currentState
              } yield (small, large, breakerState)
            }
        }
      } yield {
        val (small, large, breakerState) = outcome
        assertEquals(small, Right(ConnectorFacts(Nil, Nil)))
        large match {
          case Left(InfrastructureError.Remote(code, message, Nil)) =>
            assertEquals(code, ErrorCode.UpstreamUnavailable)
            assert(message.contains("128-byte limit"), message)
          case other => fail(s"expected size-limit Remote failure from HttpTls loopback, got $other")
        }
        // Oversized responses must neither be retried (2 total calls: 1 small + 1 large) nor open the circuit.
        assertEquals(requests.get(), 2)
        assertEquals(breakerState, CircuitState.Closed)
      }
    }
  }

  test(
    "perConnector aborts remaining calls and returns Left on 409 rebalancing, 401/403 auth, and CircuitOpen"
  ) {
    val names = (1 to 16).toList.map(n => f"connector-$n%02d")
    val listBody = io.circe.Json.arr(names.map(io.circe.Json.fromString)*).noSpaces

    val circuitOpen = InfrastructureError.CircuitOpen(ConnectHttp.upstreamName(payments), Instant.EPOCH)
    val cases: List[(String, IO[sttp.client4.Response[StubBody]], kui.kernel.error.KuiError => Boolean)] =
      List(
        (
          "409 rebalancing",
          IO.pure(ResponseStub.adjust(rebalanceBody, StatusCode.Conflict): sttp.client4.Response[StubBody]),
          _.code == ErrorCode.ConnectRebalancing
        ),
        (
          "401 unauthorized",
          IO.pure(ResponseStub.adjust("", StatusCode.Unauthorized): sttp.client4.Response[StubBody]),
          _.isInstanceOf[InfrastructureError.AuthFailed]
        ),
        (
          "403 forbidden",
          IO.pure(ResponseStub.adjust("", StatusCode.Forbidden): sttp.client4.Response[StubBody]),
          _.isInstanceOf[InfrastructureError.AuthFailed]
        ),
        (
          "circuit open",
          IO.raiseError[sttp.client4.Response[StubBody]](UpstreamFailure(circuitOpen)),
          _ == circuitOpen
        )
      )

    cases.traverse_ { (label, failStatus, matchesError) =>
      for {
        statusCalls <- Ref.of[IO, Int](0)
        backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { request =>
            val path = "/" + request.uri.path.mkString("/")
            if path == "/connectors" then
              IO.pure(ResponseStub.adjust(listBody, StatusCode.Ok): sttp.client4.Response[StubBody])
            else statusCalls.update(_ + 1) *> failStatus
          }
        result <- new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO]).connectors
        called <- statusCalls.get
      } yield {
        assert(result.left.exists(matchesError), clue = s"$label -> $result")
        // With MaxConcurrentPerConnector = 4, aborting on the first worker-wide failure skips the
        // remaining queued connectors instead of fanning out all 16 futile calls.
        assert(called < names.size, clue = s"$label fanned out $called/${names.size} status calls")
      }
    }
  }

  test("perConnector still degrades isolated 404, 500, malformed JSON, and invalid names to unreadable") {
    val listBody =
      """["healthy-sink","missing-sink","broken-sink","garbled-sink","bad/name"]"""

    worker {
      case "/connectors" => (StatusCode.Ok, listBody)
      case "/connectors/healthy-sink/status" =>
        (StatusCode.Ok, """{"name":"healthy-sink","connector":{"state":"RUNNING"},"tasks":[]}""")
      case "/connectors/missing-sink/status" => (StatusCode.NotFound, """{"message":"not found"}""")
      case "/connectors/broken-sink/status" => (StatusCode.InternalServerError, """{"message":"boom"}""")
      case "/connectors/garbled-sink/status" => (StatusCode.Ok, "not-json")
    }.connectors.map {
      case Right(facts) =>
        assertEquals(facts.connectors.map(_.name.value), List("healthy-sink"))
        assertEquals(facts.unreadable, List("bad/name", "broken-sink", "garbled-sink", "missing-sink"))
      case Left(error) => fail(s"isolated connector failures should degrade to unreadable, got $error")
    }
  }

  test("perConnector immediately cancels blocked active sibling HTTP fibers on worker-wide failure") {
    val listBody = """["c-1","c-2","c-3","c-4","c-5","c-6"]"""

    TestControl.executeEmbed {
      for {
        entered <- Ref.of[IO, Int](0)
        allThreeBlocked <- Deferred[IO, Unit]
        canceled <- Ref.of[IO, Int](0)
        allThreeCanceled <- Deferred[IO, Unit]
        queuedStarted <- Ref.of[IO, Int](0)
        backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { request =>
            val path = "/" + request.uri.path.mkString("/")
            path match {
              case "/connectors" =>
                IO.pure(ResponseStub.adjust(listBody, StatusCode.Ok): sttp.client4.Response[StubBody])
              case "/connectors/c-1/status" | "/connectors/c-2/status" | "/connectors/c-3/status" =>
                (entered
                  .updateAndGet(_ + 1)
                  .flatMap(count => if count == 3 then allThreeBlocked.complete(()).void else IO.unit) >>
                  IO.never[sttp.client4.Response[StubBody]])
                  .onCancel(
                    canceled
                      .updateAndGet(_ + 1)
                      .flatMap(count => if count == 3 then allThreeCanceled.complete(()).void else IO.unit)
                  )
              case "/connectors/c-4/status" =>
                allThreeBlocked.get.as(
                  ResponseStub.adjust(rebalanceBody, StatusCode.Conflict): sttp.client4.Response[StubBody]
                )
              case _ =>
                queuedStarted
                  .update(_ + 1)
                  .as(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody])
            }
          }
        client = new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
        timedResult <- client.connectors.timed
        cancelTimed <- allThreeCanceled.get.timed
        canceledCount <- canceled.get
        queuedCount <- queuedStarted.get
      } yield timedResult match {
        case (elapsed, result) =>
          assertEquals(elapsed, Duration.Zero)
          assertEquals(cancelTimed._1, Duration.Zero)
          assertEquals(result.left.map(_.code), Left(ErrorCode.ConnectRebalancing))
          assertEquals(canceledCount, 3, "all three blocked active sibling HTTP requests must be canceled")
          assertEquals(queuedCount, 0, "queued connector requests must never start after worker-wide abort")
      }
    }
  }

  test("probe sends a single unexpanded GET /connectors with no expand params and no per-connector fan-out") {
    for {
      asked <- Ref.of[IO, List[String]](Nil)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val line = s"${request.method.method} ${request.uri.toString}"
          asked
            .update(_ :+ line)
            .as(
              ResponseStub.adjust(
                """["elastic-sink","orders-source","archive-sink"]""",
                StatusCode.Ok
              ): sttp.client4.Response[StubBody]
            )
        }
      client = new ConnectHttp[IO](
        backend,
        SafeUrl.unsafe("http://gateway.internal/connect"),
        payments,
        ConnectCredentials.anonymous[IO]
      )
      result <- client.probe
      calls <- asked.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(calls.size, 1, clue = calls)
      assert(calls.head.startsWith("GET "), clue = calls)
      assert(calls.head.endsWith("/connectors"), clue = calls)
      assert(!calls.head.contains("expand="), clue = calls)
    }
  }

  test("probe accepts empty array and JSON object responses and rejects non-JSON or primitive bodies") {
    for {
      emptyArray <- worker { case "/connectors" => (StatusCode.Ok, "[]") }.probe
      objDoc <- worker { case "/connectors" => (StatusCode.Ok, "{}") }.probe
      notJson <- worker { case "/connectors" => (StatusCode.Ok, "<html>bad gateway</html>") }.probe
      primitive <- worker { case "/connectors" => (StatusCode.Ok, "\"yes\"") }.probe
      number <- worker { case "/connectors" => (StatusCode.Ok, "42") }.probe
    } yield {
      assertEquals(emptyArray, Right(()))
      assertEquals(objDoc, Right(()))
      assertEquals(notJson.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assertEquals(primitive.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assertEquals(number.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
    }
  }

  test("probe classifies 409 rebalancing, 401 auth, 404 wrong address, and oversized responses") {
    for {
      rebal <- worker { case "/connectors" => (StatusCode.Conflict, rebalanceBody) }.probe
      unauth <- worker { case "/connectors" => (StatusCode.Unauthorized, "") }.probe
      missing <- worker { case "/never" => (StatusCode.Ok, "[]") }.probe
      oversized <- {
        val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ =>
            IO.pure(
              ResponseStub
                .adjust("[" + "\"a\"," * 50 + "\"b\"]", StatusCode.Ok): sttp.client4.Response[StubBody]
            )
          )
        new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO], 32L).probe
      }
    } yield {
      assertEquals(rebal.left.map(_.code), Left(ErrorCode.ConnectRebalancing))
      assertEquals(unauth.left.map(_.code), Left(ErrorCode.UpstreamAuth))
      assertEquals(missing.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assert(missing.left.exists(_.message.contains("GET /connectors")))
      assertEquals(oversized.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assert(oversized.left.exists(_.message.contains("32-byte limit")))
    }
  }

  test("errorFrom redacts URL userinfo, strips control characters, and bounds huge upstream error messages") {
    val secretMsg =
      "failed calling https://admin:super@secret@connect.internal:8083/connectors\r\n" +
        "\u001b[31mforged\u0085line\u2028break\u2029" + ("a" * 2000)
    val secretJson = io.circe.Json.obj("message" -> io.circe.Json.fromString(secretMsg)).noSpaces
    val controlOnlyJson =
      io.circe.Json.obj("message" -> io.circe.Json.fromString("\r\n\t\u0000\u0085\u2028")).noSpaces

    for {
      from500 <- worker { case "/connectors" => (StatusCode.InternalServerError, secretJson) }.connectors
      from409 <- worker { case "/connectors" => (StatusCode.Conflict, secretJson) }.connectors
      controlOnly500 <- worker { case "/connectors" =>
        (StatusCode.InternalServerError, controlOnlyJson)
      }.connectors
      controlOnly409 <- worker { case "/connectors" => (StatusCode.Conflict, controlOnlyJson) }.connectors
    } yield {
      List(from500, from409).foreach {
        case Left(error) =>
          assert(!error.message.contains("super@secret"), error.message)
          assert(!error.message.contains("admin:"), error.message)
          assert(error.message.contains("https://***@connect.internal:8083/connectors"), error.message)
          assert(error.message.endsWith("..."), error.message)
          assert(
            error.message.length <= 600,
            s"unbounded error message (${error.message.length}): ${error.message}"
          )
          assert(
            !error.message.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
            error.message
          )
        case Right(facts) => fail(s"expected error, got $facts")
      }
      // Control-only message is treated as absent detail rather than appending blank ": ".
      assertEquals(controlOnly500, Left(InfrastructureError.Upstream("kafka-connect.payments", 500)))
      assertEquals(
        controlOnly409,
        Left(
          ApplicationError.Refused(
            ErrorCode.ConnectRebalancing,
            "the Kafka Connect cluster 'payments' is rebalancing and cannot answer yet"
          )
        )
      )
    }
  }

  test(
    "perConnector aborts immediately and returns Left(UpstreamAuth) on malformed OAuth and misconfigured OAuth credentials"
  ) {
    val names = (1 to 16).toList.map(n => f"connector-$n%02d")
    val listBody = io.circe.Json.arr(names.map(io.circe.Json.fromString)*).noSpaces
    val oauthConfig = new kui.config.UpstreamAuthConfig.OAuth(
      tokenEndpoint = SafeUrl.unsafe("https://auth.internal/oauth/token"),
      clientId = "kui-connect",
      clientSecret = kui.kernel.Secret("client-secret"),
      scope = None
    )

    val malformedTokenBackend: Backend[IO] =
      BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.pure(
            ResponseStub
              .adjust("""{"not_access_token":true}""", StatusCode.Ok): sttp.client4.Response[StubBody]
          )
        )

    def runWith(label: String, statusCreds: ConnectCredentials[IO]): IO[Unit] =
      for {
        authCalls <- Ref.of[IO, Int](0)
        statusCalls <- Ref.of[IO, Int](0)
        credentials: ConnectCredentials[IO] = request => {
          val path = "/" + request.uri.path.mkString("/")
          if path == "/connectors" then IO.pure(Right(request))
          else authCalls.update(_ + 1) *> statusCreds.authenticate(request)
        }
        backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { request =>
            val path = "/" + request.uri.path.mkString("/")
            if path == "/connectors" then
              IO.pure(ResponseStub.adjust(listBody, StatusCode.Ok): sttp.client4.Response[StubBody])
            else
              statusCalls
                .update(_ + 1)
                .as(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody])
          }
        result <- new ConnectHttp[IO](backend, base, payments, credentials).connectors
        authed <- authCalls.get
        called <- statusCalls.get
      } yield {
        assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamAuth), clue = s"$label -> $result")
        assert(
          result.left.exists(_.isInstanceOf[InfrastructureError.Remote]),
          clue = s"$label should exercise Remote(UpstreamAuth), got $result"
        )
        assert(authed < names.size, clue = s"$label fanned out $authed/${names.size} auth attempts")
        assertEquals(called, 0, clue = s"$label should not send unauthenticated status calls")
      }

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- ConnectCredentials
        .oauth[IO](oauthConfig, malformedTokenBackend, logger)
        .use(creds => runWith("malformed OAuth token response", creds))
      _ <- ConnectCredentials
        .fromConfig[IO](oauthConfig, tokenBackend = None, logger)
        .use(creds => runWith("misconfigured OAuth credentials", creds))
    } yield ()
  }

  test(
    "ConnectHttp.send recovers from credentials.authenticate failures without escaping or leaking secrets"
  ) {
    val secretCanary = "https://oauth:super-secret@auth.internal/token"
    val authErr = InfrastructureError.AuthFailed(ConnectCredentials.TokenUpstreamName)
    val dummyBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody]))

    val upstreamFailCreds: ConnectCredentials[IO] = _ => IO.raiseError(UpstreamFailure(authErr))
    val asyncRuntimeCreds: ConnectCredentials[IO] =
      _ => IO.raiseError(new IllegalStateException(s"failed contacting $secretCanary"))
    val syncThrowCreds: ConnectCredentials[IO] =
      _ => throw new IllegalArgumentException(s"bad token config $secretCanary")

    for {
      fromUpstream <- new ConnectHttp[IO](dummyBackend, base, payments, upstreamFailCreds).connectors.attempt
      fromAsync <- new ConnectHttp[IO](dummyBackend, base, payments, asyncRuntimeCreds).connectors.attempt
      fromSync <- new ConnectHttp[IO](dummyBackend, base, payments, syncThrowCreds).connectors.attempt
    } yield {
      assertEquals(fromUpstream, Right(Left(authErr)))
      fromAsync match {
        case Right(Left(InfrastructureError.Unreachable(upstream, cause))) =>
          assertEquals(upstream, ConnectHttp.upstreamName(payments))
          assertEquals(cause, "IllegalStateException")
          assert(!cause.contains("super-secret"), cause)
        case other => fail(s"expected isolated Unreachable from async credentials error, got $other")
      }
      fromSync match {
        case Right(Left(InfrastructureError.Unreachable(upstream, cause))) =>
          assertEquals(upstream, ConnectHttp.upstreamName(payments))
          assertEquals(cause, "IllegalArgumentException")
          assert(!cause.contains("super-secret"), cause)
        case other => fail(s"expected isolated Unreachable from sync credentials error, got $other")
      }
    }
  }

  test(
    "legacy restart succeeds when a pre-3.0 connector status omits the tasks key and rejects invalid tasks"
  ) {
    val pausedStatusNoTasks =
      """{"name":"elastic-sink","connector":{"state":"PAUSED","worker_id":"10.0.0.1:8083"}}"""

    val okCase = Ref.of[IO, List[String]](Nil).flatMap { asked =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val path = "/" + request.uri.path.mkString("/")
          val body = path match {
            case "/" => """{"version":"2.8.0"}"""
            case "/connectors/elastic-sink/status" => pausedStatusNoTasks
            case _ => ""
          }
          asked
            .update(_ :+ s"${request.method.method} $path")
            .as(ResponseStub.adjust(body, StatusCode.Ok): sttp.client4.Response[StubBody])
        }

      for {
        result <- new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
          .operate(elastic, ConnectorOperation.Restart)
        calls <- asked.get
      } yield {
        assertEquals(result, Right(()))
        assertEquals(
          calls,
          List("GET /", "GET /connectors/elastic-sink/status", "POST /connectors/elastic-sink/restart")
        )
      }
    }

    val invalidTasksCases = List(
      """{"name":"elastic-sink","connector":{"state":"PAUSED"},"tasks":null}""",
      """{"name":"elastic-sink","connector":{"state":"PAUSED"},"tasks":"none"}""",
      """{"name":"elastic-sink","connector":{"state":"PAUSED"},"tasks":[{"id":-1}]}"""
    ).traverse_ { badStatus =>
      Ref.of[IO, List[String]](Nil).flatMap { asked =>
        val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { request =>
            val path = "/" + request.uri.path.mkString("/")
            val body = if path == "/" then """{"version":"2.8.0"}""" else badStatus
            asked
              .update(_ :+ request.method.method)
              .as(ResponseStub.adjust(body, StatusCode.Ok): sttp.client4.Response[StubBody])
          }

        for {
          answer <- new ConnectHttp[IO](backend, base, payments, ConnectCredentials.anonymous[IO])
            .operate(elastic, ConnectorOperation.Restart)
          methods <- asked.get
        } yield {
          assertEquals(answer.left.map(_.code), Left(ErrorCode.UpstreamUnavailable), clue = badStatus)
          assertEquals(methods, List("GET", "GET"), clue = badStatus)
        }
      }
    }

    okCase *> invalidTasksCases
  }

  test("sanitizeDetail redacts split-authority URL credentials while preserving benign @ paths") {
    val splitCredential = "failed calling https://ops:pa/ss?w#ord@connect.internal:8083/connectors"
    val sanitized = ConnectHttp.sanitizeDetail(splitCredential).getOrElse(fail("expected detail"))
    assert(!sanitized.contains("pa/ss"), sanitized)
    assert(!sanitized.contains("w#ord"), sanitized)
    assertEquals(sanitized, "failed calling https://***@connect.internal:8083/connectors")

    val benign = "https://connect.internal:8083/connectors/a@b"
    assertEquals(ConnectHttp.sanitizeDetail(benign), Some(benign))
  }
}
