package kui.connect.api

import cats.effect.IO
import cats.syntax.all.*
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.MeterProvider

import kui.connect.application.{ConnectUseCases, ConnectorOperationSink, MutationGuard}
import kui.connect.contract.ConnectEndpoints
import kui.connect.domain.{ConnectorFacts, ConnectorOperation}
import kui.contracts.capability.{ClusterCapability, ServiceCapabilities}
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.kernel.ClusterId
import kui.security.rbac.*
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The four routes, answered end to end: the interceptor chain, the principal check, the permission guard,
  * the use case, the worker and the mapping onto the wire.
  */
final class ConnectRoutesSuite extends CatsEffectSuite {

  import ConnectTestServer.*

  /** A policy granting `operator` the named Connect actions on the Connect cluster called `payments`.
    *
    * The pattern matters: `Resource.Connect` is a *named* resource, so a grant always carries one, and a
    * requirement that named no Connect cluster could never be covered by it.
    */
  private def policy(pattern: String, actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = operator,
          clusters = Set(cluster, readOnly),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Connect,
              Some(ResourcePattern.compile(pattern).getOrElse(ResourcePattern.Everything)),
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  /** The `connect` of every worker row in a connector list response, in the order the body lists them. */
  private def listedConnects(response: sttp.client4.Response[String]): List[String] =
    body(response).hcursor
      .downField("connectors")
      .downField("data")
      .downField("workers")
      .values
      .toList
      .flatten
      .flatMap(_.hcursor.get[String]("connect").toOption)

  test("the connector list answers 200 with one section per configured Connect cluster") {
    resource().use(get(_, connectorsPath(cluster))).map { response =>
      val section = body(response).hcursor.downField("connectors")

      assertEquals(response.code.code, 200, response.body)
      assertEquals(section.get[String]("status"), Right("ok"))

      val workers = section.downField("data").downField("workers")

      assertEquals(workers.downN(0).get[String]("connect"), Right("payments"))
      assertEquals(
        workers
          .downN(0)
          .downField("connectors")
          .downField("data")
          .downField("items")
          .downN(0)
          .get[String]("name"),
        Right("elastic-sink")
      )
    }
  }

  test("every task's state reaches the wire, with the worker's own trace on the one that failed") {
    resource().use(get(_, connectorsPath(cluster))).map { response =>
      val connector = body(response).hcursor
        .downField("connectors")
        .downField("data")
        .downField("workers")
        .downN(0)
        .downField("connectors")
        .downField("data")
        .downField("items")
        .downN(0)

      assertEquals(connector.downField("tasks").downN(0).get[String]("state"), Right("RUNNING"))
      assertEquals(connector.downField("tasks").downN(1).get[String]("state"), Right("FAILED"))
      assertEquals(connector.get[Int]("runningTasks"), Right(1))
      assertEquals(connector.get[Int]("taskCount"), Right(2))
      assertEquals(connector.get[Boolean]("failed"), Right(true))
      assertEquals(
        connector.downField("tasks").downN(1).get[String]("reason"),
        Right("org.apache.kafka.connect.errors.ConnectException: connection refused to es-01:9200")
      )
    }
  }

  test("a deployment with no Connect address answers not_configured with a 200") {
    // The required case, end to end. Not a 404 and not an empty list: a deployment that never intended to
    // run Kafka Connect is not a broken one, and ADR-032's rule is that the browser hides the row.
    resource().use(get(_, connectorsPath(bare))).map { response =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(
        body(response).hcursor.downField("connectors").get[String]("status"),
        Right("not_configured")
      )
      assert(!response.body.contains("\"workers\""), response.body)
    }
  }

  test("a cluster KUI has never heard of is a 404 rather than an empty screen") {
    resource().use(get(_, connectorsPath(kui.kernel.ClusterId.unsafe("nowhere")))).map { response =>
      assertEquals(response.code.code, 404, response.body)
      assert(response.body.contains("KUI-CLUSTER-NOT-FOUND"), response.body)
    }
  }

  test("a rebalancing worker answers 200 with a STARTING section, not a failure") {
    resource(answer = Left(rebalancing)).use(get(_, connectorsPath(cluster))).map { response =>
      val worker = body(response).hcursor
        .downField("connectors")
        .downField("data")
        .downField("workers")
        .downN(0)
        .downField("connectors")

      assertEquals(response.code.code, 200, response.body)
      assertEquals(worker.get[String]("status"), Right("unavailable"))
      assertEquals(worker.get[String]("reason"), Right("STARTING"))
      assert(worker.get[String]("message").getOrElse("").contains("rebalancing"), response.body)
    }
  }

  test("a restart a principal without CONNECT:RESTART asks for is refused before the worker is called") {
    // The required case, and the order is the claim. `SecuredRoutes` runs the guard between "who is this"
    // and "do the work", so a caller holding only `VIEW` never reaches the worker at all — which is why
    // the fixture counts the calls the worker was asked to make rather than reading a state back.
    //
    // `CONNECT:RESTART` is the alias an operator's file spells for `Action.ConnectOperate`, which is what
    // the endpoint declares; `Action.fromWire` maps the two, and `ConnectContractSuite` is the only case
    // in the repository that asserts that mapping.
    resource(rbac = policy("payments", Action.ConnectView)).use { rig =>
      for {
        response <- post(rig, operationPath(cluster, "payments", "elastic-sink", "restart"), Set(operator))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(response.code.code, 403, response.body)
        assert(response.body.contains("KUI-FORBIDDEN"), response.body)
        assertEquals(asked, Nil, clue = "the worker was called despite the refusal")
      }
    }
  }

  test("a principal holding CONNECT:OPERATE on that Connect cluster restarts it") {
    resource(rbac = policy("payments", Action.ConnectOperate, Action.ConnectView)).use { rig =>
      for {
        response <- post(rig, operationPath(cluster, "payments", "elastic-sink", "restart"), Set(operator))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(asked, List((elastic, ConnectorOperation.Restart)))
        assertEquals(
          body(response).hcursor.get[String]("operation"),
          Right(ConnectEndpoints.RestartOperation)
        )
        assertEquals(body(response).hcursor.get[String]("connect"), Right("payments"))
      }
    }
  }

  test("a grant on another Connect cluster's name does not carry to this one") {
    // The reason the requirement is named by the path parameter rather than unnamed: a grant is written
    // over a pattern, and `payments` must not let somebody restart `analytics`.
    resource(rbac = policy("analytics", Action.ConnectOperate, Action.ConnectView)).use { rig =>
      for {
        response <- post(rig, operationPath(cluster, "payments", "elastic-sink", "pause"), Set(operator))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(response.code.code, 403, response.body)
        assertEquals(asked, Nil)
      }
    }
  }

  test(
    "a CONNECTOR:OPERATE grant on <connect>/<connector> allows operating that connector and refuses others"
  ) {
    val connectorPolicy = RbacPolicy(
      roles = List(
        Role(
          name = operator,
          clusters = Set(cluster, readOnly),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Connector,
              Some(ResourcePattern.compile("payments/elastic-sink").getOrElse(ResourcePattern.Everything)),
              Set(Action.ConnectorOperate)
            )
          )
        )
      ),
      defaultRole = None
    )

    resource(rbac = connectorPolicy).use { rig =>
      for {
        allowed <- post(rig, operationPath(cluster, "payments", "elastic-sink", "restart"), Set(operator))
        denied <- post(rig, operationPath(cluster, "payments", "other-sink", "restart"), Set(operator))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(allowed.code.code, 200, allowed.body)
        assertEquals(denied.code.code, 403, denied.body)
        assertEquals(asked, List((elastic, ConnectorOperation.Restart)))
      }
    }
  }

  test("a pause on a read-only cluster is refused at the guard and the worker is never called") {
    // Two layers refuse this and the outer one wins. `RbacGuard.fromPolicy` is given the deployment's
    // read-only flags and refuses an *altering* action on a read-only cluster before the route's logic runs
    // at all; `MutationGuard`'s `KUI-READ-ONLY` is the refusal behind it, asserted in `MutationGuardSuite`
    // where no permission guard stands in front. Both are the decision `Action.ConnectOperate.isAlter`
    // encodes, and what matters here is that neither reaches the worker.
    resource(rbac = policy("payments", Action.ConnectOperate, Action.ConnectView)).use { rig =>
      for {
        response <- post(rig, operationPath(readOnly, "payments", "elastic-sink", "pause"), Set(operator))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(response.code.code, 403, response.body)
        assertEquals(asked, Nil)
      }
    }
  }

  test("a Connect cluster name the service could never address is a 400 naming the parameter") {
    val tooLong = "c" * 300

    resource().use { rig =>
      for {
        response <- post(rig, operationPath(cluster, tooLong, "elastic-sink", "pause"))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(response.code.code, 400, response.body)
        assert(response.body.contains(ConnectEndpoints.ConnectNameParam), response.body)
        assertEquals(asked, Nil)
      }
    }
  }

  test("dot-segment, delimiter, blank, and control-char connector names fail with 400 before the worker") {
    val encodedBadConnectors = List(
      "%2e",
      "%2e%2e",
      "a%2fb",
      "a%5cb",
      "a%3fb",
      "a%23b",
      "a%00b",
      "a%0ab",
      "%20%20"
    )

    resource().use { rig =>
      for {
        _ <- encodedBadConnectors.traverse_ { encoded =>
          List("pause", "resume", "restart").traverse_ { verb =>
            post(rig, operationPath(cluster, "payments", encoded, verb)).map { response =>
              assertEquals(response.code.code, 400, s"$encoded/$verb: ${response.body}")
              assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
              assert(response.body.contains(ConnectEndpoints.ConnectorNameParam), response.body)
            }
          }
        }
        asked <- rig.worker.asked.get
      } yield assertEquals(asked, Nil)
    }
  }

  test("a legitimate dotted connector name like orders.v1-sink is accepted by operation routes") {
    resource().use { rig =>
      for {
        response <- post(rig, operationPath(cluster, "payments", "orders.v1-sink", "pause"))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(
          asked,
          List((kui.kernel.ConnectorName.unsafe("orders.v1-sink"), ConnectorOperation.Pause))
        )
      }
    }
  }

  test("a Connect cluster this deployment does not configure is a 501 and reaches no worker") {
    resource().use { rig =>
      for {
        response <- post(rig, operationPath(cluster, "ghost", "elastic-sink", "resume"))
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(response.code.code, 501, response.body)
        assert(response.body.contains("KUI-UNSUPPORTED"), response.body)
        assertEquals(asked, Nil)
      }
    }
  }

  test("each of the three verbs reaches the worker as its own operation") {
    resource().use { rig =>
      for {
        _ <- post(rig, operationPath(cluster, "payments", "elastic-sink", "pause"))
        _ <- post(rig, operationPath(cluster, "payments", "elastic-sink", "resume"))
        _ <- post(rig, operationPath(cluster, "payments", "elastic-sink", "restart"))
        asked <- rig.worker.asked.get
      } yield assertEquals(
        asked.map(_._2),
        List(ConnectorOperation.Pause, ConnectorOperation.Resume, ConnectorOperation.Restart)
      )
    }
  }

  test("an unsigned caller is refused before anything is read") {
    resource().use { rig =>
      for {
        response <- sttp.client4.basicRequest
          .get(address(connectorsPath(cluster)))
          .response(sttp.client4.asStringAlways)
          .send(rig.backend)
        reads <- rig.worker.reads.get
      } yield {
        assertEquals(response.code.code, 401, response.body)
        assertEquals(reads, 0)
      }
    }
  }

  test("a worker that is unreachable costs one row and answers 200") {
    val unreachable = kui.kernel.error.InfrastructureError.Unreachable("kafka-connect.payments", "refused")

    resource(answer = Left(unreachable)).use(get(_, connectorsPath(cluster))).map { response =>
      val worker = body(response).hcursor
        .downField("connectors")
        .downField("data")
        .downField("workers")
        .downN(0)
        .downField("connectors")

      assertEquals(response.code.code, 200, response.body)
      assertEquals(worker.get[String]("status"), Right("unavailable"))
      assertEquals(worker.get[String]("reason"), Right("UPSTREAM_UNAVAILABLE"))
    }
  }

  test("a worker that answered and named no connectors draws no zero of its own") {
    // "The worker answered and there is nothing running" is an `ok` section with an empty list, which is a
    // different document from a worker that could not be asked. The screen's sentence is the browser's;
    // what this asserts is that the two are distinguishable.
    resource(answer = Right(ConnectorFacts.complete(Nil))).use(get(_, connectorsPath(cluster))).map {
      response =>
        val worker = body(response).hcursor
          .downField("connectors")
          .downField("data")
          .downField("workers")
          .downN(0)
          .downField("connectors")

        assertEquals(worker.get[String]("status"), Right("ok"))
        assertEquals(worker.downField("data").get[List[String]]("unreadable"), Right(Nil))
        assertEquals(
          worker.downField("data").downField("items").as[List[io.circe.Json]].map(_.size),
          Right(0)
        )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Visibility: the list filters by CONNECT:VIEW rather than refusing (ADR-021)
  // -----------------------------------------------------------------------------------------------

  test("a CONNECT:VIEW grant on analytics lists analytics alone, and the payments worker is never asked") {
    // The defect: the list ignored the principal and read every worker, so a grant written over
    // `analytics` handed the caller every `payments` connector, its worker ids and the worker's verbatim
    // failure traces — while the writes, scoped by the same name, refused that caller `payments`.
    resource(rbac = policy("analytics", Action.ConnectView), withAnalytics = true).use { rig =>
      for {
        response <- get(rig, connectorsPath(cluster), Set(operator))
        paymentsReads <- rig.worker.reads.get
        analyticsReads <- rig.analyticsWorker.reads.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(listedConnects(response), List("analytics"), response.body)
        assert(response.body.contains("clickstream-source"), response.body)

        // Nothing of the hidden worker's answer: not its connector, its trace or its worker ids.
        List("\"payments\"", "elastic-sink", "es-01:9200", "10.0.0.1:8083", "10.0.0.2:8083").foreach {
          leaked => assert(!response.body.contains(leaked), clue = s"$leaked leaked: ${response.body}")
        }
        assertEquals(
          paymentsReads,
          0,
          clue = "the payments worker was asked on behalf of a caller who may not see it"
        )
        assertEquals(analyticsReads, 1)
      }
    }
  }

  test("a CONNECT:VIEW grant on payments does not list analytics") {
    resource(rbac = policy("payments", Action.ConnectView), withAnalytics = true).use { rig =>
      for {
        response <- get(rig, connectorsPath(cluster), Set(operator))
        paymentsReads <- rig.worker.reads.get
        analyticsReads <- rig.analyticsWorker.reads.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(listedConnects(response), List("payments"), response.body)
        assert(!response.body.contains("clickstream-source"), response.body)
        assert(!response.body.contains("warehouse-01"), response.body)
        assertEquals(paymentsReads, 1)
        assertEquals(analyticsReads, 0)
      }
    }
  }

  test("a caller who may see none of a cluster's Connect clusters is answered not_configured") {
    // Neither a 403 nor an empty `ok` list: both would tell the caller that something they may not see
    // exists. `not_configured` is what a cluster with no Kafka Connect answers, so the two read the same.
    resource(rbac = policy("analytics", Action.ConnectView)).use { rig =>
      for {
        response <- get(rig, connectorsPath(cluster), Set(operator))
        reads <- rig.worker.reads.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(
          body(response).hcursor.downField("connectors").get[String]("status"),
          Right("not_configured"),
          response.body
        )
        assert(!response.body.contains("\"workers\""), response.body)
        assert(!response.body.contains("elastic-sink"), response.body)
        assertEquals(reads, 0, clue = "a worker the caller may not see was asked")
      }
    }
  }

  test("a role that only operates payments still sees it, because OPERATE implies VIEW") {
    resource(rbac = policy("payments", Action.ConnectOperate), withAnalytics = true).use { rig =>
      get(rig, connectorsPath(cluster), Set(operator)).map { response =>
        assertEquals(response.code.code, 200, response.body)
        assertEquals(listedConnects(response), List("payments"), response.body)
      }
    }
  }

  test("a pattern grant covering both Connect clusters lists both, in configuration order") {
    resource(rbac = policy("*", Action.ConnectView), withAnalytics = true).use { rig =>
      get(rig, connectorsPath(cluster), Set(operator)).map { response =>
        assertEquals(response.code.code, 200, response.body)
        assertEquals(listedConnects(response), List("payments", "analytics"), response.body)
      }
    }
  }

  test("a deployment without roles lists every configured Connect cluster, as it always did") {
    resource(withAnalytics = true).use { rig =>
      for {
        response <- get(rig, connectorsPath(cluster))
        paymentsReads <- rig.worker.reads.get
        analyticsReads <- rig.analyticsWorker.reads.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(listedConnects(response), List("payments", "analytics"), response.body)
        assertEquals((paymentsReads, analyticsReads), (1, 1))
      }
    }
  }

  test("the guard-less overload is kept and still serves the same four routes") {
    // Source compatibility: a caller built against `ConnectRoutes(connect, secured)` still compiles, and
    // gets every route the guard-aware overload serves.
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.connect")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
    } yield {
      val sources = new Source(Map.empty)
      val useCases = ConnectUseCases.make[IO](
        sources,
        MutationGuard.make[IO](sources, ConnectorOperationSink.noop[IO], logger)
      )
      val secured = ConnectApi.Securing[IO](codec, rejections, logger, RbacGuard.allowAll[IO])

      assertEquals(
        ConnectRoutes[IO](useCases, secured).map(_.showPathTemplate()),
        ConnectRoutes[IO](useCases, secured, RbacGuard.allowAll[IO]).map(_.showPathTemplate())
      )
    }
  }

  test("the guard-less overload enforces CONNECT:VIEW visibility from SecuredRoutes's RbacGuard") {
    import cats.effect.Ref
    import sttp.client4.impl.cats.implicits.*
    import sttp.client4.testing.BackendStub
    import sttp.tapir.server.stub4.TapirStubInterpreter

    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.connect")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- ConnectApi.interceptors[IO](kui.observability.Telemetry.noop[IO], rejections, logger)
      paymentsAsked <- Ref.of[IO, List[(kui.kernel.ConnectorName, ConnectorOperation)]](Nil)
      paymentsReads <- Ref.of[IO, Int](0)
      paymentsWorker = new CountingWorker(
        Right(ConnectorFacts.complete(List(connector()))),
        paymentsAsked,
        paymentsReads
      )
      analyticsAsked <- Ref.of[IO, List[(kui.kernel.ConnectorName, ConnectorOperation)]](Nil)
      analyticsReads <- Ref.of[IO, Int](0)
      analyticsWorker = new CountingWorker(
        Right(ConnectorFacts.complete(List(analyticsConnector))),
        analyticsAsked,
        analyticsReads
      )
      sources = new Source(
        Map((cluster, payments) -> paymentsWorker, (cluster, analytics) -> analyticsWorker),
        List(payments, analytics)
      )
      useCases = ConnectUseCases.make[IO](
        sources,
        MutationGuard.make[IO](sources, ConnectorOperationSink.noop[IO], logger)
      )
      permissions = RbacGuard.fromPolicy[IO](
        policy("analytics", Action.ConnectView),
        id => ClusterFlags(id == readOnly),
        logger
      )
      secured = ConnectApi.Securing[IO](codec, rejections, logger, permissions)
      // Built through the 2-arg overload without passing `permissions` a second time.
      routes = ConnectRoutes[IO](useCases, secured)
      backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      rig = Rig(backend, paymentsWorker, routes, analyticsWorker)
      response <- get(rig, connectorsPath(cluster), Set(operator))
      pReads <- paymentsReads.get
      aReads <- analyticsReads.get
    } yield {
      assertEquals(response.code.code, 200, response.body)
      assertEquals(listedConnects(response), List("analytics"), response.body)
      assert(!response.body.contains("elastic-sink"), response.body)
      assertEquals(pReads, 0, "payments worker must not be called when SecuredRoutes's guard hides it")
      assertEquals(aReads, 1)
    }
  }

  test("slash, dot-segment, blank, and control-char connect names fail with 400 at decode boundary") {
    val encodedBadConnects = List(
      "%2e",
      "%2e%2e",
      "payments%2fanalytics",
      "a%5cb",
      "a%3fb",
      "a%23b",
      "a%00b",
      "a%0ab",
      "%20%20"
    )

    resource(rbac = policy("*", Action.ConnectOperate)).use { rig =>
      for {
        _ <- encodedBadConnects.traverse_ { encoded =>
          post(rig, operationPath(cluster, encoded, "elastic-sink", "pause"), Set(operator)).map { response =>
            assertEquals(response.code.code, 400, s"$encoded: ${response.body}")
            assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
            assert(response.body.contains(ConnectEndpoints.ConnectNameParam), response.body)
          }
        }
        asked <- rig.worker.asked.get
      } yield assertEquals(asked, Nil)
    }
  }

  test(
    "unauthenticated operation requests return 401 and path decode failures satisfy answersDecodeFailure"
  ) {
    import sttp.tapir.server.interceptor.DecodeFailureContext
    import sttp.tapir.{DecodeResult, EndpointInput}

    def pathCaptures(input: EndpointInput[?]): List[EndpointInput.PathCapture[?]] =
      input match {
        case capture: EndpointInput.PathCapture[?] => List(capture)
        case EndpointInput.Pair(left, right, _, _) => pathCaptures(left) ++ pathCaptures(right)
        case EndpointInput.MappedPair(wrapped, _) => pathCaptures(wrapped)
        case _ => Nil
      }

    // Gateway SessionMiddleware relies on ErrorInterceptor.answersDecodeFailure(ctx) == true to
    // enforce 401-before-400 on malformed connectName/connectorName path captures.
    val dummyRequest = new sttp.tapir.model.ServerRequest {
      def protocol: String = "HTTP/1.1"
      def connectionInfo: sttp.tapir.model.ConnectionInfo =
        sttp.tapir.model.ConnectionInfo(None, None, None)
      def underlying: Any = ()
      def pathSegments: List[String] = Nil
      def queryParameters: sttp.model.QueryParams = sttp.model.QueryParams.apply()
      def method: sttp.model.Method = sttp.model.Method.POST
      def uri: sttp.model.Uri = address(operationPath(cluster, "payments%2fevil", "%2e%2e", "pause"))
      def headers: scala.collection.immutable.Seq[sttp.model.Header] = Nil
      def attribute[T](k: sttp.tapir.AttributeKey[T]): Option[T] = None
      def attribute[T](k: sttp.tapir.AttributeKey[T], v: T): sttp.tapir.model.ServerRequest = this
      def withUnderlying(underlying: Any): sttp.tapir.model.ServerRequest = this
    }

    ConnectEndpoints.writes.foreach { ep =>
      val captures = pathCaptures(ep.input).flatMap(c => c.name.map(_ -> c)).toMap
      List(ConnectEndpoints.ConnectNameParam, ConnectEndpoints.ConnectorNameParam).foreach { param =>
        val capture = captures(param)
        capture.codec.decode("payments/evil") match {
          case failure: DecodeResult.Failure =>
            val ctx = DecodeFailureContext(ep, capture, failure, dummyRequest)
            assert(
              kui.http.ErrorInterceptor.answersDecodeFailure(ctx),
              clue =
                s"${ep.info.name} $param must trigger answersDecodeFailure so gateway returns 401 before 400"
            )
          case other => fail(s"expected decode failure for $param, got $other")
        }
      }
    }

    resource().use { rig =>
      val validPath = operationPath(cluster, "payments", "elastic-sink", "pause")
      for {
        missingPrincipal <- sttp.client4.basicRequest
          .post(address(validPath))
          .header(kui.contracts.HttpHeaders.Csrf, "test-csrf")
          .response(sttp.client4.asStringAlways)
          .send(rig.backend)
        badPrincipal <- sttp.client4.basicRequest
          .post(address(validPath))
          .header(kui.contracts.KuiEndpoint.PrincipalHeader, "not-a-valid-jws")
          .header(kui.contracts.HttpHeaders.Csrf, "test-csrf")
          .response(sttp.client4.asStringAlways)
          .send(rig.backend)
        asked <- rig.worker.asked.get
      } yield {
        assertEquals(missingPrincipal.code.code, 401, missingPrincipal.body)
        assertEquals(body(missingPrincipal).hcursor.get[String]("code"), Right("KUI-UNAUTHENTICATED"))
        assertEquals(badPrincipal.code.code, 401, badPrincipal.body)
        assertEquals(body(badPrincipal).hcursor.get[String]("code"), Right("KUI-UNAUTHENTICATED"))
        assertEquals(asked, Nil)
      }
    }
  }

  test("capabilityDocument falls back to empty clusters even when report and logger both fail or throw") {
    val throwingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new RuntimeException("sync log sink failure")
      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

    val asyncFailCaps: ConnectCapabilities[IO] = new ConnectCapabilities[IO] {
      def report: IO[Map[ClusterId, ClusterCapability]] = IO.raiseError(new RuntimeException("async boom"))
    }
    val syncThrowCaps: ConnectCapabilities[IO] = new ConnectCapabilities[IO] {
      def report: IO[Map[ClusterId, ClusterCapability]] = throw new RuntimeException("sync boom")
    }

    val expected = ServiceCapabilities(ConnectApi.Id, Map.empty)
    val loggers = List(
      new FailingStructuredLogger[IO](new RuntimeException("async logger failure")),
      throwingLogger
    )

    loggers.traverse_ { brokenLogger =>
      for {
        fromAsync <- ConnectApi.capabilityDocument[IO](asyncFailCaps, brokenLogger)
        fromSync <- ConnectApi.capabilityDocument[IO](syncThrowCaps, brokenLogger)
      } yield {
        assertEquals(fromAsync, expected)
        assertEquals(fromSync, expected)
      }
    }
  }
}
