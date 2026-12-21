package kui.http

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.{Deferred, ExitCode, IO, Ref, Resource}
import cats.syntax.all.*
import munit.CatsEffectSuite
import org.typelevel.log4cats.{SelfAwareStructuredLogger, StructuredLogger}
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit
import org.typelevel.otel4s.trace.Tracer
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.client4.{asStringAlways, basicRequest}
import sttp.model.Uri
import sttp.tapir.*

import kui.config.{
  ConfigErrors,
  ConfigProblem,
  ConfigSourceName,
  KuiConfig,
  PrincipalKeyConfig,
  ServerConfig,
  UrlPolicy
}
import kui.http.principal.ProcessPrincipalCodec
import kui.kernel.{Host, Port, Secret}
import kui.observability.{ContextKeys, KuiInterceptors, Telemetry}
import kui.security.PrincipalCodec
import kui.testkit.fakes.FailingStructuredLogger

/** The slice of a loaded configuration the process shell reads, and the one field in it that is a
  * deployment-wide contract rather than a local setting.
  *
  * `ServiceMain` is constructed by six `Main` objects and by no suite anywhere, so `ProcessConfig.from` —
  * nine words that decide whether a service can verify anything the gateway signed — was executed by no case:
  * replacing `config.gateway.principalKeys` with `Nil` left 822 cases over eight `libs` modules green, and a
  * service built that way accepts no principal at all and answers `401 KUI-UNAUTHENTICATED` to every request
  * the gateway forwards.
  *
  * The reason it is easy to get wrong is written in the source: the keys are read from
  * `kui.gateway.principalKeys`, which *looks* like a gateway setting and is in fact the shared key set of one
  * deployment — the gateway signs with the newest key whose `notBefore` has passed and every service accepts
  * any key in the set, which is what makes a rotation a rolling change rather than an outage.
  */
final class ServiceMainConfigSuite extends CatsEffectSuite {

  private val keys: List[PrincipalKeyConfig] = List(
    PrincipalKeyConfig("k-2025", Secret("older"), Instant.parse("2025-01-01T00:00:00Z")),
    PrincipalKeyConfig("k-2026", Secret("newer"), Instant.parse("2026-01-01T00:00:00Z"))
  )

  private val config: KuiConfig =
    KuiConfig.Default.copy(
      gateway = KuiConfig.Default.gateway.copy(principalKeys = keys)
    )

  test("a service process verifies principals with the deployment's whole key set") {
    // Every key, not the newest one: a service that kept only the newest refuses every request still
    // carrying a token signed by the previous key, which is exactly the window a rotation opens.
    val process = ServiceMain.ProcessConfig.from(config)

    assertEquals(process.principalKeys, keys)
    assertEquals(process.principalKeys.map(_.kid), List("k-2025", "k-2026"))
  }

  test("the server and telemetry slices are the loaded ones and not defaults") {
    // The other two fields, so that the case above cannot be satisfied by a `from` that returns the
    // configuration wholesale in one field and defaults in the rest.
    val narrowed = KuiConfig.Default.copy(
      server = KuiConfig.Default.server.copy(port = Port.unsafe(9099))
    )

    assertEquals(ServiceMain.ProcessConfig.from(narrowed).server.port.value, 9099)
    assertEquals(ServiceMain.ProcessConfig.from(narrowed).telemetry, KuiConfig.Default.telemetry)
  }

  test("a deployment that configures no keys gets none, rather than an invented one") {
    // The honest empty: a process with no keys cannot verify anything and says so per request. An
    // invented default key would be a shared secret every KUI in the world knows.
    assertEquals(ServiceMain.ProcessConfig.from(KuiConfig.Default).principalKeys, Nil)
  }

  test("logPatternWarnings logs WARN entries for ReDoS-prone RBAC and masking patterns") {
    import kui.config.{ClusterConfig, MaskingConfig}
    import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
    import kui.kernel.{ClusterId, RoleName}
    import kui.security.masking.{MaskingKind, MaskingRule}
    import kui.security.rbac.{Action, RbacPolicy, Resource as RbacResource, ResourcePattern, Role}
    import kui.testkit.fakes.FakeStructuredLogger

    val prod = ClusterId.unsafe("prod-eu")
    val riskyTopic = ResourcePattern.compile("(orders+)+").fold(err => fail(err), identity)
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = RoleName.unsafe("ops"),
          clusters = Set(prod),
          subjects = Nil,
          permissions =
            List(RbacPolicy.permission(RbacResource.Topic, Some(riskyTopic), Set(Action.TopicView)))
        )
      ),
      defaultRole = None
    )
    val cluster = ClusterConfig(
      id = prod,
      name = "Prod EU",
      bootstrapServers = BootstrapServers.unsafe("localhost:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default,
      masking = MaskingConfig(List(MaskingRule.onFieldPattern(MaskingKind.Remove, "(secret+)+".r)))
    )
    val loaded = KuiConfig.Default.copy(rbac = rbac, clusters = List(cluster))

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- ServiceMain.logPatternWarnings[IO](logger, loaded)
      entries <- logger.entries
    } yield {
      assertEquals(entries.map(_.level), List("warn", "warn"))
      assert(entries(0).message.contains("rbac role 'ops' permission TOPIC"), entries(0).message)
      assert(
        entries(1).message.contains("cluster 'prod-eu' masking[0].fieldsNamePattern"),
        entries(1).message
      )
      assert(!entries(1).message.contains("secret"), entries(1).message)
    }
  }

  test("a refusal to start names every configuration problem, and not the first one") {
    // "All of them rather than the first, because fixing configuration one message per restart is
    // miserable and slow" is this function's own docstring, and truncating the render to one line left
    // 825 cases over eight `libs` modules green. It is the one message an operator sees when a
    // container will not come up, and it is written to standard error rather than to the logger
    // precisely because there may not be a logger yet.
    val errors = ConfigErrors.of(
      ConfigProblem("kui.server.port", "expected a port, found 'eighty'", ConfigSourceName.Env),
      ConfigProblem("kui.clusters.0.bootstrapServers", "must not be empty", ConfigSourceName.File("kui.yaml"))
    )

    val message = ServiceMain.configProblems("kui-schema", errors)

    assert(message.contains("kui-schema cannot start"), message)
    assert(message.contains("kui.server.port"), message)
    assert(message.contains("kui.clusters.0.bootstrapServers"), message)
    // Every problem is on its own line, so a reader counts them rather than parsing prose.
    assertEquals(message.linesIterator.size, 3)
  }

  test("a stopping service waits longer for its requests than the listener under it does") {
    // Fifteen seconds, and the relation to `KuiServer.DefaultGracefulShutdown` is the rule rather than
    // either number on its own: a service call arrives through the gateway, which is itself waiting on
    // it, so a drain that ends before the listener's does strands two processes instead of one. Set to
    // zero, 827 cases over eight `libs` modules stayed green and a rolling deployment cuts people off
    // mid-answer. This is the one place in the build that can see both numbers.
    assertEquals(ServiceMain.DrainTimeout, 15.seconds)
    assert(
      ServiceMain.DrainTimeout > KuiServer.DefaultGracefulShutdown,
      s"${ServiceMain.DrainTimeout} is not longer than ${KuiServer.DefaultGracefulShutdown}"
    )
  }

  test(
    "server wraps the process logger with spanAware so logs inside a server span carry trace_id and span_id"
  ) {
    val serviceName = "kui-topic"
    val serverConfig = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/")
    val loaded = KuiConfig.Default.copy(server = serverConfig)
    val process = ServiceMain.ProcessConfig.from(loaded)

    TracesTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, MeterProvider.noop[IO])

      (for {
        recorded <- Ref.of[IO, List[(String, Map[String, String], String)]](Nil)
        wiredSelfAware <- Ref.of[IO, Boolean](false)
        baseLogger = recordingSelfAwareLogger(recorded)
        wiring: ServiceMain.Wiring = (_, tel, _, logger) =>
          Resource.eval {
            for {
              _ <- wiredSelfAware.set(logger.isInstanceOf[SelfAwareStructuredLogger[?]])
              interceptors <- KuiInterceptors.serverInterceptors[IO](tel, serviceName)
              ping = endpoint.get
                .name("ping")
                .in("ping")
                .out(stringBody)
                .serverLogicSuccess[IO](_ => logger.info(Map("op" -> "ping"))("inside-request").as("pong"))
            } yield ServiceMain.Serving(
              routes = List(ping),
              interceptors = interceptors ++ ErrorInterceptor.interceptors[IO](logger)
            )
          }
        result <- (
          ServiceMain.serverWithTelemetry(
            serviceName = serviceName,
            process = process,
            loaded = loaded,
            codec = PrincipalCodec.unsigned[IO],
            telemetry = telemetry,
            wiring = wiring,
            logger = baseLogger,
            drainTimeout = 10.millis
          ),
          HttpClientFs2Backend.resource[IO]()
        ).tupled.use { (binding, backend) =>
          for {
            response <- basicRequest
              .get(Uri.unsafeParse(s"http://localhost:${binding.port}/ping"))
              .response(asStringAlways)
              .send(backend)
            spans <- testkit.finishedSpans
            entries <- recorded.get
            keptSelfAware <- wiredSelfAware.get
          } yield (response, spans, entries, keptSelfAware)
        }
      } yield result).map { case (response, spans, entries, keptSelfAware) =>
        assertEquals(response.code.code, 200)
        assertEquals(response.body, "pong")
        assert(
          keptSelfAware,
          "ServiceMain must preserve SelfAwareStructuredLogger when wrapping with spanAware"
        )

        val requestLog = entries
          .find(_._3 == "inside-request")
          .getOrElse(fail(s"expected inside-request log entry in: $entries"))
        val requestCtx = requestLog._2
        val span = spans
          .find(_.getName == "kui.topic.ping")
          .getOrElse(fail(s"expected kui.topic.ping span in: ${spans.map(_.getName)}"))

        assertEquals(requestCtx.get(ContextKeys.TraceId), Some(span.getTraceId))
        assertEquals(requestCtx.get(ContextKeys.SpanId), Some(span.getSpanId))
        assertEquals(requestCtx.get("op"), Some("ping"))

        val startupLog = entries
          .find(_._3.startsWith("listening on"))
          .getOrElse(fail(s"expected startup listening log in: $entries"))
        assert(!startupLog._2.contains(ContextKeys.TraceId), startupLog._2.toString)
        assert(!startupLog._2.contains(ContextKeys.SpanId), startupLog._2.toString)
      }
    }
  }

  test("serveWithTelemetry wraps logger with spanAware and logs drainMs on shutdown") {
    val serviceName = "kui-gateway"
    val serverConfig = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/")

    TracesTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, MeterProvider.noop[IO])

      for {
        recorded <- Ref.of[IO, List[(String, Map[String, String], String)]](Nil)
        baseLogger = recordingSelfAwareLogger(recorded)
        responseAndSpans <- (
          ServiceMain.serveWithTelemetry(
            serviceName = serviceName,
            serverConfig = serverConfig,
            telemetry = telemetry,
            logger = baseLogger,
            drainTimeout = 10.millis
          ) { (tel, tracedLogger) =>
            Resource.eval {
              KuiInterceptors.serverInterceptors[IO](tel, serviceName).map { interceptors =>
                val ping = endpoint.get
                  .name("status")
                  .in("status")
                  .out(stringBody)
                  .serverLogicSuccess[IO](_ => tracedLogger.info("gateway-inside-span").as("ok"))
                ServiceMain.Serving(
                  routes = List(ping),
                  interceptors = interceptors ++ ErrorInterceptor.interceptors[IO](tracedLogger)
                )
              }
            }
          },
          HttpClientFs2Backend.resource[IO]()
        ).tupled.use { (binding, backend) =>
          for {
            response <- basicRequest
              .get(Uri.unsafeParse(s"http://localhost:${binding.port}/status"))
              .response(asStringAlways)
              .send(backend)
            spans <- testkit.finishedSpans
          } yield (response, spans)
        }
        entries <- recorded.get
      } yield {
        val (response, spans) = responseAndSpans
        assertEquals(response.code.code, 200)
        assertEquals(response.body, "ok")

        val span = spans
          .find(_.getName == "kui.gateway.status")
          .getOrElse(fail(s"expected kui.gateway.status span in: ${spans.map(_.getName)}"))
        val requestLog = entries
          .find(_._3 == "gateway-inside-span")
          .getOrElse(fail(s"expected gateway-inside-span log in: $entries"))
        assertEquals(requestLog._2.get(ContextKeys.TraceId), Some(span.getTraceId))
        assertEquals(requestLog._2.get(ContextKeys.SpanId), Some(span.getSpanId))

        val drainLog = entries
          .find(_._3.contains("kui-gateway stopped after draining for"))
          .getOrElse(fail(s"expected drain log after server shutdown in: $entries"))
        assert(drainLog._2.contains("drainMs"), drainLog._2.toString)
      }
    }
  }

  test("drainLogged completes clean shutdown when logger fails or throws synchronously") {
    val failingLogger: StructuredLogger[IO] =
      new FailingStructuredLogger[IO](new IllegalStateException("shutdown log failed"))
    val throwingLogger: StructuredLogger[IO] = syncThrowingLogger

    List("failing" -> failingLogger, "throwing" -> throwingLogger).traverse_ { case (label, badLogger) =>
      for {
        released <- Ref.of[IO, Boolean](false)
        serverRes = Resource.make(
          IO.pure(KuiServer.ServerBinding("127.0.0.1", 0, "/"))
        )(_ => released.set(true))
        _ <- ServiceMain.drainLogged("kui-test", serverRes, badLogger).use(_ => IO.unit)
        wasReleased <- released.get
      } yield assert(wasReleased, s"server resource was not released with $label logger")
    }
  }

  test("logPatternWarningsSafely absorbs failing or synchronously throwing logger during startup") {
    import kui.security.rbac.{Action, RbacPolicy, Resource as RbacResource, ResourcePattern, Role}
    import kui.kernel.{ClusterId, RoleName}

    val prod = ClusterId.unsafe("prod-eu")
    val riskyTopic = ResourcePattern.compile("(orders+)+").fold(err => fail(err), identity)
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = RoleName.unsafe("ops"),
          clusters = Set(prod),
          subjects = Nil,
          permissions =
            List(RbacPolicy.permission(RbacResource.Topic, Some(riskyTopic), Set(Action.TopicView)))
        )
      ),
      defaultRole = None
    )
    val loaded = KuiConfig.Default.copy(rbac = rbac)
    val failingLogger: StructuredLogger[IO] =
      new FailingStructuredLogger[IO](new IllegalStateException("warn log failed"))

    for {
      _ <- ServiceMain.logPatternWarningsSafely(failingLogger, loaded)
      _ <- ServiceMain.logPatternWarningsSafely(syncThrowingLogger, loaded)
    } yield ()
  }

  private def syncThrowingLogger: StructuredLogger[IO] =
    new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("sync logger throw")
      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def trace(msg: => String): IO[Unit] = boom
      def debug(msg: => String): IO[Unit] = boom
      def info(msg: => String): IO[Unit] = boom
      def warn(msg: => String): IO[Unit] = boom
      def error(msg: => String): IO[Unit] = boom
      def trace(t: Throwable)(msg: => String): IO[Unit] = boom
      def debug(t: Throwable)(msg: => String): IO[Unit] = boom
      def info(t: Throwable)(msg: => String): IO[Unit] = boom
      def warn(t: Throwable)(msg: => String): IO[Unit] = boom
      def error(t: Throwable)(msg: => String): IO[Unit] = boom
    }

  private def recordingSelfAwareLogger(
      recorded: Ref[IO, List[(String, Map[String, String], String)]]
  ): SelfAwareStructuredLogger[IO] =
    new SelfAwareStructuredLogger[IO] {
      def isTraceEnabled: IO[Boolean] = IO.pure(false)
      def isDebugEnabled: IO[Boolean] = IO.pure(false)
      def isInfoEnabled: IO[Boolean] = IO.pure(true)
      def isWarnEnabled: IO[Boolean] = IO.pure(true)
      def isErrorEnabled: IO[Boolean] = IO.pure(true)

      private def record(level: String, ctx: Map[String, String], msg: String): IO[Unit] =
        recorded.update(_ :+ ((level, ctx, msg)))

      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = record("trace", ctx, msg)
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = record("debug", ctx, msg)
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = record("info", ctx, msg)
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = record("warn", ctx, msg)
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = record("error", ctx, msg)

      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("trace", ctx, msg)
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("debug", ctx, msg)
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("info", ctx, msg)
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("warn", ctx, msg)
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("error", ctx, msg)

      def trace(msg: => String): IO[Unit] = record("trace", Map.empty, msg)
      def debug(msg: => String): IO[Unit] = record("debug", Map.empty, msg)
      def info(msg: => String): IO[Unit] = record("info", Map.empty, msg)
      def warn(msg: => String): IO[Unit] = record("warn", Map.empty, msg)
      def error(msg: => String): IO[Unit] = record("error", Map.empty, msg)

      def trace(t: Throwable)(msg: => String): IO[Unit] = record("trace", Map.empty, msg)
      def debug(t: Throwable)(msg: => String): IO[Unit] = record("debug", Map.empty, msg)
      def info(t: Throwable)(msg: => String): IO[Unit] = record("info", Map.empty, msg)
      def warn(t: Throwable)(msg: => String): IO[Unit] = record("warn", Map.empty, msg)
      def error(t: Throwable)(msg: => String): IO[Unit] = record("error", Map.empty, msg)
    }

  test("spanAwareLogger and serveWithTelemetry fall back to unwrapped logger when Telemetry.tracer fails") {
    val failingTelemetries: List[(String, Telemetry[IO])] = List(
      "async error" -> new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = IO.raiseError(new IllegalStateException("tracer failed"))
        def meter(name: String): IO[Meter[IO]] = IO.pure(Meter.noop[IO])
      },
      "sync throw" -> new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = throw new IllegalStateException("tracer threw")
        def meter(name: String): IO[Meter[IO]] = IO.pure(Meter.noop[IO])
      }
    )

    val serverConfig = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/")

    failingTelemetries.traverse_ { case (label, badTelemetry) =>
      for {
        recorded <- Ref.of[IO, List[(String, Map[String, String], String)]](Nil)
        baseLogger = recordingSelfAwareLogger(recorded)
        wrapped <- ServiceMain.spanAwareLogger("kui-topic", badTelemetry, baseLogger)
        _ <- wrapped.info("direct-fallback")
        response <- (
          ServiceMain.serveWithTelemetry(
            serviceName = "kui-topic",
            serverConfig = serverConfig,
            telemetry = badTelemetry,
            logger = baseLogger,
            drainTimeout = 10.millis
          ) { (tel, tracedLogger) =>
            Resource.eval {
              KuiInterceptors.serverInterceptors[IO](tel, "kui-topic").map { interceptors =>
                val ping = endpoint.get
                  .name("ping")
                  .in("ping")
                  .out(stringBody)
                  .serverLogicSuccess[IO](_ => tracedLogger.info("served-on-fallback").as("pong"))
                ServiceMain.Serving(
                  routes = List(ping),
                  interceptors = interceptors ++ ErrorInterceptor.interceptors[IO](tracedLogger)
                )
              }
            }
          },
          HttpClientFs2Backend.resource[IO]()
        ).tupled.use { (binding, backend) =>
          basicRequest
            .get(Uri.unsafeParse(s"http://localhost:${binding.port}/ping"))
            .response(asStringAlways)
            .send(backend)
        }
        entries <- recorded.get
      } yield {
        assert(wrapped eq baseLogger, s"expected unwrapped base logger fallback for $label")
        assertEquals(response.code.code, 200, clue = label)
        assertEquals(response.body, "pong", clue = label)
        assert(entries.exists(_._3 == "direct-fallback"), entries.toString)
        assert(entries.exists(_._3 == "served-on-fallback"), entries.toString)
      }
    }
  }

  test(
    "runFrom derives UrlPolicy once from injected environment and forwards it to config loading and wiring"
  ) {
    val privateOtlpArg = "--kui.telemetry.otlpEndpoint=http://127.0.0.1:4318"
    val bindHostArg = "--kui.server.host=127.0.0.1"

    def freePortArg: IO[String] =
      IO.blocking {
        val socket = new java.net.ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))
        try s"--kui.server.port=${socket.getLocalPort}"
        finally socket.close()
      }

    def runStartupCase(
        args: List[String],
        env: Map[String, String]
    ): IO[(Option[(KuiConfig, UrlPolicy)], Boolean, Option[ExitCode])] =
      for {
        wired <- Deferred[IO, (KuiConfig, UrlPolicy)]
        released <- Ref.of[IO, Boolean](false)
        wiring: ServiceMain.PolicyWiring = (cfg, policy, _, _, _) =>
          Resource.make(
            wired.complete((cfg, policy)).as(ServiceMain.Serving(Nil, Nil))
          )(_ => released.set(true))
        fiber <- ServiceMain.runFrom("kui-test", args, env, wiring).start
        race <- IO.race(wired.get, fiber.joinWithNever)
        outcome <- race match {
          case Left(captured) =>
            fiber.cancel *> released.get.map(wasReleased => (Some(captured), wasReleased, None))
          case Right(exitCode) =>
            released.get.map(wasReleased => (None, wasReleased, Some(exitCode)))
        }
      } yield outcome

    val devEnv = Map(
      UrlPolicy.AllowPrivateUpstreams -> "true",
      ProcessPrincipalCodec.AllowUnsignedVariable -> "true"
    )
    val strictEnv = Map(
      ProcessPrincipalCodec.AllowUnsignedVariable -> "true"
    )

    for {
      devPortArg <- freePortArg
      strictPortArg <- freePortArg
      devResult <- runStartupCase(List(bindHostArg, devPortArg, privateOtlpArg), devEnv)
      strictRejectedPrivate <- runStartupCase(List(bindHostArg, strictPortArg, privateOtlpArg), strictEnv)
      strictOk <- runStartupCase(List(bindHostArg, strictPortArg), strictEnv)
      missingKeys <- runStartupCase(List(bindHostArg, strictPortArg), Map.empty)
      invalidPort <- runStartupCase(List("--kui.server.port=not-a-port"), devEnv)
    } yield {
      // Dev policy accepts private OTLP URL in config AND passes UrlPolicy.Dev into PolicyWiring.
      assertEquals(devResult._1.map(_._2), Some(UrlPolicy.Dev))
      assertEquals(
        devResult._1.flatMap(_._1.telemetry.otlpEndpoint).map(_.value),
        Some("http://127.0.0.1:4318")
      )
      assert(devResult._2, "expected wiring resource to be released on cancellation")
      assertEquals(devResult._3, None)

      // Strict policy rejects private URL before wiring is invoked.
      assertEquals(strictRejectedPrivate._1, None)
      assertEquals(strictRejectedPrivate._3, Some(ExitCode.Error))

      // Strict policy succeeds on valid config and passes UrlPolicy.Strict into PolicyWiring.
      assertEquals(strictOk._1.map(_._2), Some(UrlPolicy.Strict))
      assert(strictOk._2, "expected wiring resource to be released on cancellation")
      assertEquals(strictOk._3, None)

      // Missing signing keys without KUI_ALLOW_UNSIGNED fails before wiring.
      assertEquals(missingKeys._1, None)
      assertEquals(missingKeys._3, Some(ExitCode.Error))

      // Invalid CLI config fails before wiring.
      assertEquals(invalidPort._1, None)
      assertEquals(invalidPort._3, Some(ExitCode.Error))
    }
  }
}
