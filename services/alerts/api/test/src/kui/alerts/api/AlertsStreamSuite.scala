package kui.alerts.api

import java.time.Instant

import cats.effect.{IO, Ref}
import fs2.Stream
import io.circe.parser.parse
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.alerts.application.*
import kui.alerts.contract.AlertsStreamEndpoint
import kui.alerts.domain.*
import kui.contracts.KuiEndpoint
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.{Sse, SseConfig}
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, CorrelationId}
import kui.observability.{ContextKeys, Correlation, MetricNames, Telemetry}
import kui.security.Principal
import kui.testkit.fakes.FakeStructuredLogger

/** What one subscriber sees on the change stream.
  *
  * ==Why this is a suite rather than a line in a route suite==
  *
  * The frames are what stop the card's pill and the bell's dot disagreeing, and two properties of them are
  * decided in `AlertsRoutes.changes` and nowhere else: **which** cluster's changes reach a subscriber, and
  * **what** a frame carries. Neither is visible to `AlertsRoutesSuite`, which drives the JSON routes through
  * a stub backend that has no streaming capability at all.
  *
  * Both were ungated when this service was first written, and both were found by mutation: replacing the
  * filter's equality with a prefix match left every one of the service's 133 cases green, and a subscriber
  * watching `prod-eu` would then have been woken by every change on `prod-eu-2`.
  */
final class AlertsStreamSuite extends CatsEffectSuite {

  private val watched = ClusterId.unsafe("prod-eu")
  private val neighbour = ClusterId.unsafe("prod-eu-2")
  private val at = Instant.parse("2026-09-07T12:00:00Z")

  /** A store whose feed answers a fixed open count per cluster and whose changes are a fixed list.
    *
    * It also records how each read was **asked for**, because the third property decided in
    * `AlertsRoutes.changes` is not visible in a frame at all: reading a stream must not mark the feed read.
    */
  final private class Publishing(published: List[ClusterId], counts: Map[ClusterId, Int])
      extends AlertStore[IO] {

    private val asked = scala.collection.mutable.ListBuffer.empty[(Int, Option[Instant])]

    def reads: List[(Int, Option[Instant])] = asked.toList

    def feed(id: ClusterId, principal: Principal, limit: Int, markRead: Option[Instant]): IO[AlertFeed] =
      IO {
        asked += ((limit, markRead))
        AlertFeed(Nil, 0, counts.getOrElse(id, 0), Map.empty, 0, None, Some(at), Nil)
      }

    def acknowledge(
        id: ClusterId,
        event: AlertEventId,
        when: Instant,
        by: String
    ): IO[Either[KuiError, AlertEvent]] = IO.raiseError(new IllegalStateException("not under test"))

    def record(id: ClusterId, evaluation: Evaluation, when: Instant): IO[Unit] = IO.unit

    def ruleState(id: ClusterId): IO[AlertRuleState] = IO.pure(AlertRuleState.empty)

    def changes: Stream[IO, ClusterId] = Stream.emits(published)
  }

  test("a subscriber is woken by its own cluster and by no other, however alike the ids are") {
    val store = new Publishing(List(neighbour, watched, neighbour), Map(watched -> 3, neighbour -> 99))

    AlertsRoutes
      .changes[IO](store, watched, Principal.Anonymous)
      .compile
      .toList
      .map { frames =>
        assertEquals(frames.size, 1, clue = frames.map(_.data.noSpaces))
        assertEquals(
          frames.head.data.hcursor.get[String]("cluster"),
          Right(watched.value)
        )
      }
  }

  test("a frame carries the open count as the store answers it now, not a count it was published with") {
    // The store publishes an id and nothing else; the count is read back per frame, so a subscriber that
    // connects mid-burst gets the count as it *is* rather than as it was at whichever notification it
    // happened to catch.
    val store = new Publishing(List(watched), Map(watched -> 7))

    AlertsRoutes
      .changes[IO](store, watched, Principal.Anonymous)
      .compile
      .toList
      .map(frames => assertEquals(frames.head.data.hcursor.get[Int]("openCount"), Right(7)))
  }

  test("a frame is named so an EventSource listener can register for it, and parses as the DTO") {
    val store = new Publishing(List(watched), Map(watched -> 1))

    AlertsRoutes
      .changes[IO](store, watched, Principal.Anonymous)
      .compile
      .toList
      .map { frames =>
        assertEquals(frames.head.name, "alerts")
        assert(
          parse(frames.head.data.noSpaces)
            .flatMap(_.as[kui.alerts.contract.dto.AlertChangeDto])
            .isRight,
          clue = frames.head.data.noSpaces
        )
      }
  }

  test("a frame is not a read, so the stream never clears the bell it exists to ring") {
    // `changes` states this rule in words — *"a bell that cleared itself because its own stream delivered
    // a frame would be a bell that never lit up"* — and nothing asserted it: passing `Some(now)` instead
    // of `None` left all 1,289 alerts tasks green. It cannot be seen in a frame, because what `markRead`
    // changes is the principal's marker and not the document; so it is asserted on the argument.
    //
    // The page size is here for the same reason and is `0` on purpose: the frame needs a count and no
    // rows, and a stream that asked for a page would carry one subscriber's events into the cost of every
    // other subscriber's notification.
    val store = new Publishing(List(watched, watched), Map(watched -> 4))

    AlertsRoutes
      .changes[IO](store, watched, Principal.Anonymous)
      .compile
      .toList
      .map(_ => assertEquals(store.reads, List((0, None), (0, None))))
  }

  test("a frame carries no events, so one subscriber's feed never reaches another's socket") {
    val store = new Publishing(List(watched), Map(watched -> 1))

    AlertsRoutes
      .changes[IO](store, watched, Principal.Anonymous)
      .compile
      .toList
      .map { frames =>
        assertEquals(frames.head.data.hcursor.keys.map(_.toList), Some(List("cluster", "openCount", "at")))
      }
  }

  private def streamPath(id: ClusterId): String =
    s"/internal/v1/clusters/${id.value}/alerts/stream"

  private def failingStore(
      changesStream: Stream[IO, ClusterId],
      failFeed: Boolean,
      subscriptions: Ref[IO, Int]
  ): AlertStore[IO] =
    new AlertStore[IO] {
      def feed(id: ClusterId, principal: Principal, limit: Int, markRead: Option[Instant]): IO[AlertFeed] =
        if failFeed then IO.raiseError(new RuntimeException("store feed failed"))
        else IO.pure(AlertFeed(Nil, 0, 1, Map.empty, 0, None, Some(at), Nil))

      def acknowledge(
          id: ClusterId,
          event: AlertEventId,
          when: Instant,
          by: String
      ): IO[Either[KuiError, AlertEvent]] = IO.raiseError(new IllegalStateException("not under test"))

      def record(id: ClusterId, evaluation: Evaluation, when: Instant): IO[Unit] = IO.unit

      def ruleState(id: ClusterId): IO[AlertRuleState] = IO.pure(AlertRuleState.empty)

      def changes: Stream[IO, ClusterId] =
        Stream.eval(subscriptions.update(_ + 1)) >> changesStream
    }

  test("AlertsRoutes.stream rejects an unknown cluster with 404 KUI-CLUSTER-NOT-FOUND and opens no stream") {
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.alerts")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      subscriptions <- Ref.of[IO, Int](0)
      store = failingStore(Stream.never[IO], failFeed = false, subscriptions)
      profiles = new AlertsTestServer.Profiles
      guard = MutationGuard.make[IO](profiles, AcknowledgementSink.noop[IO], logger)
      useCases = AlertUseCases.make[IO](profiles, store, guard)
      routes = AlertsApi.routes[IO](
        useCases,
        store,
        Nil,
        AlertsCapabilities.make[IO](profiles),
        AlertsTestServer.codec,
        rejections,
        Telemetry.noop[IO],
        logger,
        RbacGuard.allowAll[IO]
      )
      backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      path = streamPath(AlertsTestServer.unknown)
      signed <- AlertsTestServer.token("GET", path)
      response <- basicRequest
        .get(AlertsTestServer.address(path))
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .response(asStringAlways)
        .send(backend)
      subscribedCount <- subscriptions.get
    } yield {
      assertEquals(response.code.code, 404, response.body)
      assert(response.body.contains("KUI-CLUSTER-NOT-FOUND"), response.body)
      assertEquals(subscribedCount, 0, "unknown cluster must never subscribe to store.changes")
    }
  }

  test("AlertsRoutes.stream emits a terminal SSE error event when store.feed or store.changes fails") {
    val correlation = "corr-alerts-stream-err-1"

    def runWithStore(store: AlertStore[IO], useLegacyOverload: Boolean): IO[(Int, String)] =
      for {
        logger <- FakeStructuredLogger[IO]
        meter <- MeterProvider.noop[IO].get("kui.alerts")
        rejections <- PrincipalVerification.rejectionCounter[IO](meter)
        interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
        profiles = new AlertsTestServer.Profiles
        guard = MutationGuard.make[IO](profiles, AcknowledgementSink.noop[IO], logger)
        useCases = AlertUseCases.make[IO](profiles, store, guard)
        secured = AlertsApi.Securing[IO](
          AlertsTestServer.codec,
          rejections,
          logger,
          RbacGuard.allowAll[IO]
        )
        routes =
          if useLegacyOverload then
            AlertsRoutes.stream[IO](store, secured, Telemetry.noop[IO], logger, SseConfig.default)
          else
            AlertsRoutes.stream[IO](useCases, store, secured, Telemetry.noop[IO], logger, SseConfig.default)
        backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
          .whenServerEndpointsRunLogic(routes)
          .backend()
        path = streamPath(AlertsTestServer.cluster)
        signed <- AlertsTestServer.token("GET", path)
        response <- basicRequest
          .get(AlertsTestServer.address(path))
          .header(KuiEndpoint.PrincipalHeader, signed.value)
          .header(Correlation.HeaderName, correlation)
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
          .send(backend)
        wire <- response.body.through(fs2.text.utf8.decode).compile.string
      } yield (response.code.code, wire)

    for {
      subs1 <- Ref.of[IO, Int](0)
      subs2 <- Ref.of[IO, Int](0)
      subs3 <- Ref.of[IO, Int](0)
      changesFail <- runWithStore(
        failingStore(Stream.raiseError[IO](new RuntimeException("topic boom")), failFeed = false, subs1),
        useLegacyOverload = false
      )
      feedFail <- runWithStore(
        failingStore(Stream.emit(AlertsTestServer.cluster), failFeed = true, subs2),
        useLegacyOverload = false
      )
      legacyFail <- runWithStore(
        failingStore(Stream.raiseError[IO](new RuntimeException("legacy boom")), failFeed = false, subs3),
        useLegacyOverload = true
      )
    } yield List(changesFail, feedFail, legacyFail).foreach { case (status, wire) =>
      assertEquals(status, 200, wire)
      assert(clue(wire).contains("event: error\n"), wire)
      assert(clue(wire).contains("KUI-INTERNAL"), wire)
      assert(clue(wire).contains(correlation), wire)
      assert(!wire.contains("boom"), "internal exception text must never leak onto the SSE wire")
      assert(!wire.contains("store feed failed"), "internal exception text must never leak")
    }
  }

  test("a stream that fails mid-way logs its cause once, under the correlation id its error event names") {
    // ADR-034 in full: the cause reaches the log and never the wire. The event a browser receives names a
    // correlation id, and before this the id led nowhere — the two-argument `withErrorEvent` logged nothing,
    // so the one entry an operator could search for did not exist.
    val correlation = "corr-alerts-stream-log-1"

    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.alerts")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      subscriptions <- Ref.of[IO, Int](0)
      store = failingStore(
        Stream.raiseError[IO](new RuntimeException("canary-alerts-cause")),
        failFeed = false,
        subscriptions
      )
      profiles = new AlertsTestServer.Profiles
      guard = MutationGuard.make[IO](profiles, AcknowledgementSink.noop[IO], logger)
      useCases = AlertUseCases.make[IO](profiles, store, guard)
      secured = AlertsApi.Securing[IO](AlertsTestServer.codec, rejections, logger, RbacGuard.allowAll[IO])
      routes = AlertsRoutes
        .stream[IO](useCases, store, secured, Telemetry.noop[IO], logger, SseConfig.default)
      backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      path = streamPath(AlertsTestServer.cluster)
      signed <- AlertsTestServer.token("GET", path)
      response <- basicRequest
        .get(AlertsTestServer.address(path))
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(Correlation.HeaderName, correlation)
        .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
        .send(backend)
      wire <- response.body.through(fs2.text.utf8.decode).compile.string
      entries <- logger.entries
    } yield {
      val logged = entries.filter(entry =>
        entry.level == "error" && entry.context.get(ContextKeys.CorrelationId).contains(correlation)
      )

      assertEquals(response.code.code, 200, wire)
      assert(clue(wire).contains("event: error\n"), wire)
      assertEquals(logged.size, 1, entries.mkString("\n"))
      assertEquals(logged.flatMap(_.throwable).map(_.getMessage), List("canary-alerts-cause"))
      assertEquals(logged.flatMap(_.context.get("error.code")), List(ErrorCode.Internal.wire))
      assertEquals(
        logged.flatMap(_.context.get(MetricNames.Attr.Stream)),
        List(AlertsStreamEndpoint.EventName)
      )
      assert(!wire.contains("canary-alerts-cause"), "the cause must never reach the SSE wire")
    }
  }

  /** A store whose feed read fails with a named error, the way a durable store's malformed record does. */
  private def typedFailingStore(changesStream: Stream[IO, ClusterId]): AlertStore[IO] =
    new AlertStore[IO] {
      def feed(id: ClusterId, principal: Principal, limit: Int, markRead: Option[Instant]): IO[AlertFeed] =
        IO.raiseError(new IllegalStateException("the typed channel must be used"))

      override def feedResult(id: ClusterId, principal: Principal, limit: Int, markRead: Option[Instant])(
          using functor: cats.Functor[IO]
      ): IO[Either[KuiError, AlertFeed]] =
        IO.pure(Left(InfrastructureError.Remote(ErrorCode.StoreEnvelope, "alert payload: malformed", Nil)))

      def acknowledge(
          id: ClusterId,
          event: AlertEventId,
          when: Instant,
          by: String
      ): IO[Either[KuiError, AlertEvent]] = IO.raiseError(new IllegalStateException("not under test"))

      def record(id: ClusterId, evaluation: Evaluation, when: Instant): IO[Unit] = IO.unit

      def ruleState(id: ClusterId): IO[AlertRuleState] = IO.pure(AlertRuleState.empty)

      def changes: Stream[IO, ClusterId] = changesStream
    }

  test("a typed store failure becomes one terminal error frame carrying its own code") {
    val correlationId = CorrelationId.unsafe("corr-alerts-typed-1")

    AlertsRoutes
      .changes[IO](
        typedFailingStore(Stream.emits(List(watched, watched))),
        watched,
        Principal.Anonymous,
        correlationId
      )
      .compile
      .toList
      .map { frames =>
        assertEquals(frames.size, 1, clue = frames.map(_.data.noSpaces))
        assertEquals(frames.head.name, "error")
        assert(frames.head.isTerminal)
        assertEquals(frames.head.data.hcursor.get[String]("code"), Right(ErrorCode.StoreEnvelope.wire))
        assertEquals(frames.head.data.hcursor.get[String]("correlationId"), Right(correlationId.value))
      }
  }

  test("the correlated changes overload answers the same frames as before while the store succeeds") {
    val store = new Publishing(List(neighbour, watched, watched), Map(watched -> 5))

    AlertsRoutes
      .changes[IO](store, watched, Principal.Anonymous, CorrelationId.unsafe("corr-alerts-ok"))
      .compile
      .toList
      .map { frames =>
        assertEquals(frames.map(_.name), List("alerts", "alerts"))
        assertEquals(frames.map(_.data.hcursor.get[Int]("openCount")), List(Right(5), Right(5)))
      }
  }

  test("AlertsRoutes.stream sends a typed store failure as its own error code, not KUI-INTERNAL") {
    val correlation = "corr-alerts-stream-typed-1"
    val store = typedFailingStore(Stream.emit(AlertsTestServer.cluster))

    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.alerts")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      profiles = new AlertsTestServer.Profiles
      guard = MutationGuard.make[IO](profiles, AcknowledgementSink.noop[IO], logger)
      useCases = AlertUseCases.make[IO](profiles, store, guard)
      secured = AlertsApi.Securing[IO](AlertsTestServer.codec, rejections, logger, RbacGuard.allowAll[IO])
      routes = AlertsRoutes
        .stream[IO](useCases, store, secured, Telemetry.noop[IO], logger, SseConfig.default)
      backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      path = streamPath(AlertsTestServer.cluster)
      signed <- AlertsTestServer.token("GET", path)
      response <- basicRequest
        .get(AlertsTestServer.address(path))
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(Correlation.HeaderName, correlation)
        .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
        .send(backend)
      wire <- response.body.through(fs2.text.utf8.decode).compile.string
    } yield {
      assertEquals(response.code.code, 200, wire)
      assert(clue(wire).contains("event: error\n"), wire)
      assert(clue(wire).contains("KUI-STORE-ENVELOPE"), wire)
      assert(!wire.contains("KUI-INTERNAL"), wire)
      assert(clue(wire).contains(correlation), wire)
    }
  }

  test("pre-allocated Sse.Instruments are reused across multiple alerts SSE connections") {
    val store = new Publishing(List(AlertsTestServer.cluster), Map(AlertsTestServer.cluster -> 2))

    for {
      streamMeterLookups <- Ref.of[IO, Int](0)
      telemetry = new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
        def meter(name: String): IO[Meter[IO]] =
          IO.whenA(name == "kui.stream")(streamMeterLookups.update(_ + 1)) *>
            MeterProvider.noop[IO].get(name)
      }
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.alerts")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      instruments <- Sse.instruments[IO](telemetry, AlertsApi.StreamName)
      interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      profiles = new AlertsTestServer.Profiles
      guard = MutationGuard.make[IO](profiles, AcknowledgementSink.noop[IO], logger)
      useCases = AlertUseCases.make[IO](profiles, store, guard)
      capabilities = AlertsCapabilities.make[IO](profiles)
      routes = AlertsApi.routes[IO](
        useCases,
        store,
        Nil,
        capabilities,
        AlertsTestServer.codec,
        rejections,
        instruments,
        logger,
        RbacGuard.allowAll[IO]
      )
      backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      path = streamPath(AlertsTestServer.cluster)
      signed <- AlertsTestServer.token("GET", path)
      openOnce = basicRequest
        .get(AlertsTestServer.address(path))
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
        .send(backend)
        .flatMap(resp =>
          resp.body.through(fs2.text.utf8.decode).compile.string.map(wire => (resp.code.code, wire))
        )
      beforeStreams <- streamMeterLookups.get
      first <- openOnce
      second <- openOnce
      afterStreams <- streamMeterLookups.get
    } yield {
      assertEquals(beforeStreams, 1)
      assertEquals(first._1, 200)
      assertEquals(second._1, 200)
      assertEquals(afterStreams, 1)
    }
  }

  test(
    "typed mid-stream Left(KuiError) logs correlated error/warn on both use-case and legacy stream routes"
  ) {
    val err5xx: KuiError =
      InfrastructureError.Remote(ErrorCode.StoreEnvelope, "alert payload: malformed", Nil)
    val err4xx: KuiError = kui.kernel.error.ApplicationError.Invalid("invalid alert query", Nil)

    def storeReturning(failure: KuiError): AlertStore[IO] =
      new AlertStore[IO] {
        def feed(id: ClusterId, principal: Principal, limit: Int, markRead: Option[Instant]): IO[AlertFeed] =
          IO.raiseError(new IllegalStateException("typed channel must be used"))
        override def feedResult(id: ClusterId, principal: Principal, limit: Int, markRead: Option[Instant])(
            using functor: cats.Functor[IO]
        ): IO[Either[KuiError, AlertFeed]] = IO.pure(Left(failure))
        def acknowledge(
            id: ClusterId,
            event: AlertEventId,
            when: Instant,
            by: String
        ): IO[Either[KuiError, AlertEvent]] = IO.raiseError(new IllegalStateException("not under test"))
        def record(id: ClusterId, evaluation: Evaluation, when: Instant): IO[Unit] = IO.unit
        def ruleState(id: ClusterId): IO[AlertRuleState] = IO.pure(AlertRuleState.empty)
        def changes: Stream[IO, ClusterId] = Stream.emit(AlertsTestServer.cluster)
      }

    def runOnce(
        failure: KuiError,
        correlation: String,
        useLegacyOverload: Boolean,
        customLogger: Option[org.typelevel.log4cats.StructuredLogger[IO]] = None
    ): IO[(Int, String, List[kui.testkit.fakes.LogEntry])] =
      for {
        fakeLogger <- FakeStructuredLogger[IO]
        activeLogger = customLogger.getOrElse(fakeLogger)
        meter <- MeterProvider.noop[IO].get("kui.alerts")
        rejections <- PrincipalVerification.rejectionCounter[IO](meter)
        interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, activeLogger)
        store = storeReturning(failure)
        profiles = new AlertsTestServer.Profiles
        guard = MutationGuard.make[IO](profiles, AcknowledgementSink.noop[IO], activeLogger)
        useCases = AlertUseCases.make[IO](profiles, store, guard)
        secured = AlertsApi.Securing[IO](
          AlertsTestServer.codec,
          rejections,
          activeLogger,
          RbacGuard.allowAll[IO]
        )
        routes =
          if useLegacyOverload then
            AlertsRoutes.stream[IO](store, secured, Telemetry.noop[IO], activeLogger, SseConfig.default)
          else AlertsRoutes.stream[IO](useCases, secured, Telemetry.noop[IO], activeLogger, SseConfig.default)
        backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
          .whenServerEndpointsRunLogic(routes)
          .backend()
        path = streamPath(AlertsTestServer.cluster)
        signed <- AlertsTestServer.token("GET", path)
        response <- basicRequest
          .get(AlertsTestServer.address(path))
          .header(KuiEndpoint.PrincipalHeader, signed.value)
          .header(Correlation.HeaderName, correlation)
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
          .send(backend)
        wire <- response.body.through(fs2.text.utf8.decode).compile.string
        entries <- fakeLogger.entries
      } yield (response.code.code, wire, entries)

    val failingLogger: org.typelevel.log4cats.StructuredLogger[IO] =
      new org.typelevel.log4cats.StructuredLogger[IO] {
        private def boom: IO[Unit] = IO.raiseError(new RuntimeException("logger broken"))
        def error(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
        def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
        def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
        def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
        def info(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = boom
        def warn(t: Throwable)(message: => String): IO[Unit] = boom
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = boom
        def warn(message: => String): IO[Unit] = boom
        def info(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
      }

    for {
      uc5xx <- runOnce(err5xx, "corr-uc-5xx", useLegacyOverload = false)
      uc4xx <- runOnce(err4xx, "corr-uc-4xx", useLegacyOverload = false)
      leg5xx <- runOnce(err5xx, "corr-leg-5xx", useLegacyOverload = true)
      leg4xx <- runOnce(err4xx, "corr-leg-4xx", useLegacyOverload = true)
      brokenLog <- runOnce(err5xx, "corr-broken-log", useLegacyOverload = false, Some(failingLogger))
    } yield {
      def assertLogged(
          result: (Int, String, List[kui.testkit.fakes.LogEntry]),
          correlation: String,
          expectedLevel: String,
          expectedCode: String
      ): Unit = {
        assertEquals(result._1, 200, result._2)
        assert(clue(result._2).contains("event: error\n"), result._2)
        assert(clue(result._2).contains(expectedCode), result._2)
        assert(clue(result._2).contains(correlation), result._2)
        val matched = result._3.filter(entry =>
          entry.context.get(ContextKeys.CorrelationId).contains(correlation) &&
            entry.context.contains("error.code")
        )
        assertEquals(matched.map(_.level), List(expectedLevel), matched.toString)
        assertEquals(matched.flatMap(_.context.get("error.code")), List(expectedCode))
        assertEquals(
          matched.flatMap(_.context.get(MetricNames.Attr.Stream)),
          List(AlertsStreamEndpoint.EventName)
        )
      }

      assertLogged(uc5xx, "corr-uc-5xx", "error", ErrorCode.StoreEnvelope.wire)
      assertLogged(uc4xx, "corr-uc-4xx", "warn", ErrorCode.Validation.wire)
      assertLogged(leg5xx, "corr-leg-5xx", "error", ErrorCode.StoreEnvelope.wire)
      assertLogged(leg4xx, "corr-leg-4xx", "warn", ErrorCode.Validation.wire)

      assertEquals(brokenLog._1, 200, brokenLog._2)
      assert(clue(brokenLog._2).contains("event: error\n"), brokenLog._2)
      assert(clue(brokenLog._2).contains(ErrorCode.StoreEnvelope.wire), brokenLog._2)
    }
  }

  test(
    "compatibility overloads with custom AlertUseCases (default changeStream) validate cluster and stream from store"
  ) {
    val profiles = new AlertsTestServer.Profiles

    def customAlerts: AlertUseCases[IO] =
      new AlertUseCases[IO] {
        def feed(
            principal: Principal,
            id: ClusterId,
            limit: Int,
            markRead: Boolean
        ): IO[Either[KuiError, AlertFeed]] =
          IO.raiseError(new IllegalStateException("not under test"))

        def acknowledge(
            principal: Principal,
            id: ClusterId,
            eventId: AlertEventId
        ): IO[Either[KuiError, AcknowledgedAlert]] =
          IO.raiseError(new IllegalStateException("not under test"))

        override def validateCluster(
            id: ClusterId
        )(using applicative: cats.Applicative[IO]): IO[Either[KuiError, Unit]] =
          applicative.map(profiles.profileOf(id))(_.map(_ => ()))
      }

    def checkOverload(
        name: String,
        buildRoutes: (
            AlertUseCases[IO],
            AlertStore[IO],
            AlertsApi.Securing[IO],
            org.typelevel.otel4s.metrics.Counter[IO, Long],
            Sse.Instruments[IO],
            FakeStructuredLogger[IO]
        ) => List[sttp.tapir.server.ServerEndpoint[Fs2Streams[IO], IO]]
    ): IO[Unit] =
      for {
        logger <- FakeStructuredLogger[IO]
        meter <- MeterProvider.noop[IO].get("kui.alerts")
        rejections <- PrincipalVerification.rejectionCounter[IO](meter)
        instruments <- Sse.instruments[IO](Telemetry.noop[IO], AlertsApi.StreamName)
        interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
        subscriptions <- Ref.of[IO, Int](0)
        store = new AlertStore[IO] {
          def feed(
              id: ClusterId,
              principal: Principal,
              limit: Int,
              markRead: Option[Instant]
          ): IO[AlertFeed] =
            IO.pure(AlertFeed(Nil, 0, 6, Map.empty, 0, None, Some(at), Nil))
          def acknowledge(
              id: ClusterId,
              event: AlertEventId,
              when: Instant,
              by: String
          ): IO[Either[KuiError, AlertEvent]] =
            IO.raiseError(new IllegalStateException("not under test"))
          def record(id: ClusterId, evaluation: Evaluation, when: Instant): IO[Unit] = IO.unit
          def ruleState(id: ClusterId): IO[AlertRuleState] = IO.pure(AlertRuleState.empty)
          def changes: Stream[IO, ClusterId] =
            Stream.eval(subscriptions.update(_ + 1)) >> Stream.emit(AlertsTestServer.cluster)
        }
        secured = AlertsApi.Securing[IO](
          AlertsTestServer.codec,
          rejections,
          logger,
          RbacGuard.allowAll[IO]
        )
        routes = buildRoutes(customAlerts, store, secured, rejections, instruments, logger)
        backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
          .whenServerEndpointsRunLogic(routes)
          .backend()
        validPath = streamPath(AlertsTestServer.cluster)
        validToken <- AlertsTestServer.token("GET", validPath)
        validResp <- basicRequest
          .get(AlertsTestServer.address(validPath))
          .header(KuiEndpoint.PrincipalHeader, validToken.value)
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
          .send(backend)
        wire <- validResp.body.through(fs2.text.utf8.decode).compile.string
        subsAfterValid <- subscriptions.get
        unknownPath = streamPath(AlertsTestServer.unknown)
        unknownToken <- AlertsTestServer.token("GET", unknownPath)
        unknownResp <- basicRequest
          .get(AlertsTestServer.address(unknownPath))
          .header(KuiEndpoint.PrincipalHeader, unknownToken.value)
          .response(asStringAlways)
          .send(backend)
        subsAfterUnknown <- subscriptions.get
      } yield {
        assertEquals(validResp.code.code, 200, s"$name: $wire")
        assert(clue(wire).contains("event: alerts\n"), s"$name: $wire")
        assert(clue(wire).contains("\"openCount\":6"), s"$name: $wire")
        assertEquals(subsAfterValid, 1, name)
        assertEquals(unknownResp.code.code, 404, s"$name: ${unknownResp.body}")
        assert(unknownResp.body.contains("KUI-CLUSTER-NOT-FOUND"), s"$name: ${unknownResp.body}")
        assertEquals(subsAfterUnknown, 1, s"$name: unknown cluster must not subscribe to store")
      }

    val capabilities = AlertsCapabilities.make[IO](profiles)
    checkOverload(
      "AlertsRoutes.stream(telemetry)",
      (u, s, sec, _, _, log) => AlertsRoutes.stream[IO](u, s, sec, Telemetry.noop[IO], log, SseConfig.default)
    ) *>
      checkOverload(
        "AlertsRoutes.stream(instruments)",
        (u, s, sec, _, inst, log) => AlertsRoutes.stream[IO](u, s, sec, inst, log, SseConfig.default)
      ) *>
      checkOverload(
        "AlertsApi.routes(telemetry)",
        (u, s, _, rej, _, log) =>
          AlertsApi.routes[IO](
            u,
            s,
            Nil,
            capabilities,
            AlertsTestServer.codec,
            rej,
            Telemetry.noop[IO],
            log,
            RbacGuard.allowAll[IO]
          )
      ) *>
      checkOverload(
        "AlertsApi.routes(instruments)",
        (u, s, _, rej, inst, log) =>
          AlertsApi.routes[IO](
            u,
            s,
            Nil,
            capabilities,
            AlertsTestServer.codec,
            rej,
            inst,
            log,
            RbacGuard.allowAll[IO]
          )
      )
  }
}
