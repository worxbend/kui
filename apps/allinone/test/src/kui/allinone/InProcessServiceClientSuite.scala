package kui.allinone

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Deferred
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Stream
import io.opentelemetry.api.trace.SpanKind as OtelSpanKind
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import org.typelevel.otel4s.metrics.Meter
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.Tracer

import kui.cluster.api.ClusterApi
import kui.cluster.contract.ClusterEndpoints
import kui.gateway.application.client.ServiceClient
import kui.http.health.HealthEndpoints
import kui.http.principal.PrincipalVerification
import kui.http.sse.SseEvent
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{Secret, ServiceId}
import kui.observability.{KuiInterceptors, Telemetry}
import kui.security.{JwsPrincipalCodec, PrincipalCodec, SigningKey}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** That calling a service in memory and calling it over a socket produce the same answer.
  *
  * This is the enforcement of ADR-005, and it is the only test in the module that has to exist. The ADR's
  * argument is that a gateway with two ways of calling a service will grow a bug that appears in one shape
  * and not the other, and the way KUI avoids that is by having one client implementation and two transports
  * under it. That claim is worth exactly as much as the evidence for it, so every case here asks the same
  * question twice — once through `InProcessServiceClient`, once through `SttpServiceClient` against a real
  * loopback listener — and asserts the two answers are *equal*, not merely both plausible.
  *
  * The failures matter more than the successes. A success is a JSON body that either decodes or does not; a
  * failure travels as a status code, an error envelope and an error code, and it is the half where a second
  * code path would show up first — as a business error that became a generic upstream error, or a 400 that
  * became a 500.
  */
final class InProcessServiceClientSuite extends KuiIOSuite {

  /** The two clients over one service, run for every case rather than shared, so that no case can be made to
    * pass by state another one left behind.
    */
  private def both[A](use: AllInOneFixture.BothTransports => IO[A]): IO[A] =
    AllInOneFixture.bothTransports.use(use)

  /** Asks both clients the same thing and hands back the two answers. */
  private def ask[A](
      transports: AllInOneFixture.BothTransports
  )(call: ServiceClient[IO] => IO[Either[KuiError, A]]): IO[(Either[KuiError, A], Either[KuiError, A])] =
    (call(transports.inProcess), call(transports.overHttp)).tupled

  test("producesTheSameResultAsTheHttpClientForEverySampleEndpoint") {
    both { transports =>
      for {
        clusters <- ask(transports)(
          _.call(ClusterEndpoints.listClusters, ())(AllInOneFixture.context)
        )
        capabilities <- ask(transports)(
          _.callPublic(HealthEndpoints.capabilities, ())(AllInOneFixture.context)
        )
        readiness <- ask(transports)(
          _.callPublic(HealthEndpoints.ready, ())(AllInOneFixture.context)
        )
      } yield {
        // The rows are the whole of the cluster list that is not a timestamp. `generatedAt` is read from
        // the real clock and is genuinely different between two calls a millisecond apart, in either
        // transport, so comparing it would be asserting that time does not pass.
        assertEquals(
          clusters._1.map(_.items),
          clusters._2.map(_.items),
          "the cluster list must not depend on how the service was called"
        )
        assertEquals(capabilities._1, capabilities._2, "the capability document must be transport-agnostic")
        assertEquals(
          readiness._1.map(_.ready),
          readiness._2.map(_.ready),
          "the readiness verdict must be transport-agnostic"
        )
      }
    }
  }

  test("producesTheSameFailureAsTheHttpClientWhenTheUseCaseRefuses") {
    // A cluster nothing is configured under is a real `KuiError` raised by a use case and carried back as
    // an error envelope — not a transport failure. If the in-process path skipped the envelope and
    // reported "the upstream answered 404", the two codes would differ here and nowhere else.
    both { transports =>
      ask(transports)(
        _.call(ClusterEndpoints.getCluster, EmptyClusterUseCases.UnknownCluster)(AllInOneFixture.context)
      ).map { (inProcess, overHttp) =>
        assertEquals(
          inProcess.leftMap(_.code),
          overHttp.leftMap(_.code),
          "a business failure must survive both transports as the same error code"
        )
        assertEquals(
          inProcess.leftMap(_.code),
          Left(ErrorCode.ClusterNotFound),
          "a cluster that is not configured is a not-found failure, not an upstream failure"
        )
      }
    }
  }

  test("propagatesThePrincipalAsAValueWithoutASignature") {
    // Two halves, and both are needed. The first says the unsigned token is genuinely accepted: the call
    // travels through the service's real `PrincipalInterceptor` and `PrincipalVerification`, so a success
    // means the claims arrived, the audience matched and the request digest matched.
    val accepted = both { transports =>
      transports.inProcess
        .call(ClusterEndpoints.listClusters, ())(AllInOneFixture.context)
        .map(result =>
          assertEquals(
            result.map(_.items),
            Right(Nil),
            s"the in-process principal must be accepted with an empty cluster list, got $result"
          )
        )
    }

    // The second says the service is not simply waving everything through. Handed a codec that expects a
    // real signature, the very same unsigned token is refused — which is what proves the first half was an
    // acceptance rather than an absence of checking.
    //
    // The refusal reaches the caller as `KUI-UPSTREAM-AUTH`, not as the `KUI-UNAUTHENTICATED` the service
    // answered: a service refusing the principal the *caller* minted is the caller's fault and not the
    // browser's, and `SttpServiceClient.errorOf` — which the in-process transport shares — maps exactly that
    // refusal so that a broken key is not read as "your session is over".
    val refusedWhenSigningIsExpected =
      FakeStructuredLogger[IO].flatMap { logger =>
        AllInOneFixture
          .cluster(logger, codec = signingCodec)
          .use { service =>
            AllInOneFixture
              .inProcessClient(service, codec = PrincipalCodec.inProcess[IO])
              .call(ClusterEndpoints.listClusters, ())(AllInOneFixture.context)
              .map(result =>
                assertEquals(
                  result.leftMap(_.code),
                  Left(ErrorCode.UpstreamAuth),
                  "a service configured to expect signatures must refuse an unsigned claim set"
                )
              )
          }
      }

    accepted *> refusedWhenSigningIsExpected
  }

  /** A codec that verifies real HS256 signatures. Thirty-two bytes is the shortest key the algorithm accepts.
    */
  private def signingCodec: PrincipalCodec[IO] =
    JwsPrincipalCodec
      .make[IO](
        NonEmptyList.one(
          SigningKey(
            "aio-test-1",
            Secret(Array.fill[Byte](32)(7)),
            java.time.Instant.parse("2020-01-01T00:00:00Z")
          )
        ),
        "kui-gateway"
      )
      .fold(weak => sys.error(s"the test signing key is unusable: ${weak.message}"), identity)

  test("anInProcessClientHasNoCircuitToReport") {
    // The empty stream is the truthful answer rather than a stub. There is no connection to a peer, so
    // there is nothing a breaker could open on, and the capability fold reads "no breaker signal" — which
    // is different from, and must not be reported as, "the breaker is closed and healthy".
    AllInOneFixture.bothTransports.use { transports =>
      transports.inProcess.circuitStates.compile.toList.map(events =>
        assertEquals(events, Nil, "an in-process client reports no circuit transitions, ever")
      )
    }
  }

  test("callTimeout bounds a hung in-process endpoint and surfaces ErrorCode.Timeout") {
    TestControl.executeEmbed {
      for {
        cancelled <- Deferred[IO, Unit]
        hangingRoute = HealthEndpoints.ready.serverLogicSuccess[IO](_ =>
          IO.never.onCancel(cancelled.complete(()).void)
        )
        client = InProcessServiceClient.make[IO](
          AllInOneFixture.Cluster,
          List(hangingRoute),
          interceptors = Nil,
          AllInOneFixture.principals,
          callTimeout = 250.millis
        )
        result <- client.callPublic(HealthEndpoints.ready, ())(AllInOneFixture.context)
        _ <- cancelled.get.timeout(1.second)
      } yield assertEquals(
        result.leftMap(_.code),
        Left(ErrorCode.Timeout),
        s"a hung in-process call must fail with Timeout, got $result"
      )
    }
  }

  test(
    "in-process finite and streaming calls propagate W3C traceparent so downstream spans join gateway trace"
  ) {
    OtelJavaTestkit
      .inMemory[IO](_.addTextMapPropagators(W3CTraceContextPropagator.getInstance()))
      .use { testkit =>
        val telemetry = Telemetry.fromProviders[IO](testkit.tracerProvider, testkit.meterProvider)
        val streamingServiceId = ServiceId.unsafe("alerts")
        val streamEndpoint = StreamingEndpoint.ticks
        val streamPayload = Stream
          .emits(List(SseEvent.done(kui.contracts.sse.DoneReason.Exhausted, None)))
          .covary[IO]
          .through(kui.http.sse.Sse.encode)

        for {
          logger <- FakeStructuredLogger[IO]
          gatewayTracer <- telemetry.tracer("kui.gateway")

          // 1. Finite call through real ClusterApi interceptors (including Otel4sTracing).
          clusterMeter <- telemetry.meter("kui.cluster")
          rejections <- PrincipalVerification.rejectionCounter[IO](clusterMeter)
          clusterInterceptors <- ClusterApi.interceptors[IO](telemetry, rejections, logger)
          clusterRoutes <- AllInOneFixture.cluster(logger).use(svc => IO.pure(svc.routes))
          clusterClient = InProcessServiceClient.make[IO](
            ClusterApi.Id,
            clusterRoutes,
            clusterInterceptors,
            AllInOneFixture.principals,
            telemetry
          )
          finiteResult <- gatewayTracer.span("kui.gateway.cluster.list").surround {
            clusterClient.call(ClusterEndpoints.listClusters, ())(AllInOneFixture.context)
          }

          // 2. Streaming call through real KuiInterceptors (including Otel4sTracing).
          streamInterceptors <- KuiInterceptors.serverInterceptors[IO](telemetry, "kui-alerts")
          streamRoute = streamEndpoint
            .serverSecurityLogicSuccess[Unit, IO](_ => IO.unit)
            .serverLogicSuccess(_ => _ => IO.pure(streamPayload))
          streamClient = InProcessServiceClient.make[IO](
            streamingServiceId,
            List(streamRoute),
            streamInterceptors,
            AllInOneFixture.principals,
            telemetry
          )
          streamedEvents <- gatewayTracer.span("kui.gateway.alerts.stream").surround {
            streamClient.stream(streamEndpoint, ())(AllInOneFixture.context).compile.toList
          }

          spans <- testkit.finishedSpans
        } yield {
          assert(finiteResult.isRight, s"finite call failed: $finiteResult")
          assertEquals(streamedEvents.map(_.name), List("done"))

          val gwFinite = spans
            .find(_.getName == "kui.gateway.cluster.list")
            .getOrElse(fail(s"missing gateway finite span in ${spans.map(_.getName)}"))
          val clientFinite = spans
            .find(s => s.getName == "GET cluster" && s.getKind == OtelSpanKind.CLIENT)
            .getOrElse(fail(s"missing in-process client span in ${spans.map(_.getName)}"))
          val downstreamFinite = spans
            .find(s => s.getName.startsWith("kui.cluster.") && s.getKind == OtelSpanKind.SERVER)
            .getOrElse(fail(s"missing downstream cluster server span in ${spans.map(_.getName)}"))

          assertEquals(clientFinite.getTraceId, gwFinite.getTraceId)
          assertEquals(clientFinite.getParentSpanId, gwFinite.getSpanId)
          assertEquals(downstreamFinite.getTraceId, gwFinite.getTraceId)
          assertEquals(downstreamFinite.getParentSpanId, clientFinite.getSpanId)

          val gwStream = spans
            .find(_.getName == "kui.gateway.alerts.stream")
            .getOrElse(fail(s"missing gateway stream span in ${spans.map(_.getName)}"))
          val clientStream = spans
            .find(s => s.getName == "GET alerts" && s.getKind == OtelSpanKind.CLIENT)
            .getOrElse(fail(s"missing in-process streaming client span in ${spans.map(_.getName)}"))
          val downstreamStream = spans
            .find(s => s.getName.startsWith("kui.alerts.") && s.getKind == OtelSpanKind.SERVER)
            .getOrElse(fail(s"missing downstream streaming server span in ${spans.map(_.getName)}"))

          assertEquals(clientStream.getTraceId, gwStream.getTraceId)
          assertEquals(clientStream.getParentSpanId, gwStream.getSpanId)
          assertEquals(downstreamStream.getTraceId, gwStream.getTraceId)
          assertEquals(downstreamStream.getParentSpanId, clientStream.getSpanId)
        }
      }
  }

  test("in-process client with failing telemetry falls back cleanly without breaking calls") {
    val brokenTelemetry = new Telemetry[IO] {
      def tracer(name: String): IO[Tracer[IO]] = IO.raiseError(new RuntimeException("telemetry down"))
      def meter(name: String): IO[Meter[IO]] = IO.raiseError(new RuntimeException("telemetry down"))
    }

    FakeStructuredLogger[IO].flatMap { logger =>
      AllInOneFixture.cluster(logger).use { service =>
        val client = InProcessServiceClient.make[IO](
          ClusterApi.Id,
          service.routes,
          service.interceptors,
          AllInOneFixture.principals,
          brokenTelemetry
        )
        client.call(ClusterEndpoints.listClusters, ())(AllInOneFixture.context).map { result =>
          assertEquals(result.map(_.items), Right(Nil))
        }
      }
    }
  }
}
