package kui.kafka

import java.time.Instant
import java.util.concurrent.{
  CompletionException,
  ExecutionException,
  TimeoutException as JavaTimeoutException
}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.data.MetricData
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.*
import org.typelevel.otel4s.metrics.{KuiTestFailingMeter, Meter}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.Tracer

import kui.kafka.admin.StubAdmin
import kui.kernel.ClusterId
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, InfrastructureError, KuiError}
import kui.observability.{MetricNames, Telemetry, UpstreamOutcome}
import kui.testkit.KuiIOSuite

/** Behavioral coverage of [[AdminMetrics.outcomeOf]] and [[AdminMetrics.otel]].
  *
  * `outcomeOf` depends on pattern-match ordering: reconnect-class `ApiException` subclasses
  * (`SaslAuthenticationException`, `SslAuthenticationException`, `BrokerNotAvailableException`) must classify
  * as `UpstreamOutcome.Unreachable` before falling into the general `ApiException => ClientError` branch, and
  * `Otel.timed` must record nothing when cancelled so dashboards do not acquire phantom latency buckets.
  */
final class AdminMetricsSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod")
  private val ClusterKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Cluster)
  private val OperationKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Operation)
  private val OutcomeKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Outcome)

  private def telemetryOf(testkit: OtelJavaTestkit[IO]): Telemetry[IO] =
    Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

  private def durationMetrics(metrics: List[MetricData]): List[MetricData] =
    metrics.filter(_.getName == MetricNames.KafkaAdminDuration)

  private def durationCounts(metrics: List[MetricData]): Map[(String, String, String), Long] =
    durationMetrics(metrics)
      .flatMap(_.getHistogramData.getPoints.asScala.toList)
      .map { point =>
        val attrs = point.getAttributes
        (attrs.get(ClusterKey), attrs.get(OperationKey), attrs.get(OutcomeKey)) -> point.getCount
      }
      .toMap

  // ---------------------------------------------------------------- outcomeOf

  test(
    "outcomeOf classifies success, timeouts, reconnect ApiExceptions, client ApiExceptions, and server errors"
  ) {
    assertEquals(AdminMetrics.outcomeOf(Right("ok")), UpstreamOutcome.Success)
    assertEquals(
      AdminMetrics.outcomeOf(Left(new TimeoutException("kafka timeout"))),
      UpstreamOutcome.Timeout
    )
    assertEquals(
      AdminMetrics.outcomeOf(Left(new JavaTimeoutException("java timeout"))),
      UpstreamOutcome.Timeout
    )

    // Reconnect-class exceptions that are also `ApiException` subclasses must precede `case _: ApiException`.
    val reconnectApiExceptions: List[Throwable] = List(
      new SaslAuthenticationException("bad sasl"),
      new SslAuthenticationException("bad tls"),
      new BrokerNotAvailableException("broker down")
    )
    reconnectApiExceptions.foreach { failure =>
      assert(failure.isInstanceOf[ApiException], s"expected ApiException subclass: $failure")
      assertEquals(AdminMetrics.outcomeOf(Left(failure)), UpstreamOutcome.Unreachable, failure.toString)
    }

    val clientErrors: List[Throwable] = List(
      new UnknownTopicOrPartitionException("missing topic"),
      new ClusterAuthorizationException("denied"),
      new GroupNotEmptyException("has members"),
      new InvalidRequestException("bad request")
    )
    clientErrors.foreach { failure =>
      assertEquals(AdminMetrics.outcomeOf(Left(failure)), UpstreamOutcome.ClientError, failure.toString)
    }

    assertEquals(
      AdminMetrics.outcomeOf(Left(new IllegalStateException("bug"))),
      UpstreamOutcome.ServerError
    )
  }

  test("outcomeOf unwraps CompletionException and ExecutionException before classifying") {
    assertEquals(
      AdminMetrics.outcomeOf(Left(new CompletionException(new TimeoutException("wrapped timeout")))),
      UpstreamOutcome.Timeout
    )
    assertEquals(
      AdminMetrics.outcomeOf(
        Left(new CompletionException(new ExecutionException(new BrokerNotAvailableException("down"))))
      ),
      UpstreamOutcome.Unreachable
    )
    assertEquals(
      AdminMetrics.outcomeOf(Left(new ExecutionException(new ClusterAuthorizationException("denied")))),
      UpstreamOutcome.ClientError
    )
    assertEquals(
      AdminMetrics.outcomeOf(Left(new CompletionException(new IllegalStateException("unexpected")))),
      UpstreamOutcome.ServerError
    )
  }

  test(
    "outcomeOf aligns RetriableException, AuthenticationException, ConfigException, and UnknownServerException with KafkaErrorMapper"
  ) {
    val unreachableErrors: List[Throwable] = List(
      new ConfigException("bootstrap.servers", "bad:host", "invalid"),
      new AuthenticationException("custom auth failure"),
      new DisconnectException("disconnected"),
      new NetworkException("network broken"),
      new CoordinatorNotAvailableException("coordinator unavailable"),
      new LeaderNotAvailableException("leader unavailable"),
      new NotLeaderOrFollowerException("not leader"),
      new NotEnoughReplicasException("not enough replicas")
    )
    unreachableErrors.foreach { failure =>
      assertEquals(AdminMetrics.outcomeOf(Left(failure)), UpstreamOutcome.Unreachable, failure.toString)
    }

    assertEquals(
      AdminMetrics.outcomeOf(Left(new UnknownServerException("broker 500"))),
      UpstreamOutcome.ServerError
    )
    assertEquals(
      AdminMetrics.outcomeOf(Left(new CompletionException(new UnknownServerException("wrapped 500")))),
      UpstreamOutcome.ServerError
    )

    // AdminInvalidation.reconnectClasses remains the closed four-class set.
    assertEquals(
      AdminInvalidation.reconnectClasses,
      Set[Class[? <: Throwable]](
        classOf[TimeoutException],
        classOf[SaslAuthenticationException],
        classOf[SslAuthenticationException],
        classOf[BrokerNotAvailableException]
      )
    )
  }

  test("outcomeOf classifies KafkaClientConfigurationFailure algebraically across every KuiError branch") {
    val cases: List[(KuiError, UpstreamOutcome)] = List(
      InfrastructureError.Timeout("admin", 5000L) -> UpstreamOutcome.Timeout,
      InfrastructureError.Unreachable("kafka", "cannot reach") -> UpstreamOutcome.Unreachable,
      InfrastructureError.AuthFailed("kafka") -> UpstreamOutcome.Unreachable,
      InfrastructureError.CircuitOpen("kafka", Instant.EPOCH) -> UpstreamOutcome.Unreachable,
      InfrastructureError.Upstream("kafka", 502) -> UpstreamOutcome.ServerError,
      InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "remote down", Nil) ->
        UpstreamOutcome.ServerError,
      InfrastructureError.SerdeUnavailable("SchemaRegistry", "down") -> UpstreamOutcome.ServerError,
      ApplicationError.Unsupported("aws-msk-iam") -> UpstreamOutcome.ClientError,
      ApplicationError.Invalid("bad config", Nil) -> UpstreamOutcome.ClientError,
      DomainError.InvariantViolation("bad property", Nil) -> UpstreamOutcome.ClientError
    )

    cases.foreach { (error, expected) =>
      val wrapped = KafkaClientConfigurationFailure(error)
      assertEquals(AdminMetrics.outcomeOf(Left(wrapped)), expected, error.toString)
      assertEquals(
        AdminMetrics.outcomeOf(Left(new CompletionException(wrapped))),
        expected,
        s"wrapped $error"
      )
    }
  }

  // ---------------------------------------------------------------- noop

  test("noop passes values and failures through unchanged") {
    val boom = new IllegalStateException("boom")
    val noop = AdminMetrics.noop[IO]

    for {
      ok <- noop.timed(cluster, "describeCluster")(IO.pure(42))
      failed <- noop.timed(cluster, "describeCluster")(IO.raiseError[Int](boom)).attempt
    } yield {
      assertEquals(ok, 42)
      assert(failed.left.exists(_ eq boom), s"expected original error, got $failed")
    }
  }

  // ---------------------------------------------------------------- otel

  test("otel records duration in seconds with cluster, operation, and outcome attributes on success") {
    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        metrics <- AdminMetrics.otel[IO](telemetryOf(testkit))
        value <- metrics.timed(cluster, "describeCluster")(IO.sleep(250.millis).as("cluster-1"))
        collected <- testkit.collectMetrics
      } yield (value, collected)
    }

    TestControl.executeEmbed(program).map { (value, collected) =>
      assertEquals(value, "cluster-1")
      val histograms = durationMetrics(collected)
      assertEquals(histograms.size, 1)
      assertEquals(histograms.head.getUnit, "s")

      val points = histograms.flatMap(_.getHistogramData.getPoints.asScala.toList)
      assertEquals(points.size, 1)
      val point = points.head
      assertEquals(point.getCount, 1L)
      assertEqualsDouble(point.getSum, 0.25, 1e-6)
      assertEquals(point.getAttributes.get(ClusterKey), cluster.value)
      assertEquals(point.getAttributes.get(OperationKey), "describeCluster")
      assertEquals(point.getAttributes.get(OutcomeKey), UpstreamOutcome.Success.wire)
    }
  }

  test("otel records failure outcomes and re-raises the original throwable") {
    val timeout = new TimeoutException("timed out")
    val unreachable = new BrokerNotAvailableException("down")
    val clientError = new UnknownTopicOrPartitionException("missing")
    val serverError = new IllegalStateException("boom")

    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        metrics <- AdminMetrics.otel[IO](telemetryOf(testkit))
        r1 <- metrics
          .timed(cluster, "listTopics")(IO.sleep(100.millis) >> IO.raiseError[Unit](timeout))
          .attempt
        r2 <- metrics.timed(cluster, "describeCluster")(IO.raiseError[Unit](unreachable)).attempt
        r3 <- metrics.timed(cluster, "describeTopics")(IO.raiseError[Unit](clientError)).attempt
        r4 <- metrics.timed(cluster, "describeConfigs")(IO.raiseError[Unit](serverError)).attempt
        collected <- testkit.collectMetrics
      } yield (List(r1, r2, r3, r4), collected)
    }

    TestControl.executeEmbed(program).map { (results, collected) =>
      assert(results(0).left.exists(_ eq timeout), results(0).toString)
      assert(results(1).left.exists(_ eq unreachable), results(1).toString)
      assert(results(2).left.exists(_ eq clientError), results(2).toString)
      assert(results(3).left.exists(_ eq serverError), results(3).toString)

      assertEquals(
        durationCounts(collected),
        Map(
          (cluster.value, "listTopics", UpstreamOutcome.Timeout.wire) -> 1L,
          (cluster.value, "describeCluster", UpstreamOutcome.Unreachable.wire) -> 1L,
          (cluster.value, "describeTopics", UpstreamOutcome.ClientError.wire) -> 1L,
          (cluster.value, "describeConfigs", UpstreamOutcome.ServerError.wire) -> 1L
        )
      )
    }
  }

  test("otel records zero samples when the timed effect is cancelled") {
    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        metrics <- AdminMetrics.otel[IO](telemetryOf(testkit))
        entered <- Deferred[IO, Unit]
        fiber <- metrics
          .timed(cluster, "describeLogDirs")(entered.complete(()).void >> IO.never[Unit])
          .start
        _ <- entered.get
        _ <- IO.sleep(1.second)
        _ <- fiber.cancel
        collected <- testkit.collectMetrics
      } yield collected
    }

    TestControl.executeEmbed(program).map { collected =>
      assertEquals(durationCounts(collected), Map.empty[(String, String, String), Long])
    }
  }

  private def failingHistogramTelemetry(onRecord: => IO[Unit]): Telemetry[IO] =
    new Telemetry[IO] {
      def tracer(name: String): IO[Tracer[IO]] = IO.pure(Tracer.noop[IO])
      def meter(name: String): IO[Meter[IO]] = IO.pure(KuiTestFailingMeter(onRecord))
    }

  test("otel preserves succeeded results and reconnect failures when histogram recording fails") {
    val boom = new TimeoutException("broker unreachable")
    val telemetryFailure = new IllegalStateException("otel collector exploded")

    val checkWith = (telemetry: Telemetry[IO]) =>
      for {
        metrics <- AdminMetrics.otel[IO](telemetry)
        ok <- metrics.timed(cluster, "createTopics")(IO.pure("committed"))
        failed <- metrics.timed(cluster, "describeCluster")(IO.raiseError[String](boom)).attempt
      } yield {
        assertEquals(ok, "committed")
        assert(failed.left.exists(_ eq boom), s"expected original Kafka error, got $failed")
      }

    checkWith(failingHistogramTelemetry(IO.raiseError(telemetryFailure))) >>
      checkWith(failingHistogramTelemetry(throw telemetryFailure))
  }

  test("otel histogram failure does not suppress AdminClientPool dead-client invalidation") {
    val conn = ClusterConnection(
      id = cluster,
      bootstrapServers = BootstrapServers.unsafe("broker:9092"),
      security = ClusterSecurity.Plaintext,
      overrides = ClientProperties.empty,
      admin = AdminTuning.default
    )
    val timeout = new TimeoutException("timed out")
    val telemetry = failingHistogramTelemetry(IO.raiseError(new RuntimeException("histogram broke")))

    for {
      metrics <- AdminMetrics.otel[IO](telemetry)
      created <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(created.update(_ + 1).as(StubAdmin(PartialFunction.empty)))(_ => closed.update(_ + 1))
      outcomes <- AdminClientPool.resourceWith[IO](metrics, factory).use { pool =>
        for {
          first <- pool.run(conn, "describeCluster")(_ => IO.raiseError[String](timeout)).attempt
          second <- pool.run(conn, "describeCluster")(_ => IO.pure("recovered"))
        } yield (first, second)
      }
      totalCreated <- created.get
      totalClosed <- closed.get
    } yield {
      assert(outcomes._1.left.exists(_ eq timeout), s"expected original TimeoutException, got ${outcomes._1}")
      assertEquals(outcomes._2, "recovered")
      assertEquals(totalCreated, 2, "histogram failure prevented dead client generation invalidation")
      assertEquals(totalClosed, 2)
    }
  }
}
