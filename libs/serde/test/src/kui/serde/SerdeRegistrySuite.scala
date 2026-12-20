package kui.serde

import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import io.opentelemetry.api.common.AttributeKey
import org.typelevel.log4cats.Logger
import org.typelevel.otel4s.metrics.KuiTestFailingCounterMeter
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit

import kui.kernel.ClusterId
import kui.observability.MetricNames
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** Per-cluster factory resolution, resource release ordering, metrics, and startup logging on
  * [[SerdeRegistry]].
  */
final class SerdeRegistrySuite extends KuiIOSuite {

  private object StubRegistrySerde extends SimpleSerde[IO] {
    val name: SerdeName = SerdeName.SchemaRegistry
    val summary: String = "stub schema registry serde"
    def decode(headers: List[RawHeader], bytes: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
      Right(DeserializeResult.json("{}"))
    def encode(input: String, headers: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
      encodeFailure("unsupported")
    def claims(sample: Array[Byte]): Boolean = false
  }

  private def recordingFactory(events: Ref[IO, Vector[String]], tag: String): SerdeFactory[IO] =
    new SerdeFactory[IO] {
      val name: SerdeName = SerdeName.SchemaRegistry
      val describe: SerdeDescription =
        SerdeDescription(name, "stub registry", coveredByIntegrationTest = false)

      def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
        Resource
          .make(events.update(_ :+ s"serde:$tag:acquire"))(_ => events.update(_ :+ s"serde:$tag:release"))
          .as(Right(StubRegistrySerde))
    }

  test("dynamic resolves factories per cluster profile, records metrics, logs order, and releases LIFO") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val clusterB = ClusterId.unsafe("cluster-b")
    val profileA = SerdeProfile.unconfigured(clusterA, version = 3L)
    val profileB = SerdeProfile.unconfigured(clusterB, version = 5L)

    for {
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      recorded <- Ref.of[IO, List[SerdeProfile]](Nil)
      logger <- FakeStructuredLogger[IO]
      metrics = new SerdeRegistryMetrics[IO] {
        def registryBuilt(profile: SerdeProfile): IO[Unit] = recorded.update(_ :+ profile)
      }
      registry = SerdeRegistry.dynamic[IO](
        factoriesFor = profile =>
          if profile.cluster == clusterA then
            Resource
              .make(events.update(_ :+ "backend:a:acquire"))(_ => events.update(_ :+ "backend:a:release"))
              .as(List(recordingFactory(events, "a")))
          else
            Resource
              .make(events.update(_ :+ "backend:b:acquire"))(_ => events.update(_ :+ "backend:b:release"))
              .as(Nil)
        ,
        metrics = metrics,
        log = Some(logger)
      )
      namesA <- registry.forCluster(profileA).use(cs => IO.pure(cs.all.map(_.name)))
      namesB <- registry.forCluster(profileB).use(cs => IO.pure(cs.all.map(_.name)))
      lifecycle <- events.get
      builds <- recorded.get
      logs <- logger.entries
    } yield {
      assertEquals(namesA.headOption, Some(SerdeName.SchemaRegistry))
      assert(!namesB.contains(SerdeName.SchemaRegistry))
      assertEquals(
        lifecycle,
        Vector(
          "backend:a:acquire",
          "serde:a:acquire",
          "serde:a:release",
          "backend:a:release",
          "backend:b:acquire",
          "backend:b:release"
        )
      )
      assertEquals(builds, List(profileA, profileB))
      val infoMessages = logs.filter(_.level == "info").map(_.message)
      assertEquals(infoMessages.size, 2, clue = logs.toString)
      assert(infoMessages.head.contains("cluster-a") && infoMessages.head.contains("version 3"))
      assert(infoMessages.head.contains(SerdeName.SchemaRegistry.value))
      assert(infoMessages(1).contains("cluster-b") && infoMessages(1).contains("version 5"))
    }
  }

  test("apply delegates to dynamic and preserves static factory resolution, metrics, and logging") {
    val cluster = ClusterId.unsafe("prod")
    val profile = SerdeProfile.unconfigured(cluster, version = 9L)

    for {
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      recorded <- Ref.of[IO, List[SerdeProfile]](Nil)
      logger <- FakeStructuredLogger[IO]
      metrics = new SerdeRegistryMetrics[IO] {
        def registryBuilt(p: SerdeProfile): IO[Unit] = recorded.update(_ :+ p)
      }
      registry = SerdeRegistry[IO](List(recordingFactory(events, "static")), metrics, Some(logger))
      names <- registry.forCluster(profile).use(cs => IO.pure(cs.all.map(_.name)))
      lifecycle <- events.get
      builds <- recorded.get
      logs <- logger.entries
    } yield {
      assertEquals(names.headOption, Some(SerdeName.SchemaRegistry))
      assertEquals(lifecycle, Vector("serde:static:acquire", "serde:static:release"))
      assertEquals(builds, List(profile))
      assertEquals(logs.count(_.level == "info"), 1)
    }
  }

  test("SerdeRegistryMetrics.otel4s records kui.serde.registry.built with cluster and reason attributes") {
    val clusterKey = AttributeKey.stringKey(MetricNames.Attr.Cluster)
    val reasonKey = AttributeKey.stringKey(MetricNames.Attr.Reason)
    val prod = ClusterId.unsafe("prod")
    val staging = ClusterId.unsafe("staging")

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.serde")
        metrics <- SerdeRegistryMetrics.otel4s[IO](meter)
        registry = SerdeRegistry[IO](Nil, metrics)
        _ <- registry.forCluster(SerdeProfile.unconfigured(prod, version = 1L)).use(_ => IO.unit)
        _ <- registry.forCluster(SerdeProfile.unconfigured(prod, version = 2L)).use(_ => IO.unit)
        _ <- registry.forCluster(SerdeProfile.unconfigured(staging, version = 1L)).use(_ => IO.unit)
        collected <- testkit.collectMetrics
      } yield {
        val counts = collected
          .filter(_.getName == MetricNames.SerdeRegistryBuilt)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map(point =>
            (point.getAttributes.get(clusterKey), point.getAttributes.get(reasonKey)) -> point.getValue
          )
          .toMap

        assertEquals(
          counts,
          Map(
            ("prod", SerdeRegistryMetrics.StartupReason) -> 1L,
            ("prod", SerdeRegistryMetrics.ProfileChangeReason) -> 1L,
            ("staging", SerdeRegistryMetrics.StartupReason) -> 1L
          )
        )
      }
    }
  }

  test("SerdeRegistryMetrics.otel4s isolates failing and synchronously throwing counters") {
    val profile = SerdeProfile.unconfigured(ClusterId.unsafe("prod"), version = 1L)
    val raisedMeter = KuiTestFailingCounterMeter(IO.raiseError(new IllegalStateException("counter raised")))
    val throwingMeter = KuiTestFailingCounterMeter(throw new IllegalStateException("counter threw"))

    for {
      raised <- SerdeRegistryMetrics.otel4s[IO](raisedMeter)
      thrown <- SerdeRegistryMetrics.otel4s[IO](throwingMeter)
      _ <- raised.registryBuilt(profile)
      _ <- thrown.registryBuilt(profile)
    } yield ()
  }

  test("dynamic isolates failing metrics and loggers without tearing down acquired serdes") {
    val profile = SerdeProfile.unconfigured(ClusterId.unsafe("prod"), version = 1L)
    val throwingMetrics = new SerdeRegistryMetrics[IO] {
      def registryBuilt(p: SerdeProfile): IO[Unit] = throw new IllegalStateException("metrics threw")
    }
    val raisedMetrics = new SerdeRegistryMetrics[IO] {
      def registryBuilt(p: SerdeProfile): IO[Unit] = IO.raiseError(new IllegalStateException("metrics boom"))
    }
    val throwingLogger: Logger[IO] = new Logger[IO] {
      def error(message: => String): IO[Unit] = IO.unit
      def warn(message: => String): IO[Unit] = IO.unit
      def info(message: => String): IO[Unit] = throw new IllegalStateException("logger threw")
      def debug(message: => String): IO[Unit] = IO.unit
      def trace(message: => String): IO[Unit] = IO.unit
      def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def info(t: Throwable)(message: => String): IO[Unit] = throw new IllegalStateException("logger threw")
      def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
    }
    val raisedLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger raised"))

    for {
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      regRaised = SerdeRegistry.dynamic[IO](
        _ => Resource.pure(List(recordingFactory(events, "raised"))),
        raisedMetrics,
        Some(raisedLogger)
      )
      regThrown = SerdeRegistry.dynamic[IO](
        _ => Resource.pure(List(recordingFactory(events, "thrown"))),
        throwingMetrics,
        Some(throwingLogger)
      )
      firstNames <- regRaised.forCluster(profile).use(cs => IO.pure(cs.all.map(_.name)))
      secondNames <- regThrown.forCluster(profile).use(cs => IO.pure(cs.all.map(_.name)))
      lifecycle <- events.get
    } yield {
      assertEquals(firstNames.headOption, Some(SerdeName.SchemaRegistry))
      assertEquals(secondNames.headOption, Some(SerdeName.SchemaRegistry))
      assertEquals(
        lifecycle,
        Vector(
          "serde:raised:acquire",
          "serde:raised:release",
          "serde:thrown:acquire",
          "serde:thrown:release"
        )
      )
    }
  }
}
