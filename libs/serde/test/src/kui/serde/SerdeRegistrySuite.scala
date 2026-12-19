package kui.serde

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*

import kui.kernel.ClusterId
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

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
}
