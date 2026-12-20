package kui.connect.infrastructure

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.IO

import kui.config.{ClusterConfig, ConnectClusterSettings, SafeUrl, UpstreamAuthConfig}
import kui.connect.application.ConnectProfileView
import kui.connect.domain.{ConnectWorkerPort, ConnectorFacts, ConnectorOperation}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, ConnectName, ConnectorName}
import kui.testkit.KuiIOSuite

/** Direct unit tests for [[ConfiguredConnectSource]]: cluster ordering, config-order preservation of Connect
  * names, profile lookup semantics, per-`(ClusterId, ConnectName)` worker isolation, and `profilesOf` parity.
  */
final class ConfiguredConnectSourceSuite extends KuiIOSuite {

  private val prodZ: ClusterId = ClusterId.unsafe("z-prod")
  private val devA: ClusterId = ClusterId.unsafe("a-dev")
  private val stageM: ClusterId = ClusterId.unsafe("m-stage")
  private val unknown: ClusterId = ClusterId.unsafe("ghost-cluster")

  private val zeta: ConnectName = ConnectName.unsafe("zeta")
  private val alpha: ConnectName = ConnectName.unsafe("alpha")
  private val shared: ConnectName = ConnectName.unsafe("payments")
  private val missing: ConnectName = ConnectName.unsafe("unbuilt")

  private def connectSettings(name: ConnectName, port: Int): ConnectClusterSettings =
    ConnectClusterSettings(
      name = name,
      urls = NonEmptyList.one(SafeUrl.unsafe(s"http://connect-$port:8083")),
      auth = UpstreamAuthConfig.Anonymous,
      callTimeout = 5.seconds
    )

  private def clusterConfig(
      id: ClusterId,
      displayName: String,
      readOnly: Boolean,
      connects: List[ConnectClusterSettings]
  ): ClusterConfig =
    ClusterConfig(
      id = id,
      name = displayName,
      bootstrapServers = BootstrapServers.unsafe("broker:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = readOnly,
      admin = AdminTuning.default,
      connect = connects
    )

  private def stubWorker(label: String): ConnectWorkerPort[IO] =
    new ConnectWorkerPort[IO] {
      def connectors: IO[Either[KuiError, ConnectorFacts]] =
        IO.pure(Right(ConnectorFacts(Nil, Nil)))

      def operate(connector: ConnectorName, operation: ConnectorOperation): IO[Either[KuiError, Unit]] =
        IO.pure(Right(()))

      override def toString: String = s"StubWorker($label)"
    }

  private val sampleClusters: List[ClusterConfig] = List(
    clusterConfig(
      id = prodZ,
      displayName = "Production Z",
      readOnly = true,
      connects =
        List(connectSettings(zeta, 8081), connectSettings(shared, 8082), connectSettings(alpha, 8083))
    ),
    clusterConfig(
      id = devA,
      displayName = "Development A",
      readOnly = false,
      connects = Nil
    ),
    clusterConfig(
      id = stageM,
      displayName = "Staging M",
      readOnly = false,
      connects = List(connectSettings(shared, 8084), connectSettings(missing, 8085))
    )
  )

  test(
    "all sorts clusters by ClusterId.value while preserving each cluster's connects in configuration order"
  ) {
    val source = new ConfiguredConnectSource[IO](sampleClusters, Map.empty)

    source.all.map { views =>
      assertEquals(views.map(_.cluster), List(devA, stageM, prodZ))
      assertEquals(views.map(_.displayName), List("Development A", "Staging M", "Production Z"))
      assertEquals(views.map(_.readOnly), List(false, false, true))
      assertEquals(
        views.map(_.connects),
        List(
          Nil,
          List(shared, missing),
          // Deliberately non-alphabetical: must stay in config order rather than sorted by ConnectName.
          List(zeta, shared, alpha)
        )
      )
      assertEquals(views.map(_.configured), List(false, true, true))
    }
  }

  test(
    "profileOf returns exact profile fields for configured and unconfigured clusters and ClusterNotFound for unknown ones"
  ) {
    val source = new ConfiguredConnectSource[IO](sampleClusters, Map.empty)

    for {
      prodProfile <- source.profileOf(prodZ)
      devProfile <- source.profileOf(devA)
      unknownProfile <- source.profileOf(unknown)
    } yield {
      assertEquals(
        prodProfile,
        Right(
          ConnectProfileView(
            cluster = prodZ,
            displayName = "Production Z",
            readOnly = true,
            connects = List(zeta, shared, alpha)
          )
        )
      )
      assertEquals(prodProfile.toOption.map(_.configured), Some(true))
      assertEquals(prodProfile.toOption.map(_.has(shared)), Some(true))
      assertEquals(prodProfile.toOption.map(_.has(missing)), Some(false))

      assertEquals(
        devProfile,
        Right(
          ConnectProfileView(
            cluster = devA,
            displayName = "Development A",
            readOnly = false,
            connects = Nil
          )
        )
      )
      assertEquals(devProfile.toOption.map(_.configured), Some(false))

      assertEquals(
        unknownProfile,
        Left(ApplicationError.NotFound("cluster", unknown.value, ErrorCode.ClusterNotFound))
      )
    }
  }

  test(
    "worker isolates identical ConnectNames across distinct clusters and returns None for unbuilt or unknown pairs"
  ) {
    val prodPaymentsWorker = stubWorker("z-prod/payments")
    val stagePaymentsWorker = stubWorker("m-stage/payments")
    val prodZetaWorker = stubWorker("z-prod/zeta")

    val source = new ConfiguredConnectSource[IO](
      sampleClusters,
      Map(
        (prodZ, shared) -> prodPaymentsWorker,
        (stageM, shared) -> stagePaymentsWorker,
        (prodZ, zeta) -> prodZetaWorker
      )
    )

    for {
      fromProd <- source.worker(prodZ, shared)
      fromStage <- source.worker(stageM, shared)
      fromProdZeta <- source.worker(prodZ, zeta)
      unbuiltConfigured <- source.worker(stageM, missing)
      wrongCluster <- source.worker(devA, shared)
      unknownCluster <- source.worker(unknown, shared)
      unknownConnect <- source.worker(prodZ, ConnectName.unsafe("nonexistent"))
    } yield {
      assert(fromProd.exists(_ eq prodPaymentsWorker), s"expected prod payments worker, got $fromProd")
      assert(fromStage.exists(_ eq stagePaymentsWorker), s"expected stage payments worker, got $fromStage")
      assert(
        fromProd.zip(fromStage).exists((a, b) => a ne b),
        "identical ConnectName across clusters must not alias the same worker"
      )
      assert(fromProdZeta.exists(_ eq prodZetaWorker), s"expected prod zeta worker, got $fromProdZeta")
      assertEquals(unbuiltConfigured, None)
      assertEquals(wrongCluster, None)
      assertEquals(unknownCluster, None)
      assertEquals(unknownConnect, None)
    }
  }

  test("ConfiguredConnectSource.profilesOf produces the exact same views as all") {
    val source = new ConfiguredConnectSource[IO](sampleClusters, Map.empty)

    source.all.map { fromInstance =>
      assertEquals(ConfiguredConnectSource.profilesOf(sampleClusters), fromInstance)
      assertEquals(ConfiguredConnectSource.profilesOf(Nil), Nil)
    }
  }
}
