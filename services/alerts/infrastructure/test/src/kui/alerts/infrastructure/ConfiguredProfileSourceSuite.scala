package kui.alerts.infrastructure

import cats.effect.{IO, Ref}

import kui.alerts.application.ClusterProfileView
import kui.config.ClusterConfig
import kui.kernel.ClusterId
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.ErrorCode
import kui.testkit.KuiIOSuite

final class ConfiguredProfileSourceSuite extends KuiIOSuite {

  private val zeta = ClusterId.unsafe("zeta")
  private val alpha = ClusterId.unsafe("alpha")
  private val unknown = ClusterId.unsafe("unknown")

  private def cluster(id: ClusterId, name: String, readOnly: Boolean): ClusterConfig =
    ClusterConfig(
      id = id,
      name = name,
      bootstrapServers = BootstrapServers.unsafe("127.0.0.1:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = readOnly,
      admin = AdminTuning.default
    )

  test("ConfiguredProfileSource indexes profileOf, sorts all, and exposes connectionFor") {
    val zetaCfg = cluster(zeta, "Zeta Prod", readOnly = true)
    val alphaCfg = cluster(alpha, "Alpha Dev", readOnly = false)
    val source = new ConfiguredProfileSource[IO](List(zetaCfg, alphaCfg))

    for {
      all <- source.all
      foundZeta <- source.profileOf(zeta)
      foundAlpha <- source.profileOf(alpha)
      missing <- source.profileOf(unknown)
    } yield {
      assertEquals(
        all,
        List(
          ClusterProfileView(alpha, "Alpha Dev", readOnly = false),
          ClusterProfileView(zeta, "Zeta Prod", readOnly = true)
        )
      )
      assertEquals(foundZeta, Right(ClusterProfileView(zeta, "Zeta Prod", readOnly = true)))
      assertEquals(foundAlpha, Right(ClusterProfileView(alpha, "Alpha Dev", readOnly = false)))
      assertEquals(missing.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(source.connectionFor(zeta), Some(zetaCfg.connection))
      assertEquals(source.connectionFor(unknown), None)
    }
  }

  test("live, liveIndexed, and liveIndexedBy reflect updates without stale state") {
    val alphaCfg = cluster(alpha, "Alpha", readOnly = false)
    val zetaCfg = cluster(zeta, "Zeta", readOnly = true)

    for {
      listRef <- Ref.of[IO, List[ClusterConfig]](List(zetaCfg, alphaCfg))
      mapRef <- Ref.of[IO, Map[ClusterId, ClusterConfig]](Map(zeta -> zetaCfg, alpha -> alphaCfg))
      pairRef <- Ref.of[IO, Map[ClusterId, (ClusterConfig, String)]](
        Map(zeta -> (zetaCfg, "z"), alpha -> (alphaCfg, "a"))
      )
      live = ConfiguredProfileSource.live[IO](listRef.get)
      indexed = ConfiguredProfileSource.liveIndexed[IO](mapRef.get)
      indexedBy = ConfiguredProfileSource.liveIndexedBy[IO, (ClusterConfig, String)](pairRef.get)(_._1)

      _ <- listRef.set(List(alphaCfg.copy(name = "Alpha 2", readOnly = true)))
      _ <- mapRef.set(Map(alpha -> alphaCfg.copy(name = "Alpha 2", readOnly = true)))
      _ <- pairRef.set(Map(alpha -> (alphaCfg.copy(name = "Alpha 2", readOnly = true), "a2")))

      liveAll <- live.all
      liveAlpha <- live.profileOf(alpha)
      liveZeta <- live.profileOf(zeta)

      idxAll <- indexed.all
      idxAlpha <- indexed.profileOf(alpha)
      idxZeta <- indexed.profileOf(zeta)

      byAll <- indexedBy.all
      byAlpha <- indexedBy.profileOf(alpha)
      byZeta <- indexedBy.profileOf(zeta)
    } yield {
      val expected = ClusterProfileView(alpha, "Alpha 2", readOnly = true)
      assertEquals(liveAll, List(expected))
      assertEquals(liveAlpha, Right(expected))
      assertEquals(liveZeta.left.map(_.code), Left(ErrorCode.ClusterNotFound))

      assertEquals(idxAll, List(expected))
      assertEquals(idxAlpha, Right(expected))
      assertEquals(idxZeta.left.map(_.code), Left(ErrorCode.ClusterNotFound))

      assertEquals(byAll, List(expected))
      assertEquals(byAlpha, Right(expected))
      assertEquals(byZeta.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }
}
