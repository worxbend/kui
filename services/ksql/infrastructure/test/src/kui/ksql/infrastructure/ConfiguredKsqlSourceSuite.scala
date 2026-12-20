package kui.ksql.infrastructure

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.IO
import fs2.Stream

import kui.config.{ClusterConfig, KsqlSettings, SafeUrl, UpstreamAuthConfig}
import kui.kernel.ClusterId
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.ksql.application.{KsqlClient, KsqlProfileView}
import kui.ksql.domain.{KsqlObjects, KsqlStatement, QueryFrame, StatementOutcome}
import kui.testkit.KuiIOSuite

final class ConfiguredKsqlSourceSuite extends KuiIOSuite {

  private val zeta = ClusterId.unsafe("zeta")
  private val alpha = ClusterId.unsafe("alpha")
  private val middle = ClusterId.unsafe("middle")

  private val ksqlSettings = KsqlSettings(
    urls = NonEmptyList.one(SafeUrl.unsafe("http://ksqldb:8088")),
    auth = UpstreamAuthConfig.Anonymous,
    callTimeout = 5.seconds,
    streamTimeout = 1.minute
  )

  private def cluster(id: ClusterId, name: String, readOnly: Boolean, withKsql: Boolean): ClusterConfig =
    ClusterConfig(
      id = id,
      name = name,
      bootstrapServers = BootstrapServers.unsafe("localhost:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = readOnly,
      admin = AdminTuning.default,
      ksql = Option.when(withKsql)(ksqlSettings)
    )

  private val dummyClient: KsqlClient[IO] = new KsqlClient[IO] {
    def objects: IO[Either[KuiError, KsqlObjects]] = IO.pure(Right(KsqlObjects.empty))
    def execute(statement: KsqlStatement): IO[Either[KuiError, StatementOutcome]] =
      IO.pure(Right(StatementOutcome.Status("ok", None)))
    def rows(statement: KsqlStatement): Stream[IO, Either[KuiError, QueryFrame]] = Stream.empty
  }

  test("profilesOf sorts by cluster id and propagates displayName, readOnly, and configured flags") {
    val clusters = List(
      cluster(zeta, "Zeta Prod", readOnly = true, withKsql = true),
      cluster(alpha, "Alpha Dev", readOnly = false, withKsql = false),
      cluster(middle, "Middle QA", readOnly = true, withKsql = false)
    )

    val views = ConfiguredKsqlSource.profilesOf(clusters)

    assertEquals(
      views,
      List(
        KsqlProfileView(alpha, "Alpha Dev", readOnly = false, configured = false),
        KsqlProfileView(middle, "Middle QA", readOnly = true, configured = false),
        KsqlProfileView(zeta, "Zeta Prod", readOnly = true, configured = true)
      )
    )
  }

  test("all, profileOf, and client resolve configured clusters and report ClusterNotFound for unknown ids") {
    val clusters = List(
      cluster(zeta, "Zeta", readOnly = true, withKsql = true),
      cluster(alpha, "Alpha", readOnly = false, withKsql = false)
    )
    val source = new ConfiguredKsqlSource[IO](clusters, Map(zeta -> dummyClient))

    for {
      all <- source.all
      foundZeta <- source.profileOf(zeta)
      foundAlpha <- source.profileOf(alpha)
      missing <- source.profileOf(ClusterId.unsafe("unknown"))
      zetaClient <- source.client(zeta)
      alphaClient <- source.client(alpha)
      unknownClient <- source.client(ClusterId.unsafe("unknown"))
    } yield {
      assertEquals(all.map(_.cluster), List(alpha, zeta))
      assertEquals(foundZeta, Right(KsqlProfileView(zeta, "Zeta", readOnly = true, configured = true)))
      assertEquals(foundAlpha, Right(KsqlProfileView(alpha, "Alpha", readOnly = false, configured = false)))
      assertEquals(missing.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(zetaClient.map(_ eq dummyClient), Some(true))
      assertEquals(alphaClient, None)
      assertEquals(unknownClient, None)
    }
  }

  test("resolve returns profile and client atomically for configured, unconfigured, and unknown clusters") {
    val clusters = List(
      cluster(zeta, "Zeta", readOnly = true, withKsql = true),
      cluster(alpha, "Alpha", readOnly = false, withKsql = false)
    )
    val source = new ConfiguredKsqlSource[IO](clusters, Map(zeta -> dummyClient))

    for {
      resolvedZeta <- source.resolve(zeta)
      resolvedAlpha <- source.resolve(alpha)
      resolvedUnknown <- source.resolve(ClusterId.unsafe("unknown"))
    } yield {
      assertEquals(
        resolvedZeta.map { case (view, client) => (view, client.map(_ eq dummyClient)) },
        Right((KsqlProfileView(zeta, "Zeta", readOnly = true, configured = true), Some(true)))
      )
      assertEquals(
        resolvedAlpha,
        Right((KsqlProfileView(alpha, "Alpha", readOnly = false, configured = false), None))
      )
      assertEquals(resolvedUnknown.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }
}
