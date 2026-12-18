package kui.metrics.app

import cats.effect.{IO, Ref}
import sttp.tapir.AnyEndpoint

import kui.config.ClusterConfig
import kui.http.principal.RbacGuard
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, RoleName, UserName}
import kui.metrics.contract.MetricsEndpoints
import kui.security.rbac.*
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The permission check `MetricsWiring` builds for this service, asked the questions `SecuredRoutes` asks.
  *
  * ==Why these cases exist==
  *
  * The wiring used to build its guard as an anonymous decorator that forwarded `authorize`,
  * `authorizeWithBody` and `authorizeResources`, and left the two segment-aware methods — the only two
  * `SecuredRoutes` calls — on the trait's defaults, which re-split the decoded, joined path instead of
  * reading the segments Tapir routed. It is now `RbacGuard.live`, which forwards all of them.
  *
  * ==The %2F case, for a service whose only path parameter is the cluster==
  *
  * Every metrics endpoint is `/internal/v1/clusters/{clusterId}/metrics/<card>`, and a cluster id is a slug
  * Tapir refuses before any guard runs. So a routed metrics request cannot today produce a joined path that
  * disagrees with its segments — but the guard is what has to stay right the day an endpoint gains a
  * free-form parameter. The first case hands it exactly that disagreement, the shape a `%2F` produces, and
  * asserts that the decision follows the segments.
  */
final class MetricsPermissionsSuite extends KuiIOSuite {

  private val prod: ClusterId = ClusterId.unsafe("prod")
  private val staging: ClusterId = ClusterId.unsafe("staging")

  private val viewer: RoleName = RoleName.unsafe("metrics-viewer")

  private val alice: Principal = Principal(UserName.unsafe("alice"), Set(viewer), PrincipalKind.Session)

  private val nobody: Principal = Principal(UserName.unsafe("mallory"), Set.empty, PrincipalKind.Session)

  private def cluster(id: ClusterId, readOnly: Boolean = false): ClusterConfig =
    ClusterConfig(
      id,
      id.value,
      BootstrapServers.unsafe("127.0.0.1:1"),
      ClusterSecurity.Plaintext,
      ClientProperties.empty,
      readOnly,
      AdminTuning.default
    )

  /** The live collectors' snapshot, as `ClusterCollectors.current` shapes it. */
  private def snapshot(clusters: ClusterConfig*): Map[ClusterId, (ClusterConfig, Unit)] =
    clusters.map(config => config.id -> (config, ())).toMap

  /** `METRICS:VIEW` for [[viewer]], on one cluster only. */
  private def viewOn(on: ClusterId): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = viewer,
          clusters = Set(on),
          subjects = Nil,
          permissions = List(RbacPolicy.permission(Resource.Metrics, None, Set(Action.MetricsView)))
        )
      ),
      defaultRole = None
    )

  private def wired(rbac: RbacPolicy, clusters: ClusterConfig*)(
      logger: FakeStructuredLogger[IO]
  ): RbacGuard[IO] =
    MetricsWiring.permissionsOver[IO, Unit](rbac, IO.pure(snapshot(clusters*)), logger)

  private def forbidden(decision: Either[KuiError, Unit]): Either[String, Unit] =
    decision.left.map(_.code.wire)

  /** The guard this suite's subject replaced, rebuilt as the control: the segment-aware methods left on the
    * trait's defaults.
    */
  private def withoutSegments(rbac: RbacPolicy, logger: FakeStructuredLogger[IO]): RbacGuard[IO] =
    new RbacGuard[IO] {
      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): IO[Either[KuiError, Unit]] =
        RbacGuard
          .fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
          .authorize(principal, endpoint, requestPath)
    }

  /** The segments Tapir routed `GET /internal/v1/clusters/prod/metrics/throughput` on. */
  private val prodSegments: List[String] = List("internal", "v1", "clusters", "prod", "metrics", "throughput")

  test("a decision follows the decoded segments, never a re-split of the joined path") {
    // The joined path names `staging` where the segments name `prod`: the disagreement a `%2F` inside a
    // path parameter produces. The cluster the request was routed for is the segments' one.
    val shifted = "/internal/v1/clusters/staging/metrics/throughput"

    for {
      logger <- FakeStructuredLogger[IO]
      onProd <- wired(viewOn(prod), cluster(prod), cluster(staging))(logger)
        .authorizeSegments(alice, MetricsEndpoints.throughput, shifted, prodSegments)
      onStaging <- wired(viewOn(staging), cluster(prod), cluster(staging))(logger)
        .authorizeSegments(alice, MetricsEndpoints.throughput, shifted, prodSegments)
      controlOnStaging <- withoutSegments(viewOn(staging), logger)
        .authorizeSegments(alice, MetricsEndpoints.throughput, shifted, prodSegments)
    } yield {
      assertEquals(onProd, Right(()))
      assertEquals(forbidden(onStaging), Left("KUI-FORBIDDEN"))
      // The control: the replaced decorator decided for `staging`, the cluster the request was not for.
      assertEquals(controlOnStaging, Right(()))
    }
  }

  test("every endpoint is decided for the cluster its path names") {
    MetricsEndpoints.all.foldLeft(IO.unit) { (previous, endpoint) =>
      val path = endpoint.showPathTemplate().takeWhile(_ != '?').replace("{clusterId}", prod.value)
      val segments = path.split('/').toList.filter(_.nonEmpty)

      previous *> FakeStructuredLogger[IO].flatMap { logger =>
        for {
          allowed <- wired(viewOn(prod), cluster(prod))(logger).authorizeSegments(
            alice,
            endpoint,
            path,
            segments
          )
          refused <- wired(viewOn(staging), cluster(prod), cluster(staging))(logger)
            .authorizeSegments(alice, endpoint, path, segments)
        } yield {
          assertEquals(allowed, Right(()), path)
          assertEquals(forbidden(refused), Left("KUI-FORBIDDEN"), path)
        }
      }
    }
  }

  test("authorizeResources refuses an access the principal holds no permission for") {
    val access = List(ResourceAccess.unnamed(Resource.Metrics, Action.MetricsView))

    for {
      logger <- FakeStructuredLogger[IO]
      guard = wired(viewOn(prod), cluster(prod))(logger)
      refused <- guard.authorizeResources(nobody, prod, "metrics.throughput", access)
      allowed <- guard.authorizeResources(alice, prod, "metrics.throughput", access)
    } yield {
      assertEquals(forbidden(refused), Left("KUI-FORBIDDEN"))
      assertEquals(allowed, Right(()))
    }
  }

  test("a cluster no profile names is read-only, and the profiles are read for every decision") {
    // No metrics endpoint alters anything, so the read-only gate is asked here through an altering access:
    // what is under test is the flag the wiring derives, which is fail-closed for a cluster it cannot name.
    val altering = List(ResourceAccess.named(Resource.Topic, "orders", Action.TopicCreate))

    for {
      logger <- FakeStructuredLogger[IO]
      current <- Ref.of[IO, Map[ClusterId, (ClusterConfig, Unit)]](snapshot(cluster(prod)))
      guard = MetricsWiring.permissionsOver[IO, Unit](RbacPolicy.Disabled, current.get, logger)
      writable <- guard.authorizeResources(alice, prod, "topics.create", altering)
      unknown <- guard.authorizeResources(alice, staging, "topics.create", altering)
      _ <- current.set(snapshot(cluster(prod, readOnly = true)))
      onceReadOnly <- guard.authorizeResources(alice, prod, "topics.create", altering)
    } yield {
      assertEquals(writable, Right(()))
      assertEquals(forbidden(unknown), Left("KUI-FORBIDDEN"))
      assertEquals(forbidden(onceReadOnly), Left("KUI-FORBIDDEN"))
    }
  }
}
