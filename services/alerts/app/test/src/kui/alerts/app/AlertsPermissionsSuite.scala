package kui.alerts.app

import cats.effect.{IO, Ref}
import sttp.tapir.AnyEndpoint

import kui.alerts.contract.AlertsEndpoints
import kui.config.ClusterConfig
import kui.http.principal.RbacGuard
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, RoleName, UserName}
import kui.security.rbac.*
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The permission check `AlertsWiring` builds for this service, asked the questions `SecuredRoutes` asks.
  *
  * ==Why these cases exist==
  *
  * The wiring used to build its guard as an anonymous decorator that forwarded `authorize` and nothing else.
  * Every other method of `RbacGuard` has a lossy default, and `SecuredRoutes` only ever calls the
  * segment-aware ones, so on every request the decorator was consulted through a default that re-split the
  * decoded, joined path. The acknowledgement route is where that shows: its event id is a free-form path
  * parameter, and an id carrying `%2F` added a segment, so the cluster was read off the `alerts` literal
  * beside it. `authorizeResources` fell through to the trait's allow-everything default.
  *
  * Each case below would pass against that decorator in the wrong direction — the control in the first case
  * builds it, to show the inputs are ones it gets wrong.
  */
final class AlertsPermissionsSuite extends KuiIOSuite {

  private val prod: ClusterId = ClusterId.unsafe("prod")

  /** A cluster whose id is the literal segment a re-split path reads in place of `prod`. */
  private val alertsNamed: ClusterId = ClusterId.unsafe("alerts")

  private val acknowledger: RoleName = RoleName.unsafe("acknowledger")

  private val alice: Principal = Principal(UserName.unsafe("alice"), Set(acknowledger), PrincipalKind.Session)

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

  /** `ALERTS:ACKNOWLEDGE` for [[acknowledger]], on one cluster only. */
  private def acknowledgeOn(on: ClusterId): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = acknowledger,
          clusters = Set(on),
          subjects = Nil,
          permissions = List(RbacPolicy.permission(Resource.Alerts, None, Set(Action.AlertsAcknowledge)))
        )
      ),
      defaultRole = None
    )

  /** `POST /internal/v1/clusters/prod/alerts/events/team%2Fevent-1/acknowledgement`, as the server hands it
    * to the guard: Tapir's decoded segments, and the joined path with the `%2F` decoded to a seventh `/`.
    */
  private val segments: List[String] =
    List("internal", "v1", "clusters", "prod", "alerts", "events", "team/event-1", "acknowledgement")

  private val joined: String = "/internal/v1/clusters/prod/alerts/events/team/event-1/acknowledgement"

  private def acknowledge(guard: RbacGuard[IO], as: Principal = alice): IO[Either[KuiError, Unit]] =
    guard.authorizeSegments(as, AlertsEndpoints.acknowledge, joined, segments)

  private def forbidden(decision: Either[KuiError, Unit]): Either[String, Unit] =
    decision.left.map(_.code.wire)

  /** The guard this suite's subject replaced, rebuilt here as the control: `authorize` forwarded, nothing
    * else, so every other method is the trait's default.
    */
  private def authorizeOnly(
      rbac: RbacPolicy,
      clusters: List[ClusterConfig],
      logger: FakeStructuredLogger[IO]
  ): RbacGuard[IO] =
    new RbacGuard[IO] {
      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): IO[Either[KuiError, Unit]] =
        RbacGuard
          .fromPolicy[IO](
            rbac,
            id => ClusterFlags(clusters.find(_.id == id).forall(_.readOnly)),
            logger
          )
          .authorize(principal, endpoint, requestPath)
    }

  test("an event id carrying %2F is decided for the cluster in the path, not the segment beside it") {
    val profiles = List(cluster(prod), cluster(alertsNamed))

    for {
      logger <- FakeStructuredLogger[IO]
      grantedOnProd <- acknowledge(
        AlertsWiring.permissionsOver[IO](acknowledgeOn(prod), IO.pure(profiles), logger)
      )
      grantedOnAlerts <- acknowledge(
        AlertsWiring.permissionsOver[IO](acknowledgeOn(alertsNamed), IO.pure(profiles), logger)
      )
      controlOnProd <- acknowledge(authorizeOnly(acknowledgeOn(prod), profiles, logger))
      controlOnAlerts <- acknowledge(authorizeOnly(acknowledgeOn(alertsNamed), profiles, logger))
    } yield {
      // A grant on `prod` covers an acknowledgement on `prod`, whatever the event id spells.
      assertEquals(grantedOnProd, Right(()))
      // A grant on the cluster named `alerts` does not — it is not the cluster in the path.
      assertEquals(forbidden(grantedOnAlerts), Left("KUI-FORBIDDEN"))

      // The control: the decorator falls back to re-splitting the joined path, whose extra segment fails
      // fixed-segment alignment in `EndpointAuthorization.pathValue` and fails closed — proving the lossy
      // default still breaks legitimate `%2F` requests on `prod` that `AlertsWiring.permissionsOver`
      // authorizes cleanly (and no longer mis-authorizes `alerts` either).
      assertEquals(forbidden(controlOnProd), Left("KUI-FORBIDDEN"))
      assertEquals(forbidden(controlOnAlerts), Left("KUI-FORBIDDEN"))
    }
  }

  test("authorizeResources refuses an access the principal holds no permission for") {
    // The trait's default answers `Right(())` without looking. A route that names its resources from a
    // decoded body would have been open to anyone the gateway let through.
    val access = List(ResourceAccess.unnamed(Resource.Alerts, Action.AlertsAcknowledge))

    for {
      logger <- FakeStructuredLogger[IO]
      guard = AlertsWiring.permissionsOver[IO](acknowledgeOn(prod), IO.pure(List(cluster(prod))), logger)
      refused <- guard.authorizeResources(nobody, prod, AlertsEndpoints.AcknowledgeOperation, access)
      allowed <- guard.authorizeResources(alice, prod, AlertsEndpoints.AcknowledgeOperation, access)
      control <- authorizeOnly(acknowledgeOn(prod), List(cluster(prod)), logger)
        .authorizeResources(nobody, prod, AlertsEndpoints.AcknowledgeOperation, access)
    } yield {
      assertEquals(forbidden(refused), Left("KUI-FORBIDDEN"))
      assertEquals(allowed, Right(()))
      // Security (SEC-15): trait default now fails closed instead of failing open.
      assertEquals(forbidden(control), Left("KUI-FORBIDDEN"))
    }
  }

  test("an acknowledgement on a read-only cluster, or on one no profile names, is refused") {
    for {
      logger <- FakeStructuredLogger[IO]
      readOnly <- acknowledge(
        AlertsWiring
          .permissionsOver[IO](acknowledgeOn(prod), IO.pure(List(cluster(prod, readOnly = true))), logger)
      )
      unknown <- acknowledge(AlertsWiring.permissionsOver[IO](acknowledgeOn(prod), IO.pure(Nil), logger))
    } yield {
      assertEquals(forbidden(readOnly), Left("KUI-FORBIDDEN"))
      // Fail closed: a cluster this process cannot name is treated as read-only, never as writable.
      assertEquals(forbidden(unknown), Left("KUI-FORBIDDEN"))
    }
  }

  test("the profiles are read for every decision, so a cluster made read-only is refused at once") {
    for {
      logger <- FakeStructuredLogger[IO]
      current <- Ref.of[IO, List[ClusterConfig]](List(cluster(prod)))
      guard = AlertsWiring.permissionsOver[IO](acknowledgeOn(prod), current.get, logger)
      whileWritable <- acknowledge(guard)
      _ <- current.set(List(cluster(prod, readOnly = true)))
      onceReadOnly <- acknowledge(guard)
    } yield {
      assertEquals(whileWritable, Right(()))
      assertEquals(forbidden(onceReadOnly), Left("KUI-FORBIDDEN"))
    }
  }

  test("permissionsOverIndexed reads the live ClusterId map directly and fails closed for unknown clusters") {
    for {
      logger <- FakeStructuredLogger[IO]
      current <- Ref.of[IO, Map[ClusterId, (ClusterConfig, Unit)]](Map(prod -> (cluster(prod), ())))
      guard = AlertsWiring.permissionsOverIndexed[IO, Unit](acknowledgeOn(prod), current.get, logger)
      whileWritable <- acknowledge(guard)
      _ <- current.set(Map(prod -> (cluster(prod, readOnly = true), ())))
      onceReadOnly <- acknowledge(guard)
      _ <- current.set(Map.empty)
      onceRemoved <- acknowledge(guard)
    } yield {
      assertEquals(whileWritable, Right(()))
      assertEquals(forbidden(onceReadOnly), Left("KUI-FORBIDDEN"))
      assertEquals(forbidden(onceRemoved), Left("KUI-FORBIDDEN"))
    }
  }
}
