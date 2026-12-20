package kui.cluster.api

import cats.effect.IO
import sttp.tapir.*

import kui.cluster.contract.{ClusterEndpoints, ClusterWriteEndpoints, ProfileEndpoints}
import kui.contracts.rbac.{EndpointAuthorization, ResourceRequirement}
import kui.http.principal.RbacGuard
import kui.kernel.{ClusterId, RoleName, UserName}
import kui.security.rbac.*
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Verifies [[SystemProfileAccess.admitting]] built over [[RbacGuard.allowWhen]]: admits `System` principals
  * on `cluster.profile` and `cluster.stream`, rejects non-`System` or non-profile routes, and forwards
  * segment-aware, body-named, resource-list, and visibility checks without falling back to lossy/fail-open
  * trait defaults.
  */
final class SystemProfileAccessSuite extends KuiIOSuite {

  private val Prod: ClusterId = ClusterId.unsafe("prod")
  private val Reader: RoleName = RoleName.unsafe("reader")
  private val SystemPrincipal: Principal =
    Principal(UserName.unsafe("kui-consumer"), Set.empty, PrincipalKind.System)
  private val UnprivilegedHuman: Principal =
    Principal(UserName.unsafe("alice"), Set.empty, PrincipalKind.Session)
  private val ReaderHuman: Principal =
    Principal(UserName.unsafe("bob"), Set(Reader), PrincipalKind.Session)

  private val strictPolicy: RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = Reader,
          clusters = Set(Prod),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Topic,
              Some(ResourcePattern.compile("sandbox\\..*").getOrElse(fail("invalid regex"))),
              Set(Action.TopicCreate, Action.TopicView, Action.TopicMessagesRead)
            )
          )
        )
      ),
      defaultRole = None
    )

  private val bodyEndpoint: AnyEndpoint =
    endpoint.post
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "createTopic",
          ResourceRequirement.inBody(Resource.Topic, "name", Action.TopicCreate)
        )
      )

  test(
    "admits System principals on cluster.list, cluster.profile, and cluster.stream via authorize, authorizeSegments, and isClusterVisible"
  ) {
    val listPath = "/internal/v1/clusters"
    val listSegments = List("internal", "v1", "clusters")
    val profilePath = "/internal/v1/clusters/prod/profile"
    val profileSegments = List("internal", "v1", "clusters", "prod", "profile")
    val streamPath = "/internal/v1/clusters/stream"
    val streamSegments = List("internal", "v1", "clusters", "stream")
    val streamEndpoint = ClusterStreamEndpoint.endpoint[IO]

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = SystemProfileAccess.admitting[IO](
        RbacGuard.fromPolicy[IO](strictPolicy, _ => ClusterFlags.Writable, logger)
      )

      for {
        listAuth <- guard.authorize(SystemPrincipal, ClusterEndpoints.listClusters, listPath)
        listSeg <- guard.authorizeSegments(
          SystemPrincipal,
          ClusterEndpoints.listClusters,
          listPath,
          listSegments
        )
        listVisibleSystem <- guard.isClusterVisible(SystemPrincipal, ClusterEndpoints.listClusters, Prod)
        listVisibleHuman <- guard.isClusterVisible(UnprivilegedHuman, ClusterEndpoints.listClusters, Prod)
        profileVisibleSystem <- guard.isClusterVisible(SystemPrincipal, ProfileEndpoints.profile, Prod)
        profileVisibleHuman <- guard.isClusterVisible(UnprivilegedHuman, ProfileEndpoints.profile, Prod)
        profileAuth <- guard.authorize(SystemPrincipal, ProfileEndpoints.profile, profilePath)
        profileSeg <- guard.authorizeSegments(
          SystemPrincipal,
          ProfileEndpoints.profile,
          profilePath,
          profileSegments
        )
        streamAuth <- guard.authorize(SystemPrincipal, streamEndpoint, streamPath)
        streamSeg <- guard.authorizeSegments(SystemPrincipal, streamEndpoint, streamPath, streamSegments)
        warns <- logger.entries.map(_.filter(_.level == "warn"))
      } yield {
        assertEquals(listAuth, Right(()))
        assertEquals(listSeg, Right(()))
        assertEquals(listVisibleSystem, true)
        assertEquals(listVisibleHuman, false)
        assertEquals(profileVisibleSystem, true)
        assertEquals(profileVisibleHuman, false)
        assertEquals(profileAuth, Right(()))
        assertEquals(profileSeg, Right(()))
        assertEquals(streamAuth, Right(()))
        assertEquals(streamSeg, Right(()))
        assertEquals(warns, Nil, s"expected zero WARN logs from isClusterVisible filtering: $warns")
      }
    }
  }

  test("refuses non-System principals on profile endpoints and System principals on non-profile endpoints") {
    val profilePath = "/internal/v1/clusters/prod/profile"
    val profileSegments = List("internal", "v1", "clusters", "prod", "profile")
    val clusterPath = "/internal/v1/clusters/prod"
    val clusterSegments = List("internal", "v1", "clusters", "prod")

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = SystemProfileAccess.admitting[IO](
        RbacGuard.fromPolicy[IO](strictPolicy, _ => ClusterFlags.Writable, logger)
      )

      for {
        humanProfile <- guard.authorizeSegments(
          UnprivilegedHuman,
          ProfileEndpoints.profile,
          profilePath,
          profileSegments
        )
        systemGetCluster <- guard.authorizeSegments(
          SystemPrincipal,
          ClusterEndpoints.getCluster,
          clusterPath,
          clusterSegments
        )
        systemPutCluster <- guard.authorizeSegments(
          SystemPrincipal,
          ClusterWriteEndpoints.put,
          clusterPath,
          clusterSegments
        )
      } yield {
        assertEquals(humanProfile.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(systemGetCluster.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(systemPutCluster.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      }
    }
  }

  test("forwards body-named checks, authorizeResources, and visibilityFilter without weakening them") {
    val topicPath = "/internal/v1/clusters/prod/topics"
    val topicSegments = List("internal", "v1", "clusters", "prod", "topics")

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = SystemProfileAccess.admitting[IO](
        RbacGuard.fromPolicy[IO](strictPolicy, _ => ClusterFlags.Writable, logger)
      )

      for {
        bodyAllowed <- guard.authorizeWithBodySegments(
          ReaderHuman,
          bodyEndpoint,
          topicPath,
          topicSegments,
          Map("name" -> List("sandbox.orders"))
        )
        bodyDenied <- guard.authorizeWithBodySegments(
          ReaderHuman,
          bodyEndpoint,
          topicPath,
          topicSegments,
          Map("name" -> List("production.orders"))
        )
        bodyJoinedDenied <- guard.authorizeWithBody(
          ReaderHuman,
          bodyEndpoint,
          topicPath,
          Map("name" -> List("production.orders"))
        )
        resourcesDenied <- guard.authorizeResources(
          SystemPrincipal,
          Prod,
          "track",
          List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
        )
      } yield {
        assertEquals(bodyAllowed, Right(()))
        assertEquals(bodyDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(bodyJoinedDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(resourcesDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))

        val readerFilter = guard.visibilityFilter(ReaderHuman, Prod, Resource.Topic, Action.TopicView)
        assert(readerFilter("sandbox.orders"))
        assert(!readerFilter("secrets"))

        val systemFilter = guard.visibilityFilter(SystemPrincipal, Prod, Resource.Topic, Action.TopicView)
        assert(!systemFilter("sandbox.orders"))
      }
    }
  }
}
