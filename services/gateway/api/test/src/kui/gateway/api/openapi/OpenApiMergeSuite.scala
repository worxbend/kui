package kui.gateway.api.openapi

import cats.effect.IO
import io.circe.syntax.*
import munit.FunSuite
import sttp.apispec.openapi.circe.*
import sttp.tapir.*

import kui.contracts.KuiEndpoint
import kui.gateway.api.routing.ServiceContracts
import kui.kernel.ServiceId

/** That one URL documents the whole product, and that the document says the same thing twice running.
  *
  * The determinism assertion is not pedantry. The document is committed, and a build that reorders a map
  * makes it churn on every commit; once a generated file churns, nobody reads its diff, and the staleness
  * check that is supposed to protect integrators becomes noise everyone skips.
  */
final class OpenApiMergeSuite extends FunSuite {

  private val gateway = ServiceId.unsafe("gateway")
  private val cluster = ServiceId.unsafe("cluster")
  private val topic = ServiceId.unsafe("topic")

  private def merged(docs: List[ServiceDoc], servers: List[String] = List("/")) =
    OpenApiMerge
      .merge("KUI", "1.0", servers, docs)
      .fold(problems => fail(problems.toList.mkString("; ")), identity)

  private val gatewayDoc = ServiceDoc(gateway, DocsRoutes.gatewayEndpoints[IO])
  private val clusterDoc = ServiceDoc(cluster, ServiceContracts.proxied(cluster))
  private val topicDoc = ServiceDoc(ServiceId.unsafe("topic"), kui.topic.contract.TopicEndpoints.all)

  test("mergesGatewayAndServiceEndpoints") {
    assertEquals(
      OpenApiMerge.paths(merged(List(gatewayDoc, clusterDoc))),
      List(
        "/api/v1/auth/login",
        "/api/v1/auth/logout",
        "/api/v1/auth/me",
        "/api/v1/auth/oidc/callback",
        "/api/v1/auth/oidc/start",
        "/api/v1/auth/password",
        "/api/v1/auth/settings",
        "/api/v1/capabilities",
        "/api/v1/capabilities/stream",
        "/api/v1/capabilities/{service}/probe",
        "/api/v1/clusters",
        "/api/v1/clusters/connection-test",
        "/api/v1/clusters/{clusterId}",
        "/api/v1/clusters/{clusterId}/alerts/stream",
        "/api/v1/clusters/{clusterId}/brokers",
        "/api/v1/clusters/{clusterId}/brokers/{brokerId}/configs",
        "/api/v1/clusters/{clusterId}/ksql/stream",
        "/api/v1/clusters/{clusterId}/log-dirs",
        "/api/v1/clusters/{clusterId}/refresh",
        "/api/v1/clusters/{clusterId}/settings/messages",
        "/api/v1/clusters/{clusterId}/settings/ui",
        "/api/v1/clusters/{clusterId}/topics/{topicName}/messages/stream",
        "/api/v1/clusters/{clusterId}/topics/{topicName}/overview",
        "/api/v1/info",
        // Cross-entity search: the gateway's own endpoint, with no service behind it at all — it folds
        // over three services' list endpoints rather than proxying any of them (ADR-049).
        "/api/v1/search"
      )
    )
  }

  test("theTopicServicesPathsAreMerged") {
    // Seven proxied paths, at their public prefix, alongside the two the gateway serves itself: the topic
    // overview, which it aggregates, and the message browse stream, which it relays. A service's
    // endpoints reaching the published document is what makes an integrator able to find them.
    assertEquals(
      OpenApiMerge.paths(merged(List(gatewayDoc, clusterDoc, topicDoc))).filter(_.contains("/topics")),
      List(
        "/api/v1/clusters/{clusterId}/topics",
        "/api/v1/clusters/{clusterId}/topics/names",
        "/api/v1/clusters/{clusterId}/topics/refresh",
        "/api/v1/clusters/{clusterId}/topics/statistics",
        "/api/v1/clusters/{clusterId}/topics/{topicName}",
        "/api/v1/clusters/{clusterId}/topics/{topicName}/config",
        "/api/v1/clusters/{clusterId}/topics/{topicName}/messages/stream",
        "/api/v1/clusters/{clusterId}/topics/{topicName}/overview",
        "/api/v1/clusters/{clusterId}/topics/{topicName}/partitions"
      )
    )
  }

  test("duplicateMethodAndPublicPathRoutesFailTheMerge") {
    // Two services claiming the same (HTTP method, public path) would otherwise overwrite each other in
    // Tapir's OpenAPI paths map — for example `gateway.clusters.overview` and the un-excluded `cluster.list`
    // both claiming `GET /api/v1/clusters`.
    val fullClusterDoc = ServiceDoc(cluster, kui.cluster.contract.ClusterEndpoints.all)

    OpenApiMerge.merge("KUI", "1.0", List("/"), List(gatewayDoc, fullClusterDoc)) match {
      case Left(problems) =>
        val joined = problems.toList.mkString("; ")
        assert(joined.contains("GET /api/v1/clusters"), joined)
        assert(joined.contains("cluster.list (cluster)"), joined)
        assert(joined.contains("gateway.clusters.overview (gateway)"), joined)
      case Right(_) =>
        fail("two endpoints claiming the same HTTP method and public path must not merge")
    }
  }

  test("duplicateRoutesWithRenamedPathParametersFailTheMerge") {
    // Normalizing `{paramName}` segments to `{}` ensures that `/api/v1/clusters/{clusterId}` and
    // `/api/v1/clusters/{id}` are caught as colliding routes even though their parameter names differ.
    val colliding: AnyEndpoint =
      KuiEndpoint.internal.get
        .in("internal" / "v1" / "clusters" / path[String]("id"))
        .name("topic.clusterAlias")
        .summary("s")

    OpenApiMerge.merge("KUI", "1.0", List("/"), List(clusterDoc, ServiceDoc(topic, List(colliding)))) match {
      case Left(problems) =>
        val joined = problems.toList.mkString("; ")
        assert(joined.contains("GET /api/v1/clusters/{}"), joined)
        assert(joined.contains("cluster.get (cluster)"), joined)
        assert(joined.contains("topic.clusterAlias (topic)"), joined)
      case Right(_) =>
        fail("two endpoints claiming the same normalized route with renamed path parameters must not merge")
    }
  }

  test("differentHttpMethodsOnTheSamePathAreAllowed") {
    val document = merged(List(gatewayDoc, clusterDoc))
    val clusterItem = document.paths.pathItems("/api/v1/clusters/{clusterId}")

    assert(clusterItem.get.isDefined)
    assert(clusterItem.put.isDefined)
    assert(clusterItem.delete.isDefined)
  }

  test("usesPublicApiV1Paths") {
    // Not just the path list: nowhere in the whole document. An integrator who finds `/internal/v1`
    // anywhere in here will try to call it, and will get nothing, because that path is not exposed.
    val rendered = merged(List(gatewayDoc, clusterDoc)).asJson.noSpaces
    assert(!rendered.contains("internal/v1"), "the internal prefix leaked into the published document")
  }

  test("isDeterministic") {
    val first = DocsRoutes.render(merged(List(clusterDoc, gatewayDoc)))
    val second = DocsRoutes.render(merged(List(gatewayDoc, clusterDoc)))
    // The inputs are given in different orders on purpose: the merge sorts by service id, so the
    // committed file cannot depend on the order the composition root happened to build its list in.
    assertNoDiff(first, second)
  }

  test("duplicateOperationIdsFailTheMerge") {
    // Operation ids become method names in a generated client, so a collision silently loses one of them
    // in whichever language the integrator used. It has to stop the build.
    val clash: AnyEndpoint =
      KuiEndpoint.internal.get.in("internal" / "v1" / "clash").name("cluster.get").summary("s")

    OpenApiMerge.merge("KUI", "1.0", List("/"), List(clusterDoc, ServiceDoc(topic, List(clash)))) match {
      case Left(problems) => assert(problems.toList.exists(_.contains("cluster.get")), problems.toString)
      case Right(_) => fail("two endpoints claiming one operation id must not merge")
    }
  }

  test("everyServicesEndpointsAreTaggedWithThatService") {
    // The tag is what groups the UI by service, which is the grouping an integrator finds useful.
    val document = merged(List(gatewayDoc, clusterDoc))
    val clusterDetail =
      document.paths.pathItems("/api/v1/clusters/{clusterId}").get.getOrElse(fail("no cluster get operation"))
    assertEquals(clusterDetail.tags, List("cluster"))

    val clustersOverview =
      document.paths.pathItems("/api/v1/clusters").get.getOrElse(fail("no cluster overview operation"))
    assert(clustersOverview.tags.contains("gateway"), clustersOverview.tags.toString)
  }

  test("serversEntryIncludesTheBasePath") {
    assertEquals(merged(List(gatewayDoc), List("/kui")).servers.map(_.url), List("/kui"))
  }

  test("aContractNotUnderInternalV1FailsTheMerge") {
    val wrong: AnyEndpoint = KuiEndpoint.internal.get.in("public" / "v1" / "x").name("topic.x").summary("s")

    OpenApiMerge.merge("KUI", "1.0", List("/"), List(ServiceDoc(topic, List(wrong)))) match {
      case Left(problems) => assert(problems.toList.exists(_.contains("topic.x")), problems.toString)
      case Right(_) => fail("an endpoint outside /internal/v1 cannot be given a public path")
    }
  }

  test("contractsWithLeadingOrInterveningPathCapturesBeforeApiOrInternalPrefixFailTheMerge") {
    val malformedEndpoints: List[(String, AnyEndpoint)] = List(
      "gateway.leadingApi" ->
        KuiEndpoint.internal.get
          .in(path[String]("tenant") / "api" / "v1" / "foo")
          .name("gateway.leadingApi")
          .summary("s"),
      "gateway.interveningApi" ->
        KuiEndpoint.internal.get
          .in("api" / path[String]("ver") / "v1" / "foo")
          .name("gateway.interveningApi")
          .summary("s"),
      "topic.leadingInternal" ->
        KuiEndpoint.internal.get
          .in(path[String]("tenant") / "internal" / "v1" / "topics")
          .name("topic.leadingInternal")
          .summary("s"),
      "topic.interveningInternal" ->
        KuiEndpoint.internal.get
          .in("internal" / path[String]("ver") / "v1" / "topics")
          .name("topic.interveningInternal")
          .summary("s")
    )

    malformedEndpoints.foreach { case (opId, ep) =>
      OpenApiMerge.merge("KUI", "1.0", List("/"), List(ServiceDoc(topic, List(ep)))) match {
        case Left(problems) =>
          assert(problems.toList.exists(_.contains(opId)), s"$opId: ${problems.toList}")
        case Right(_) =>
          fail(s"malformed endpoint $opId (${ep.showPathTemplate()}) must fail OpenAPI merge")
      }
    }
  }

  test("theRenderedDocumentIsStableAcrossRuns") {
    // The committed file itself is checked by `./mill services.gateway.api.openApiCheck`, which runs in
    // CI and can see the workspace; a test cannot, because Mill sandboxes each suite's working directory.
    // What is asserted here is the property that check depends on: rendering twice produces one document.
    assertNoDiff(OpenApiDocument.render, OpenApiDocument.render)
  }
}
