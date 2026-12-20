package kui.contracts

import munit.FunSuite
import sttp.tapir.*

import kui.contracts.rbac.EndpointAuthorization

/** Pins the public gateway API prefix constants and Tapir path input. */
final class PublicApiSuite extends FunSuite {

  test("PublicApi pins v1 version, /api/v1 prefix string, and Tapir path segments") {
    assertEquals(PublicApi.Version, "v1")
    assertEquals(PublicApi.Prefix, "/api/v1")

    val probe = endpoint.get.in(PublicApi.prefix / "clusters")
    val compiled = EndpointAuthorization.compile(probe)

    assert(compiled.hasFixedPrefix(List("api", "v1", "clusters")))
    assertEquals(compiled.pathLength, 3)
    assertEquals(compiled.renderPath(_ => "_"), Some("/api/v1/clusters"))

    val prefixOnly = EndpointAuthorization.compile(endpoint.get.in(PublicApi.prefix))
    assertEquals(prefixOnly.pathLength, 2)
    assertEquals(prefixOnly.renderPath(_ => "_"), Some(PublicApi.Prefix))
  }
}
