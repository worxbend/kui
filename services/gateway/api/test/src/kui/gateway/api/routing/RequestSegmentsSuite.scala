package kui.gateway.api.routing

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** That the segments a security decision reads are the segments the router matched on. */
final class RequestSegmentsSuite extends ScalaCheckSuite {

  private val segment: Gen[String] = Gen.frequency(
    3 -> Gen.const(""),
    7 -> Gen.nonEmptyListOf(Gen.alphaNumChar).map(_.mkString)
  )

  property("normalize drops every empty segment and keeps every other one, in order") {
    forAll(Gen.listOf(segment)) { segments =>
      assertEquals(RequestSegments.normalize(segments), segments.filter(_.nonEmpty))
    }
  }

  property("normalize is idempotent") {
    forAll(Gen.listOf(segment)) { segments =>
      val once = RequestSegments.normalize(segments)
      assertEquals(RequestSegments.normalize(once), once)
    }
  }

  test("a path with no empty segment is returned as it is, without copying") {
    val routed = List("api", "v1", "clusters", "prod-eu")
    assert(RequestSegments.normalize(routed) eq routed)
  }

  test("the doubled and trailing slashes the router ignores are ignored here too") {
    assertEquals(
      RequestSegments.normalize(List("api", "v1", "", "clusters", "prod", "topics", "secret", "configs", "")),
      List("api", "v1", "clusters", "prod", "topics", "secret", "configs")
    )
  }
}
