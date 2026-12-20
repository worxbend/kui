package kui.gateway.api.search

import java.time.Instant

import munit.FunSuite

import kui.contracts.Section
import kui.contracts.capability.ReasonCode
import kui.kernel.ServiceId
import kui.kernel.error.{ErrorCode, InfrastructureError}

/** Unit tests for [[SearchSections.data]] across every [[Section]] state. */
final class SearchSectionsSuite extends FunSuite {

  private val service = ServiceId.unsafe("topic")
  private val at = Instant.parse("2026-09-03T10:11:12Z")

  test("Ok and Stale sections yield their payload as Right") {
    val rows = List("orders.v1", "payments")

    assertEquals(SearchSections.data(service, "topic names", Section.Ok(rows, at)), Right(rows))
    assertEquals(
      SearchSections.data(service, "topic names", Section.Stale(rows, at, ReasonCode.UpstreamTimeout)),
      Right(rows)
    )
  }

  test("Unavailable section becomes Left(InfrastructureError.Remote) preserving the upstream message") {
    val section: Section[List[String]] =
      Section.Unavailable(ReasonCode.UpstreamUnavailable, "broker scrape failed", Some(at))

    assertEquals(
      SearchSections.data(service, "topic names", section),
      Left(InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "broker scrape failed", Nil))
    )
  }

  test("Forbidden section becomes Left(InfrastructureError.Remote) naming the service and resource") {
    val section: Section[List[String]] = Section.Forbidden

    assertEquals(
      SearchSections.data(service, "topic names", section),
      Left(
        InfrastructureError.Remote(
          ErrorCode.UpstreamUnavailable,
          "topic did not permit reading topic names",
          Nil
        )
      )
    )
  }

  test("NotConfigured section becomes Left(InfrastructureError.Remote) naming the service and resource") {
    val section: Section[List[String]] = Section.NotConfigured

    assertEquals(
      SearchSections.data(service, "consumer groups", section),
      Left(
        InfrastructureError.Remote(
          ErrorCode.UpstreamUnavailable,
          "topic does not provide consumer groups here",
          Nil
        )
      )
    )
  }
}
