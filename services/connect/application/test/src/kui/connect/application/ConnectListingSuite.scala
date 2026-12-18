package kui.connect.application

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.connect.domain.ConnectorFacts
import kui.kernel.ConnectName
import kui.testkit.KuiSuite

/** `ConnectListing.restrictedTo`: what a caller who may see only some Connect clusters is shown. */
final class ConnectListingSuite extends KuiSuite {

  private def report(name: String): WorkerReport =
    WorkerReport(ConnectName.unsafe(name), Right(ConnectorFacts.complete(Nil)))

  private val names: Gen[List[String]] =
    Gen.choose(1, 6).flatMap(Gen.listOfN(_, Gen.identifier.map(_.take(20)))).map(_.distinct)

  test("a cluster with no Kafka Connect stays NotConfigured, whatever the caller may see") {
    assertEquals(ConnectListing.NotConfigured.restrictedTo(_ => true), ConnectListing.NotConfigured)
    assertEquals(ConnectListing.NotConfigured.restrictedTo(_ => false), ConnectListing.NotConfigured)
  }

  test("hiding every worker is NotConfigured, never Workers(Nil)") {
    val listing = ConnectListing.Workers(List(report("payments"), report("analytics")))

    assertEquals(listing.restrictedTo(_ => false), ConnectListing.NotConfigured)
  }

  test("hiding some workers keeps the rest in configuration order") {
    val listing = ConnectListing.Workers(List(report("payments"), report("analytics"), report("audit")))

    assertEquals(
      listing.restrictedTo(name => name.value != "analytics"),
      ConnectListing.Workers(List(report("payments"), report("audit")))
    )
  }

  property("the visible rows are exactly the admitted ones, in order, and the result is idempotent") {
    forAll(names, Gen.listOf(Gen.oneOf(true, false))) { (all, flags) =>
      val admitted = all.zip(flags ++ List.fill(all.size)(false)).collect { case (name, true) => name }.toSet
      val visible: ConnectName => Boolean = name => admitted.contains(name.value)
      val listing = ConnectListing.Workers(all.map(report))
      val restricted = listing.restrictedTo(visible)
      val expected = all.filter(admitted.contains)

      restricted match {
        case ConnectListing.NotConfigured => assertEquals(expected, Nil)
        case ConnectListing.Workers(reports) => assertEquals(reports.map(_.connect.value), expected)
      }
      assertEquals(restricted.restrictedTo(visible), restricted)
    }
  }
}
