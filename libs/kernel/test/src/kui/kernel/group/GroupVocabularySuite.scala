package kui.kernel.group

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.ValidationError
import kui.kernel.error.ErrorCode

/** The properties that make the consumer-group vocabulary usable as a contract.
  *
  * Each closed set is asserted against a literal list of wire strings. That looks like restating the enum,
  * and it is exactly the point: the wire strings are a published contract, so renaming a case has to fail a
  * test and be re-approved rather than quietly changing what a browser and a broker mapping agree on.
  */
final class GroupVocabularySuite extends ScalaCheckSuite {

  property("every group state round-trips through its wire string") {
    forAll(Gen.oneOf(GroupState.All)) { state =>
      assertEquals(GroupState.from(state.wire), Right(state))
    }
  }

  test("the group-state wire set is exactly the documented set") {
    assertEquals(
      GroupState.All.map(_.wire).sorted,
      List(
        "COMPLETING_REBALANCE",
        "DEAD",
        "EMPTY",
        "PREPARING_REBALANCE",
        "STABLE",
        "UNKNOWN"
      )
    )
  }

  test("an unknown group-state wire is a validation error naming the field") {
    GroupState.from("REBALANCING") match {
      case Left(ValidationError.Format(field, _, got)) =>
        assertEquals(field, "state")
        assertEquals(got, "REBALANCING")
      case other => fail(s"expected a Format error naming the field, got $other")
    }
  }

  test("every group state carries a non-empty operator-facing description") {
    GroupState.All.foreach { state =>
      assert(state.description.nonEmpty, s"${state.wire} has no tooltip")
      assert(state.description.endsWith("."), s"${state.wire}'s tooltip is not a sentence")
    }
  }

  test("Ordering[GroupState] preserves declaration order from Stable to Unknown") {
    val reversed = GroupState.All.reverse
    assertEquals(reversed.sorted, GroupState.All)
    assertEquals(
      List(GroupState.Unknown, GroupState.Dead, GroupState.Stable, GroupState.Empty).sorted,
      List(GroupState.Stable, GroupState.Empty, GroupState.Dead, GroupState.Unknown)
    )
  }

  test("permitsOffsetChange is exactly Empty and Dead") {
    assertEquals(
      GroupState.All.filter(GroupState.permitsOffsetChange).toSet,
      Set(GroupState.Empty, GroupState.Dead)
    )
  }

  property("every reset target round-trips through its wire string") {
    forAll(Gen.oneOf(ResetTarget.All)) { target =>
      assertEquals(ResetTarget.from(target.wire), Right(target))
    }
  }

  test("the reset-target wire set is exactly the documented set") {
    assertEquals(
      ResetTarget.All.map(_.wire).sorted,
      List("DURATION", "EARLIEST", "LATEST", "OFFSET", "SHIFT_BY", "TIMESTAMP")
    )
  }

  test("an unknown reset-target wire is a validation error") {
    val expected = s"one of ${ResetTarget.All.map(_.wire).mkString(", ")}"
    assertEquals(
      ResetTarget.from("TO_EARLIEST"),
      Left(ValidationError.Format("target", expected, "TO_EARLIEST"))
    )
    assertEquals(
      ResetTarget.from("earliest"),
      Left(ValidationError.Format("target", expected, "earliest"))
    )
  }

  property("every lag anomaly round-trips through its wire string") {
    forAll(Gen.oneOf(LagAnomaly.All)) { anomaly =>
      assertEquals(LagAnomaly.from(anomaly.wire), Right(anomaly))
    }
  }

  test("the lag-anomaly wire set is exactly the documented set") {
    assertEquals(
      LagAnomaly.All.map(_.wire).sorted,
      List("COMMITTED_BEFORE_START", "COMMITTED_BEYOND_END", "NO_COMMIT", "NO_LEADER")
    )
  }

  test("an unknown lag-anomaly wire is a validation error") {
    val expected = s"one of ${LagAnomaly.All.map(_.wire).mkString(", ")}"
    assertEquals(
      LagAnomaly.from("NEGATIVE_LAG"),
      Left(ValidationError.Format("anomaly", expected, "NEGATIVE_LAG"))
    )
  }

  test("a lag-anomaly wire string is matched exactly, and not by a spelling that is merely close") {
    // The round-trip above passes for any decoder that is *more* permissive than the contract:
    // `All.find(_.wire == wire)` made `equalsIgnoreCase` left 825 cases over eight `libs` modules
    // green. A lenient decoder is how two producers of this wire end up disagreeing about what the
    // published set is, which the file header calls out as the reason each set is restated here as a
    // literal list rather than derived from the enum.
    val expected = s"one of ${LagAnomaly.All.map(_.wire).mkString(", ")}"
    List("no_commit", "No_Commit", " NO_COMMIT").foreach { bad =>
      assertEquals(
        LagAnomaly.from(bad),
        Left(ValidationError.Format("anomaly", expected, bad)),
        clue = bad
      )
    }
  }

  property("every group protocol round-trips through its wire string") {
    forAll(Gen.oneOf(GroupProtocol.All)) { protocol =>
      assertEquals(GroupProtocol.from(protocol.wire), Right(protocol))
    }
  }

  test("an unknown group-protocol wire is a validation error naming the field") {
    val expected = s"one of ${GroupProtocol.All.map(_.wire).mkString(", ")}"
    List("LEGACY", "classic", " CONSUMER").foreach { bad =>
      assertEquals(
        GroupProtocol.from(bad),
        Left(ValidationError.Format("protocol", expected, bad)),
        clue = bad
      )
    }
  }

  test("the two new error codes carry the documented statuses") {
    assertEquals(ErrorCode.GroupNotFound.httpStatus, 404)
    assertEquals(ErrorCode.GroupNotEmpty.httpStatus, 409)
    assert(!ErrorCode.GroupNotFound.retryable)
    assert(!ErrorCode.GroupNotEmpty.retryable)
    assertEquals(ErrorCode.fromWire("KUI-GROUP-NOT-FOUND"), Some(ErrorCode.GroupNotFound))
    assertEquals(ErrorCode.fromWire("KUI-GROUP-NOT-EMPTY"), Some(ErrorCode.GroupNotEmpty))
  }

  test("no two error codes share a wire string") {
    val wires = ErrorCode.values.toList.map(_.wire)
    assertEquals(wires.distinct.length, wires.length)
  }
}
