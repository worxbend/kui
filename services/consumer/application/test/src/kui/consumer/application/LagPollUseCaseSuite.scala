package kui.consumer.application

import munit.FunSuite

import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId}

/** The delta, and the token that makes it safe.
  *
  * The reference product sends the browser's own `lastUpdate` timestamp back to the server. A client's clock
  * is not a version: skew in one direction drops updates and in the other replays them, and neither failure
  * is visible to anyone. Here the token is server-issued and carries the snapshot version it was cut from.
  */
final class LagPollUseCaseSuite extends FunSuite {

  private def snapshot(version: Long, groups: List[(String, Long)]): GroupSnapshot =
    GroupSnapshot(
      version = version,
      summaries =
        groups.map((id, committed) => ConsumerRig.group(id, committed = committed).summary).toVector,
      groups = Map.empty,
      paceSamples = Map.empty,
      incompleteCoordinators = 0,
      takenAt = ConsumerRig.At
    )

  test("with no previous snapshot, everything is sent") {
    val (changed, gone) = LagPollUseCase.diff(None, snapshot(1L, List("a" -> 90L, "b" -> 80L)), Set.empty)

    assertEquals(changed.map(_.groupId.value), List("a", "b"))
    assertEquals(gone, Nil)
  }

  test("two identical passes produce no updates at all") {
    val before = snapshot(1L, List("a" -> 90L))
    val after = snapshot(2L, List("a" -> 90L))

    assertEquals(LagPollUseCase.diff(Some(before), after, Set.empty), (Nil, Nil))
  }

  test("only the group that moved is sent") {
    val before = snapshot(1L, List("a" -> 90L, "b" -> 80L))
    val after = snapshot(2L, List("a" -> 95L, "b" -> 80L))

    val (changed, _) = LagPollUseCase.diff(Some(before), after, Set.empty)
    assertEquals(changed.map(_.groupId.value), List("a"))
  }

  test("a group that is gone is named, so the row is removed rather than frozen") {
    val before = snapshot(1L, List("a" -> 90L, "b" -> 80L))
    val after = snapshot(2L, List("a" -> 90L))

    val (_, gone) = LagPollUseCase.diff(Some(before), after, Set.empty)
    assertEquals(gone.map(_.value), List("b"))
  }

  test("the caller's group filter restricts both halves") {
    val before = snapshot(1L, List("a" -> 90L, "b" -> 80L))
    val after = snapshot(2L, List("a" -> 95L))

    val (changed, gone) = LagPollUseCase.diff(Some(before), after, Set(GroupId.unsafe("a")))
    assertEquals(changed.map(_.groupId.value), List("a"))
    assertEquals(gone, Nil)
  }

  test("a state change is a change even when the lag did not move") {
    val before = snapshot(1L, List("a" -> 90L))
    val stopped = before.copy(
      version = 2L,
      summaries = before.summaries.map(_.copy(state = GroupState.Empty, memberCount = 0))
    )

    val (changed, _) = LagPollUseCase.diff(Some(before), stopped, Set.empty)
    assertEquals(changed.map(_.state), List(GroupState.Empty))
  }

  test("a token round-trips its cluster and version, and a foreign one does not parse into ours") {
    val token = LagToken.of(ConsumerRig.Cluster, 7L)

    assertEquals(LagToken.parse(token.value), Some((ConsumerRig.Cluster, 7L)))
    assertEquals(LagToken.parse("not-a-token"), None)
    assertNotEquals(
      LagToken.parse(LagToken.of(ClusterId.unsafe("staging"), 7L).value),
      Some((ConsumerRig.Cluster, 7L))
    )
  }

  test("a filtered full poll returns only requested existing groups in id order") {
    val current = snapshot(1L, List("c" -> 10L, "a" -> 20L, "b" -> 30L))
    val (changed, gone) = LagPollUseCase.diff(
      None,
      current,
      Set(GroupId.unsafe("c"), GroupId.unsafe("a"), GroupId.unsafe("missing"))
    )

    assertEquals(changed.map(_.groupId.value), List("a", "c"))
    assertEquals(gone, Nil)
  }

  test("a filtered delta reports changed, newly appeared, and gone groups while ignoring unrelated ones") {
    val before = snapshot(1L, List("a" -> 90L, "b" -> 80L, "c" -> 70L, "d" -> 60L))
    val after = GroupSnapshot(
      version = 2L,
      summaries = Vector(
        ConsumerRig.group("a", committed = 90L).summary.copy(pace = Some(1.5)),
        ConsumerRig.group("b", committed = 80L).summary,
        ConsumerRig.group("d", committed = 65L).summary,
        ConsumerRig.group("e", committed = 50L).summary
      ),
      groups = Map.empty,
      paceSamples = Map.empty,
      incompleteCoordinators = 0,
      takenAt = ConsumerRig.At
    )

    val requested = Set(
      GroupId.unsafe("a"),
      GroupId.unsafe("b"),
      GroupId.unsafe("c"),
      GroupId.unsafe("e"),
      GroupId.unsafe("unknown")
    )
    val (changed, gone) = LagPollUseCase.diff(Some(before), after, requested)

    assertEquals(changed.map(_.groupId.value), List("a", "e"))
    assertEquals(gone.map(_.value), List("c"))
  }

  test("an unfiltered delta detects member-count and pace changes and sorts multiple gone groups") {
    val before = snapshot(1L, List("z" -> 90L, "m" -> 80L, "a" -> 70L, "b" -> 60L))
    val after = GroupSnapshot(
      version = 2L,
      summaries = Vector(
        ConsumerRig.group("a", committed = 70L).summary.copy(memberCount = 4),
        ConsumerRig.group("b", committed = 60L).summary
      ),
      groups = Map.empty,
      paceSamples = Map.empty,
      incompleteCoordinators = 0,
      takenAt = ConsumerRig.At
    )

    val (changed, gone) = LagPollUseCase.diff(Some(before), after, Set.empty)

    assertEquals(changed.map(_.groupId.value), List("a"))
    assertEquals(changed.map(_.memberCount), List(4))
    assertEquals(gone.map(_.value), List("m", "z"))
  }
}
