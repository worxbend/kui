package kui.consumer.application

import scala.concurrent.duration.*

import cats.effect.IO

import kui.cache.SnapshotCell
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId}
import kui.testkit.KuiIOSuite

/** The delta, and the token that makes it safe.
  *
  * The reference product sends the browser's own `lastUpdate` timestamp back to the server. A client's clock
  * is not a version: skew in one direction drops updates and in the other replays them, and neither failure
  * is visible to anyone. Here the token is server-issued and carries the snapshot version it was cut from.
  */
final class LagPollUseCaseSuite extends KuiIOSuite {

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

  // `LagPollUseCase.make`: the token rules above, driven through the use case rather than through `diff`.

  private val Interval: FiniteDuration = 30.seconds

  private val previousPass: GroupSnapshot = snapshot(1L, List("a" -> 90L, "b" -> 80L))
  private val currentPass: GroupSnapshot = snapshot(2L, List("a" -> 95L))

  /** A snapshots component serving one cluster, whose current pass is `current` and previous is `previous`.
    */
  private def snapshotsOf(current: GroupSnapshot, previous: Option[GroupSnapshot]): GroupSnapshots[IO] =
    new GroupSnapshots[IO] {
      private val cell = SnapshotCell.constant[IO, GroupSnapshot](current, current.takenAt)

      def of(cluster: ClusterId): IO[Option[SnapshotCell[IO, GroupSnapshot]]] =
        IO.pure(Option.when(cluster == ConsumerRig.Cluster)(cell))
      def all: IO[List[(ClusterId, SnapshotCell[IO, GroupSnapshot])]] =
        IO.pure(List(ConsumerRig.Cluster -> cell))
      def previousOf(cluster: ClusterId): IO[Option[GroupSnapshot]] =
        IO.pure(previous.filter(_ => cluster == ConsumerRig.Cluster))
      def requestRefresh(cluster: ClusterId): IO[Boolean] = IO.pure(false)
      def invalidate(cluster: ClusterId, reason: String): IO[Unit] = IO.unit
    }

  private def poll(
      since: Option[String],
      groups: Set[GroupId] = Set.empty,
      cluster: ClusterId = ConsumerRig.Cluster,
      degradedHint: Option[Long] = None
  ): IO[Either[KuiError, LagPollView]] =
    LagPollUseCase
      .make[IO](snapshotsOf(currentPass, Some(previousPass)), Interval, IO.pure(degradedHint))
      .poll(cluster, groups, since)

  private def viewOf(result: Either[KuiError, LagPollView]): LagPollView =
    result.getOrElse(fail(s"the poll failed: $result"))

  private val currentToken: LagToken = LagToken.of(ConsumerRig.Cluster, currentPass.version)

  test("make: a cluster this service is not serving is KUI-CLUSTER-NOT-FOUND") {
    poll(since = None, cluster = ClusterId.unsafe("staging")).map { result =>
      assertEquals(
        result,
        Left(ApplicationError.NotFound("cluster", "staging", ErrorCode.ClusterNotFound)): Either[
          KuiError,
          LagPollView
        ]
      )
      assertEquals(result.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }

  test("make: a token for the current version is caught up and gets nothing, not a full payload") {
    poll(since = Some(currentToken.value)).map { result =>
      val view = viewOf(result)
      assertEquals(view.changed, Nil)
      assertEquals(view.gone, Nil)
      assertEquals(view.full, false)
      assertEquals(view.token, currentToken)
    }
  }

  test("make: a token one version old is answered with the delta against the previous pass") {
    poll(since = Some(LagToken.of(ConsumerRig.Cluster, previousPass.version).value)).map { result =>
      val view = viewOf(result)
      assertEquals(view.changed.map(_.groupId.value), List("a"))
      assertEquals(view.changed.map(_.totalLag), List(Some(5L)))
      assertEquals(view.gone.map(_.value), List("b"))
      assertEquals(view.full, false)
      assertEquals(view.token, currentToken)
    }
  }

  test("make: a one-version-old delta still honours the group filter") {
    poll(
      since = Some(LagToken.of(ConsumerRig.Cluster, previousPass.version).value),
      groups = Set(GroupId.unsafe("b"))
    ).map { result =>
      val view = viewOf(result)
      assertEquals(view.changed, Nil)
      assertEquals(view.gone.map(_.value), List("b"))
      assertEquals(view.full, false)
    }
  }

  List(
    "no token" -> None,
    "a token more than one pass old" -> Some(LagToken.of(ConsumerRig.Cluster, 0L).value),
    "a token from the future" -> Some(LagToken.of(ConsumerRig.Cluster, 9L).value),
    "a token from another cluster" -> Some(LagToken.of(ClusterId.unsafe("staging"), 1L).value),
    "a malformed token" -> Some("not-a-token"),
    "a token that is not base64" -> Some("%%%")
  ).foreach { (reason, since) =>
    test(s"make: $reason is answered with a full resync and a fresh token") {
      poll(since = since).map { result =>
        val view = viewOf(result)
        assertEquals(view.full, true)
        assertEquals(view.changed.map(_.groupId.value), List("a"))
        assertEquals(view.gone, Nil, clue = "a full payload named groups as gone it cannot know about")
        assertEquals(view.token, currentToken)
      }
    }
  }

  test("make: nextPollMs is the refresh interval when healthy") {
    poll(since = None).map(result => assertEquals(viewOf(result).nextPollMs, Interval.toMillis))
  }

  test("make: nextPollMs is the degraded hint when there is one") {
    poll(since = None, degradedHint = Some(5000L)).map(result =>
      assertEquals(viewOf(result).nextPollMs, 5000L)
    )
  }

  test("make: absent previous snapshot falls back to full = true even when token matches current - 1") {
    val firstPass = snapshot(1L, List("a" -> 90L, "b" -> 80L))
    val useCase = LagPollUseCase.make[IO](snapshotsOf(firstPass, None), Interval, IO.pure(None))

    useCase
      .poll(ConsumerRig.Cluster, Set.empty, Some(LagToken.of(ConsumerRig.Cluster, 0L).value))
      .map { result =>
        val view = viewOf(result)
        assertEquals(view.full, true)
        assertEquals(view.changed.map(_.groupId.value), List("a", "b"))
        assertEquals(view.gone, Nil)
        assertEquals(view.token, LagToken.of(ConsumerRig.Cluster, 1L))
      }
  }

  test(
    "make: concurrently shifted previous (previous.version == current.version) falls back to full resync"
  ) {
    // Simulates a refresh advancing `previous` to `currentPass` between `cell.get` and `previousOf`.
    // Without verifying `previous.version == current.version - 1L`, `diff(Some(v2), v2, ...)` would emit
    // an empty delta (`changed = Nil, full = false`) while advancing the client's token to v2.
    val useCase =
      LagPollUseCase.make[IO](snapshotsOf(currentPass, Some(currentPass)), Interval, IO.pure(None))

    useCase
      .poll(
        ConsumerRig.Cluster,
        Set.empty,
        Some(LagToken.of(ConsumerRig.Cluster, previousPass.version).value)
      )
      .map { result =>
        val view = viewOf(result)
        assertEquals(view.full, true)
        assertEquals(view.changed.map(_.groupId.value), List("a"))
        assertEquals(view.changed.map(_.totalLag), List(Some(5L)))
        assertEquals(view.gone, Nil)
        assertEquals(view.token, currentToken)
      }
  }

  test(
    "make: lagging previous snapshot (previous.version < current.version - 1L) falls back to full resync"
  ) {
    val thirdPass = snapshot(3L, List("a" -> 99L))
    val useCase =
      LagPollUseCase.make[IO](snapshotsOf(thirdPass, Some(previousPass)), Interval, IO.pure(None))

    useCase
      .poll(ConsumerRig.Cluster, Set.empty, Some(LagToken.of(ConsumerRig.Cluster, 2L).value))
      .map { result =>
        val view = viewOf(result)
        assertEquals(view.full, true)
        assertEquals(view.changed.map(_.groupId.value), List("a"))
        assertEquals(view.gone, Nil)
        assertEquals(view.token, LagToken.of(ConsumerRig.Cluster, 3L))
      }
  }
}
