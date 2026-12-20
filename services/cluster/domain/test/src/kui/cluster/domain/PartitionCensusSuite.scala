package kui.cluster.domain

import scala.collection.immutable.TreeSet

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.{BrokerId, ClusterId, TopicName}
import kui.testkit.KuiSuite

/** The fold behind every partition figure the cluster service publishes, and the refusal in front of it.
  *
  * The refusal is what these cases are mostly about. A census is easy arithmetic; the thing that can be wrong
  * is publishing it when the sweep it came from was not whole, and that mistake is invisible on screen
  * because a partial sum is still a number.
  */
final class PartitionCensusSuite extends KuiSuite {

  private def broker(id: Int): BrokerId = BrokerId.unsafe(id)

  private val healthy = List(
    TopologyFixtures.placement(leader = 1),
    TopologyFixtures.placement(leader = 2),
    TopologyFixtures.placement(leader = 3),
    TopologyFixtures.placement(leader = 1)
  )

  test("aCompleteSweepCountsEveryPartitionOnceAndAttributesItToEveryReplica") {
    val census = PartitionCensus.of(healthy)

    assertEquals(census.partitions, 4)
    assertEquals(census.online, 4)
    assertEquals(census.offline, 0)
    assertEquals(census.underReplicated, 0)
    // Every partition of the fixture is replicated on all three brokers, so each hosts all four.
    assertEquals(List(1, 2, 3).map(id => census.hosted(broker(id))), List(4, 4, 4))
    // And the leaders add up to the partition count, which is the invariant a broker table is read against:
    // a cluster's leader counts summed across its brokers is its partition count, never more.
    assertEquals(List(1, 2, 3).map(id => census.led(broker(id))).sum, census.partitions)
    assertEquals(census.led(broker(1)), 2)
  }

  test("aPartitionWithFewerInSyncThanAssignedIsUnderReplicated") {
    val census = PartitionCensus.of(
      List(
        TopologyFixtures.placement(leader = 1, inSync = Some(List(1, 2))),
        TopologyFixtures.placement(leader = 2)
      )
    )

    assertEquals(census.underReplicated, 1)
    // Still online: a partition can be under-replicated and perfectly readable, and conflating the two
    // would report an ordinary follower restart as an outage.
    assertEquals(census.online, 2)
  }

  test("aLeaderlessPartitionIsOfflineAndIsAttributedToNoBroker") {
    val census = PartitionCensus.of(
      List(PartitionPlacement(leader = None, replicas = Set(broker(1), broker(2)), inSync = Set.empty))
    )

    assertEquals(census.offline, 1)
    assertEquals(census.online, 0)
    assertEquals(census.ledByBroker, Map.empty[BrokerId, Int])
    // It is still *hosted*: the replicas exist on those disks whether or not one of them is leading.
    assertEquals(census.hosted(broker(1)), 1)
  }

  test("aBrokerHostingNothingCountsZeroRatherThanBeingAbsentFromTheAnswer") {
    // The distinction the whole design turns on. Once the sweep is complete a broker that leads nothing has
    // been *measured* as leading nothing, and the row shows `0`. Absence is reserved for a sweep that was
    // not complete, which never produces a census at all.
    val census = PartitionCensus.of(List(TopologyFixtures.placement(leader = 1, replicas = List(1))))

    assertEquals(census.led(broker(9)), 0)
    assertEquals(census.hosted(broker(9)), 0)
  }

  test("combineFoldsTwoChunksWithoutLosingABrokerFromEitherSide") {
    val left = PartitionCensus.of(List(TopologyFixtures.placement(leader = 1, replicas = List(1, 2))))
    val right = PartitionCensus.of(List(TopologyFixtures.placement(leader = 3, replicas = List(2, 3))))
    val whole = left.combine(right)

    assertEquals(whole.partitions, 2)
    assertEquals(whole.hosted(broker(2)), 2)
    assertEquals(whole.led(broker(1)), 1)
    assertEquals(whole.led(broker(3)), 1)
    // Folding in the other order must give the same answer, or a chunked sweep would depend on which
    // chunk the broker happened to finish first.
    assertEquals(right.combine(left), whole)
  }

  test("aSweepWithOneUnreadableTopicYieldsNoCensusAtAll") {
    // The packet's whole point. The census inside the sweep is a real fold over the topics that *did*
    // answer, and it must not be reachable: a total over 3,998 of 4,000 topics looks measured and is
    // wrong in the direction that reassures.
    val partial = TopicSweep(
      census = PartitionCensus.of(healthy),
      topics = 5,
      unreadable = Set(TopicName.unsafe("payments"))
    )

    assert(!partial.isComplete)
    assertEquals(partial.complete, None)
    assertEquals(partial.described, 4)
  }

  test("aCompleteSweepYieldsItsCensus") {
    val whole = TopicSweep(PartitionCensus.of(healthy), topics = 4, unreadable = Set.empty)

    assert(whole.isComplete)
    assertEquals(whole.complete.map(_.partitions), Some(4))
    assertEquals(whole.described, 4)
  }

  test("aClusterWithNoTopicsIsCompletelyCountedAndCountsZero") {
    // Not the same as a refusal, and the difference is the difference between "this cluster has no topics"
    // and "KUI could not count them".
    assertEquals(TopicSweep.emptyCluster.complete, Some(PartitionCensus.empty))
    assertEquals(TopicSweep.emptyCluster.census.partitions, 0)
  }

  test("partitionCensusOfMatchesIncrementalAddAcrossEmptyAndMixedPlacements") {
    assertEquals(PartitionCensus.of(Nil), PartitionCensus.empty)

    val mixed = List(
      TopologyFixtures.placement(leader = 1, replicas = List(1, 2, 3), inSync = Some(List(1, 2, 3))),
      TopologyFixtures.placement(leader = 2, replicas = List(1, 2, 3), inSync = Some(List(2))),
      PartitionPlacement(leader = None, replicas = Set(broker(2), broker(3)), inSync = Set.empty),
      TopologyFixtures.placement(leader = 1, replicas = List(1, 4), inSync = Some(List(1, 4)))
    )

    val expected = mixed.foldLeft(PartitionCensus.empty)(_.add(_))
    assertEquals(PartitionCensus.of(mixed), expected)
  }

  private val genBrokerId: Gen[BrokerId] = Gen.choose(1, 5).map(BrokerId.unsafe)

  private val genPlacement: Gen[PartitionPlacement] =
    for {
      replicas <- Gen.choose(0, 4).flatMap(n => Gen.listOfN(n, genBrokerId)).map(_.toSet)
      inSync <-
        if replicas.isEmpty then Gen.const(Set.empty[BrokerId])
        else Gen.someOf(replicas).map(_.toSet)
      leader <-
        if inSync.isEmpty then Gen.const(None)
        else Gen.oneOf(Gen.const(None), Gen.oneOf(inSync.toSeq).map(Some(_)))
    } yield PartitionPlacement(leader = leader, replicas = replicas, inSync = inSync)

  private val genPlacements: Gen[List[PartitionPlacement]] =
    Gen.choose(0, 12).flatMap(n => Gen.listOfN(n, genPlacement))

  private val genCensus: Gen[PartitionCensus] = genPlacements.map(PartitionCensus.of)

  property("combineIsAssociative") {
    forAll(genCensus, genCensus, genCensus) { (a, b, c) =>
      assertEquals(a.combine(b).combine(c), a.combine(b.combine(c)))
    }
  }

  property("combineIsCommutative") {
    forAll(genCensus, genCensus) { (a, b) =>
      assertEquals(a.combine(b), b.combine(a))
    }
  }

  property("emptyIsLeftAndRightIdentityForCombine") {
    forAll(genCensus) { census =>
      assertEquals(census.combine(PartitionCensus.empty), census)
      assertEquals(PartitionCensus.empty.combine(census), census)
    }
  }

  property("ofMatchesIncrementalAddAndIsHomomorphicUnderCombine") {
    forAll(genPlacements, genPlacements) { (left, right) =>
      val fromOf = PartitionCensus.of(left)
      val fromAdd = left.foldLeft(PartitionCensus.empty)(_.add(_))
      assertEquals(fromOf, fromAdd)
      assertEquals(fromOf.online + fromOf.offline, fromOf.partitions)
      assertEquals(fromOf.summary, PartitionSummary(fromOf.online, fromOf.offline, fromOf.underReplicated))
      assertEquals(
        PartitionCensus.of(left ++ right),
        PartitionCensus.of(left).combine(PartitionCensus.of(right))
      )
    }
  }

  private val genClusterRef: Gen[ClusterRef] =
    for {
      id <- Gen.oneOf("alpha", "beta", "gamma").map(ClusterId.unsafe)
      displayName <- Gen.oneOf("Alpha", "Beta", "Production")
    } yield ClusterRef(id, displayName)

  property("clusterRefOrderingSatisfiesTotalOrderLawsAndEqualsConsistency") {
    val ord = summon[Ordering[ClusterRef]]
    forAll(genClusterRef, genClusterRef, genClusterRef) { (a, b, c) =>
      assertEquals(ord.compare(a, a), 0)
      assertEquals(math.signum(ord.compare(a, b)), -math.signum(ord.compare(b, a)))
      assertEquals(ord.compare(a, b) == 0, a == b)
      if ord.lteq(a, b) && ord.lteq(b, c) then assert(ord.lteq(a, c))
    }
  }

  test("clusterRefOrderingSortsByDisplayNameThenIdAndPreservesDistinctIdsInTreeSet") {
    val a1 = ClusterRef(ClusterId.unsafe("a-1"), "Alpha")
    val a2 = ClusterRef(ClusterId.unsafe("a-2"), "Alpha")
    val b1 = ClusterRef(ClusterId.unsafe("a-0"), "Beta")

    assertEquals(List(b1, a2, a1).sorted, List(a1, a2, b1))
    val set = TreeSet(b1, a2, a1)
    assertEquals(set.size, 3)
    assertEquals(set.toList, List(a1, a2, b1))
  }
}
