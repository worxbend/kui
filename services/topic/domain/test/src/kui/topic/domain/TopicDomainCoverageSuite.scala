package kui.topic.domain

import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.{BrokerId, ClusterId, PartitionId, TopicName}
import kui.testkit.KuiSuite

/** Direct domain coverage for `TopicError`, `TopicDetail`, `TopicSortField`, and total-order laws for every
  * domain `Ordering` given.
  */
final class TopicDomainCoverageSuite extends KuiSuite {

  import TopicGenerators.*

  private val topic: TopicName = TopicName.unsafe("orders.v1")
  private val cluster: ClusterId = ClusterId.unsafe("prod-eu")

  // ------------------------------------------------------------------------------------- TopicError

  test("topicErrorMessageAndToKuiCoverEveryCaseExhaustively") {
    val cases: List[(TopicError, String, kui.kernel.error.KuiError)] = List(
      (
        TopicError.NotFound(topic),
        "topic 'orders.v1' does not exist on this cluster",
        ApplicationError.NotFound("topic", "orders.v1", ErrorCode.TopicNotFound)
      ),
      (
        TopicError.ClusterNotFound(cluster),
        "no cluster named 'prod-eu' is configured",
        ApplicationError.NotFound("cluster", "prod-eu", ErrorCode.ClusterNotFound)
      ),
      (
        TopicError.Forbidden("TopicAuthorization"),
        "KUI is not authorized: TopicAuthorization",
        ApplicationError.Forbidden("KUI is not authorized: TopicAuthorization")
      ),
      (
        TopicError.Unreachable("timed out waiting for metadata", retryable = true),
        "the cluster could not be reached: timed out waiting for metadata",
        InfrastructureError.Timeout("kafka: timed out waiting for metadata", TopicError.RetryableAfterMs)
      ),
      (
        TopicError.Unreachable("TLS handshake failed", retryable = false),
        "the cluster could not be reached: TLS handshake failed",
        InfrastructureError.Unreachable(TopicError.Upstream, "TLS handshake failed")
      ),
      (
        TopicError.AlreadyExists(topic),
        "topic 'orders.v1' already exists on this cluster",
        ApplicationError.Conflict("topic 'orders.v1' already exists on this cluster")
      ),
      (
        TopicError.Rejected("replication factor exceeds broker count"),
        "the cluster refused the change: replication factor exceeds broker count",
        ApplicationError.Invalid(
          "the cluster refused the change: replication factor exceeds broker count",
          Nil
        )
      )
    )

    assertEquals(TopicError.Upstream, "kafka")
    assertEquals(TopicError.RetryableAfterMs, 0L)

    cases.foreach { case (error, expectedMessage, expectedKui) =>
      assertEquals(error.message, expectedMessage, error.toString)
      assertEquals(error.toKui, expectedKui, error.toString)
      assertEquals(TopicError.toKui(error), expectedKui, error.toString)
    }
  }

  // ------------------------------------------------------------------------------------ TopicDetail

  test("topicDetailOfSortsPartitionsAndKeepsSummaryConsistent") {
    val p2 =
      validPartition(2, Some(3), List(3, 1), List(3, 1), earliest = Some(10L), latest = Some(25L), Some(400L))
    val p0 =
      validPartition(0, Some(1), List(1, 2), List(1), earliest = Some(0L), latest = Some(10L), Some(100L))
    val p1 =
      validPartition(1, Some(2), List(2, 3), List(2, 3), earliest = Some(5L), latest = Some(15L), Some(200L))

    val detail = TopicDetail.of(
      name = topic,
      isInternal = false,
      partitions = List(p2, p0, p1),
      cleanupPolicy = Some("compact"),
      segmentCount = Some(9),
      topicId = Some("AAAAAAAAAAAAAAAAAAAAAQ")
    )

    assertEquals(detail.name, topic)
    assertEquals(detail.partitions.map(_.partition.value), List(0, 1, 2))
    assertEquals(detail.cleanupPolicy, Some("compact"))
    assertEquals(detail.summary.cleanupPolicy, Some("compact"))
    assertEquals(detail.segmentCount, Some(9))
    assertEquals(detail.topicId, Some("AAAAAAAAAAAAAAAAAAAAAQ"))
    assertEquals(
      detail.summary,
      TopicSummary.of(topic, isInternal = false, List(p0, p1, p2), Some("compact"))
    )

    val withDefaults = TopicDetail.of(topic, isInternal = true, Nil)
    assertEquals(withDefaults.name, topic)
    assert(withDefaults.summary.isInternal)
    assertEquals(withDefaults.partitions, Nil)
    assertEquals(withDefaults.cleanupPolicy, None)
    assertEquals(withDefaults.segmentCount, None)
    assertEquals(withDefaults.topicId, None)
  }

  property("topicDetailOfAlwaysSortsPartitionsAndDerivesSummaryFromSortedPartitions") {
    val shuffledPartitions: Gen[List[PartitionView]] =
      partitions.flatMap(parts => Gen.delay(Gen.const(scala.util.Random.shuffle(parts))))

    forAll(
      topicName,
      Arbitrary.arbitrary[Boolean],
      shuffledPartitions,
      Gen.option(Gen.oneOf("delete", "compact", "compact,delete")),
      Gen.option(Gen.choose(0, 1000)),
      Gen.option(Gen.alphaNumStr.suchThat(_.nonEmpty))
    ) { (name, internal, parts, policy, segments, id) =>
      val detail = TopicDetail.of(name, internal, parts, policy, segments, id)
      val expectedOrdered = parts.sorted

      assertEquals(detail.name, name)
      assertEquals(detail.partitions, expectedOrdered)
      assertEquals(detail.partitions.map(_.partition.value), parts.map(_.partition.value).sorted)
      assertEquals(detail.summary, TopicSummary.of(name, internal, expectedOrdered, policy))
      assertEquals(detail.cleanupPolicy, policy)
      assertEquals(detail.summary.cleanupPolicy, policy)
      assertEquals(detail.segmentCount, segments)
      assertEquals(detail.topicId, id)
    }
  }

  // --------------------------------------------------------------------------------- TopicSortField

  test("topicSortFieldWireAndFromWireAreABijectionWithExactTokens") {
    val expected: Map[TopicSortField, String] = Map(
      TopicSortField.Name -> "name",
      TopicSortField.Partitions -> "partitions",
      TopicSortField.ReplicationFactor -> "replicationFactor",
      TopicSortField.OutOfSyncReplicas -> "outOfSyncReplicas",
      TopicSortField.Size -> "size",
      TopicSortField.MessageCount -> "messageCount"
    )

    assertEquals(TopicSortField.Default, TopicSortField.Name)
    assertEquals(expected.keySet, TopicSortField.values.toSet)
    assertEquals(TopicSortField.values.map(_.wire).distinct.length, TopicSortField.values.length)

    TopicSortField.values.foreach { field =>
      assertEquals(field.wire, expected(field))
      assertEquals(TopicSortField.fromWire(field.wire), Some(field))
    }

    List("", "Name", "NAME", "unknown", "partitions:desc", " size", "message_count").foreach { bad =>
      assertEquals(TopicSortField.fromWire(bad), None, s"unexpected decode for '$bad'")
    }
  }

  property("topicSortFieldFromWireRejectsEveryUnknownToken") {
    val validTokens = TopicSortField.values.map(_.wire).toSet

    forAll(Gen.asciiStr.suchThat(raw => !validTokens.contains(raw))) { raw =>
      assertEquals(TopicSortField.fromWire(raw), None)
    }
  }

  // ------------------------------------------------------------------------ Ordering total-order laws

  private val replicaGen: Gen[Replica] =
    for {
      broker <- Gen.choose(0, 12).map(BrokerId.unsafe)
      leader <- Arbitrary.arbitrary[Boolean]
      inSync <- Arbitrary.arbitrary[Boolean]
    } yield Replica(broker, leader, inSync)

  private val partitionViewGen: Gen[PartitionView] =
    Gen.choose(0, 12).flatMap(partition)

  private val configEntryGen: Gen[TopicConfigEntry] =
    for {
      name <- Gen.oneOf(
        "cleanup.policy",
        "compression.type",
        "max.message.bytes",
        "retention.ms",
        "segment.bytes"
      )
      value <- Gen.option(Gen.alphaNumStr)
      source <- Gen.oneOf(ConfigSource.values.toIndexedSeq)
      sensitive <- Arbitrary.arbitrary[Boolean]
      readOnly <- Arbitrary.arbitrary[Boolean]
    } yield TopicConfigEntry(name, value, source, sensitive, readOnly, documentation = None, synonyms = Nil)

  private val clusterIdGen: Gen[ClusterId] =
    for {
      head <- Gen.alphaLowerChar
      tail <- Gen.listOfN(5, Gen.oneOf(Gen.alphaLowerChar, Gen.numChar, Gen.const('-')))
    } yield ClusterId.unsafe((head :: tail).mkString)

  private val clusterRefGen: Gen[ClusterRef] =
    for {
      id <- clusterIdGen
      name <- Gen.alphaNumStr
      readOnly <- Arbitrary.arbitrary[Boolean]
    } yield ClusterRef(id, name, readOnly)

  private def assertOrderingLaws[A](label: String, gen: Gen[A])(using ord: Ordering[A]): Unit =
    property(s"$label Ordering satisfies reflexivity, antisymmetry, totality, and transitivity") {
      forAll(gen, gen, gen) { (a, b, c) =>
        // Reflexivity
        assertEquals(ord.compare(a, a), 0)
        assert(ord.lteq(a, a))
        assert(ord.gteq(a, a))
        assert(ord.equiv(a, a))

        // Antisymmetry (sign reversal) & totality across all pairs
        val pairs = List((a, b), (b, c), (a, c))
        pairs.foreach { case (x, y) =>
          assertEquals(math.signum(ord.compare(x, y)), -math.signum(ord.compare(y, x)))
          assert(ord.lteq(x, y) || ord.lteq(y, x))
          if ord.lteq(x, y) && ord.lteq(y, x) then assert(ord.equiv(x, y))
        }

        // Transitivity across every permutation of (a, b, c) so every triple exercises the implication
        val triples = List(
          (a, b, c),
          (a, c, b),
          (b, a, c),
          (b, c, a),
          (c, a, b),
          (c, b, a)
        )
        triples.foreach { case (x, y, z) =>
          if ord.lteq(x, y) && ord.lteq(y, z) then assert(ord.lteq(x, z))
          if ord.lt(x, y) && ord.lt(y, z) then assert(ord.lt(x, z))
        }
      }
    }

  assertOrderingLaws[Replica]("Replica", replicaGen)
  assertOrderingLaws[PartitionView]("PartitionView", partitionViewGen)
  assertOrderingLaws[TopicConfigEntry]("TopicConfigEntry", configEntryGen)
  assertOrderingLaws[ClusterRef]("ClusterRef", clusterRefGen)
  assertOrderingLaws[TopicSummary]("TopicSummary", topicSummary)

  test("domainOrderingsMatchTheirDocumentedSortKeys") {
    val r1 = Replica(BrokerId.unsafe(2), isLeader = false, isInSync = true)
    val r2 = Replica(BrokerId.unsafe(1), isLeader = true, isInSync = true)
    assertEquals(List(r1, r2).sorted, List(r2, r1))

    val p1 = validPartition(2, Some(1), List(1), List(1))
    val p2 = validPartition(0, Some(1), List(1), List(1))
    assertEquals(List(p1, p2).sorted.map(_.partition), List(PartitionId.unsafe(0), PartitionId.unsafe(2)))

    val c1 = ClusterRef(ClusterId.unsafe("zeta"), "Alpha Name", readOnly = false)
    val c2 = ClusterRef(ClusterId.unsafe("alpha"), "Zeta Name", readOnly = true)
    assertEquals(List(c1, c2).sorted.map(_.id.value), List("alpha", "zeta"))

    val s1 = TopicSummary.of(TopicName.unsafe("orders"), isInternal = false, Nil)
    val s2 = TopicSummary.of(TopicName.unsafe("alerts"), isInternal = true, Nil)
    assertEquals(List(s1, s2).sorted.map(_.name.value), List("alerts", "orders"))
  }
}
