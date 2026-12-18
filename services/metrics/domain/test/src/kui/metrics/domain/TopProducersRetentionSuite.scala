package kui.metrics.domain

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** `TopProducers.retained`: what a retained sample keeps of a scrape's per-topic list, and the one promise
  * that makes keeping less safe — no ranking anybody can ask for answers differently.
  *
  * The property is the contract. The examples beside it pin the three edges a generator reaches only by luck:
  * an internal topic whose rate is not a number, a list far longer than the ceiling, and a tie on the rate.
  */
final class TopProducersRetentionSuite extends ScalaCheckSuite {

  /** Rates that exercise every branch of the ranking: ties, signed zeroes and the three non-finite values. */
  private val rate: Gen[Double] =
    Gen.frequency(
      6 -> Gen.choose(-5.0d, 1.0e6d),
      3 -> Gen.oneOf(0.0d, -0.0d, 1.0d, 5.0d, 42.0d),
      1 -> Gen.oneOf(Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity)
    )

  /** Names from a small pool, so duplicates and name ties happen, with a share of them internal. */
  private val name: Gen[String] =
    Gen.frequency(
      8 -> Gen.choose(0, 400).map(index => s"topic-$index"),
      2 -> Gen.oneOf("__consumer_offsets", "__transaction_state", "__cluster_metadata"),
      1 -> Gen.oneOf("_audit", "_schemas")
    )

  private val producer: Gen[TopicProducer] =
    for {
      topic <- name
      bytes <- rate
    } yield TopicProducer(topic, bytes)

  /** Up to several times the ceiling, so the cut is exercised on most runs rather than on a lucky few. */
  private val scrape: Gen[List[TopicProducer]] =
    Gen.choose(0, TopProducers.MaxRanked * 4).flatMap(size => Gen.listOfN(size, producer))

  private val count: Gen[Int] = Gen.choose(1, TopProducers.MaxRanked)

  private def isInternal(topic: TopicProducer): Boolean =
    topic.topic.startsWith(TopProducers.InternalTopicPrefix)

  /** A row as something `==` can compare: `NaN != NaN`, and an internal row may carry one. */
  private def comparable(topics: List[TopicProducer]): List[(String, Long)] =
    topics.map(row => row.topic -> java.lang.Double.doubleToLongBits(row.bytesInPerSecond))

  property("every ranking up to MaxRanked over a retained list is the ranking over the whole scrape") {
    // `of` answers only finite application rows and a count, so `==` is exact here without `comparable`.
    forAll(scrape, count) { (topics, asked) =>
      assertEquals(TopProducers.of(TopProducers.retained(topics), asked), TopProducers.of(topics, asked))
    }
  }

  property("a retained list holds every internal topic and at most MaxRanked finite application topics") {
    forAll(scrape) { topics =>
      val kept = TopProducers.retained(topics)
      val application = kept.filterNot(isInternal)

      assertEquals(comparable(kept.filter(isInternal)), comparable(topics.filter(isInternal)))
      assert(application.sizeIs <= TopProducers.MaxRanked, s"${application.size} application rows kept")
      assert(application.forall(_.bytesInPerSecond.isFinite), application.toString)
    }
  }

  property("retaining a retained list changes nothing") {
    forAll(scrape) { topics =>
      val once = TopProducers.retained(topics)
      assertEquals(comparable(TopProducers.retained(once)), comparable(once))
    }
  }

  test("an internal topic is kept whatever its rate, because it is counted rather than ranked") {
    // `internalTopicsExcluded` counts every `__` line, including one whose rate is `NaN`. Dropping it with
    // the other non-finite rates would make the card say one fewer internal topic was left out.
    val topics = List(
      TopicProducer("__consumer_offsets", Double.NaN),
      TopicProducer("__transaction_state", Double.PositiveInfinity),
      TopicProducer("orders.v1", Double.NaN),
      TopicProducer("payments.v1", 3.0d)
    )

    val kept = TopProducers.retained(topics)

    assertEquals(kept.map(_.topic), List("__consumer_offsets", "__transaction_state", "payments.v1"))
    assert(kept.headOption.exists(_.bytesInPerSecond.isNaN), kept.toString)
    assertEquals(TopProducers.of(kept, 5), TopProducers.of(topics, 5))
    assertEquals(TopProducers.of(kept, 5).internalTopicsExcluded, 2)
  }

  test("two thousand application topics are cut to the MaxRanked busiest, in ranking order") {
    val topics = (0 until 2000).toList.map(index => TopicProducer(f"topic-$index%04d", index.toDouble))

    val kept = TopProducers.retained(topics)

    assertEquals(kept.size, TopProducers.MaxRanked)
    assertEquals(kept.headOption.map(_.topic), Some("topic-1999"))
    assertEquals(kept.lastOption.map(_.topic), Some(f"topic-${2000 - TopProducers.MaxRanked}%04d"))
    assertEquals(
      TopProducers.of(kept, TopProducers.MaxRanked),
      TopProducers.of(topics, TopProducers.MaxRanked)
    )
  }

  test("a tie at the cut is broken by name, the same way the ranking breaks it") {
    // Sixty topics on one rate: the cut has to keep the fifty the ranking would show, which are the first
    // fifty by name, and not the first fifty the exporter happened to print.
    val topics = (0 until 60).toList.reverse.map(index => TopicProducer(f"tied-$index%02d", 7.0d))

    assertEquals(
      TopProducers.retained(topics).map(_.topic),
      (0 until TopProducers.MaxRanked).toList.map(index => f"tied-$index%02d")
    )
  }

  test("an empty list stays empty, so a served family with no topic line is still an answer") {
    assertEquals(TopProducers.retained(Nil), Nil)
  }
}
