package kui.topic.infrastructure

import java.util.concurrent.{CompletionException, TimeoutException as JTimeoutException}

import scala.jdk.CollectionConverters.*

import org.apache.kafka.clients.admin.{
  Config,
  ConfigEntry,
  KuiTopicTestSynonyms,
  LogDirDescription,
  ReplicaInfo as KafkaReplicaInfo
}
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.{
  IllegalSaslStateException,
  KafkaStorageException,
  SaslAuthenticationException,
  SslAuthenticationException,
  TimeoutException,
  UnsupportedSaslMechanismException
}
import org.apache.kafka.common.{Node, TopicPartition, TopicPartitionInfo}

import kui.kafka.KafkaClientConfigurationFailure
import kui.kernel.error.InfrastructureError
import kui.kernel.{BrokerId, PartitionId, TopicName}
import kui.testkit.KuiSuite
import kui.topic.domain.{ConfigSource, TopicError}

/** The conversions from Kafka's vocabulary to the topic domain's.
  *
  * These are the functions where a wrong answer is invisible: a `-1` broker id rendered as the leader of an
  * offline partition, a default that is not a default, an offset attached to a partition that could not have
  * reported one. They are pure, so they are asserted directly rather than through a broker.
  */
final class KafkaTopicAdminSuite extends KuiSuite {

  private val broker1 = new Node(1, "kafka", 9092)
  private val broker2 = new Node(2, "kafka", 9092)
  private val topic = TopicName.unsafe("orders.v1")

  private def info(
      partition: Int,
      leader: Node | Null,
      replicas: List[Node],
      isr: List[Node]
  ): TopicPartitionInfo =
    new TopicPartitionInfo(partition, leader, replicas.asJava, isr.asJava)

  // ---------------------------------------------------------------------------- the leaderless partition

  test("Kafka's two ways of saying 'no leader' both mean no leader") {
    // A `null` leader and `Node.noNode` — whose id is -1 — are the same fact. Code that checks only the
    // null reports broker -1 as the leader of an offline partition, which is a broker that does not exist
    // and an operator who goes looking for it.
    assertEquals(KafkaTopicAdmin.leaderOf(info(0, null, List(broker1), Nil)), None)
    assertEquals(KafkaTopicAdmin.leaderOf(info(0, Node.noNode, List(broker1), Nil)), None)
    assertEquals(KafkaTopicAdmin.leaderOf(info(0, broker1, List(broker1), List(broker1))).map(_.id), Some(1))
  }

  test("a leaderless partition carries no offsets, even when the bounds map holds some") {
    // The domain refuses a leaderless partition that carries offsets, because KUI never asks one for its
    // offsets and a value there would mean something invented it. This is the adapter side of that rule:
    // a stale entry left in the bounds map from when the partition still had a leader must not be used.
    val key = new TopicPartition(topic.value, 0)
    val bounds = KafkaTopicAdmin.OffsetBounds(Map(key -> 0L), Map(key -> 99L))
    val view = KafkaTopicAdmin.partitionView(topic, info(0, null, List(broker1), Nil), bounds)

    assertEquals(view.map(_.leader), Some(None))
    assertEquals(view.flatMap(_.latestOffset), None)
    assertEquals(view.map(_.isLeaderless), Some(true))
  }

  test("a led partition carries the offsets that were read for it") {
    val key = new TopicPartition(topic.value, 3)
    val bounds = KafkaTopicAdmin.OffsetBounds(Map(key -> 10L), Map(key -> 42L))
    val view =
      KafkaTopicAdmin.partitionView(topic, info(3, broker1, List(broker1, broker2), List(broker1)), bounds)

    assertEquals(view.flatMap(_.earliestOffset), Some(10L))
    assertEquals(view.flatMap(_.latestOffset), Some(42L))
    assertEquals(view.flatMap(_.messageCount), Some(32L))
    assertEquals(view.map(_.leader), Some(Some(BrokerId.unsafe(1))))
    // Broker 2 is a replica and not in the ISR, which is what "under-replicated" means on the list screen.
    assertEquals(view.map(_.outOfSyncReplicas), Some(1))
  }

  test("a partition the broker described impossibly is dropped, not raised") {
    // An in-sync replica that is not a replica is a shape no healthy broker produces and one the domain
    // refuses. The adapter drops the row: a short partition table is a visible problem an operator can act
    // on, and an exception here would blank the whole topic list over one bad row.
    val impossible = info(0, broker1, List(broker1), List(broker1, broker2))

    assertEquals(KafkaTopicAdmin.partitionView(topic, impossible, KafkaTopicAdmin.OffsetBounds.empty), None)
  }

  test("a negative partition id from the broker is refused, never wrapped unchecked") {
    val result = KafkaTopicAdmin.partitionViewEither(
      topic,
      info(-1, broker1, List(broker1), List(broker1)),
      KafkaTopicAdmin.OffsetBounds.empty
    )

    assert(result.isLeft, s"a partition id of -1 must not reach the wire: $result")
  }

  test("Node.noNode in the replicas or the ISR is refused rather than rendered as broker -1") {
    val inReplicas = info(0, broker1, List(broker1, Node.noNode), List(broker1))
    val inIsr = info(0, broker1, List(broker1), List(broker1, Node.noNode))

    assert(KafkaTopicAdmin.partitionViewEither(topic, inReplicas, KafkaTopicAdmin.OffsetBounds.empty).isLeft)
    assert(KafkaTopicAdmin.partitionViewEither(topic, inIsr, KafkaTopicAdmin.OffsetBounds.empty).isLeft)
    assertEquals(KafkaTopicAdmin.partitionView(topic, inReplicas, KafkaTopicAdmin.OffsetBounds.empty), None)
  }

  test("a well-formed partition still validates to the same view") {
    val view = KafkaTopicAdmin.partitionViewEither(
      topic,
      info(2, broker2, List(broker1, broker2), List(broker2)),
      KafkaTopicAdmin.OffsetBounds.empty
    )

    assertEquals(view.map(_.partition), Right(PartitionId.unsafe(2)))
    assertEquals(view.map(_.replicas.map(_.broker)), Right(List(BrokerId.unsafe(1), BrokerId.unsafe(2))))
  }

  test("only the partitions that have a leader are asked for their offsets") {
    val description = new org.apache.kafka.clients.admin.TopicDescription(
      topic.value,
      false,
      List(info(0, broker1, List(broker1), List(broker1)), info(1, null, List(broker1), Nil)).asJava
    )

    assertEquals(
      KafkaTopicAdmin.leadPartitions(description),
      List(new TopicPartition(topic.value, 0))
    )
  }

  // ---------------------------------------------------------------------------- size on disk

  private def kafkaDir(replicas: (TopicPartition, KafkaReplicaInfo)*): LogDirDescription =
    new LogDirDescription(null, replicas.toMap.asJava, 10_000L, 9_000L)

  test("replicaSizesFromLogDirs sums across log directories and excludes future replicas") {
    val tp0 = new TopicPartition(topic.value, 0)
    val tp1 = new TopicPartition(topic.value, 1)

    // Across directories on one broker, non-future replicas are summed while `isFuture = true` copies
    // written by an in-progress `alterReplicaLogDirs` move are excluded so size is never doubled.
    val dirs = Map(
      "/data/1" -> kafkaDir(
        tp0 -> new KafkaReplicaInfo(1000L, 0L, false),
        tp1 -> new KafkaReplicaInfo(40L, 0L, false)
      ),
      "/data/2" -> kafkaDir(
        tp0 -> new KafkaReplicaInfo(2000L, 0L, false)
      ),
      "/data/3" -> kafkaDir(
        tp0 -> new KafkaReplicaInfo(900L, 0L, true),
        tp1 -> new KafkaReplicaInfo(999L, 0L, true)
      )
    ).asJava

    val sizes = KafkaTopicAdmin.replicaSizesFromLogDirs(dirs)

    assertEquals(sizes, Right(Map(tp0 -> 3000L, tp1 -> 40L)))
  }

  test("mergeSizes sums partition replica sizes across brokers and handles empty and single-broker inputs") {
    val tp0 = new TopicPartition(topic.value, 0)
    val tp1 = new TopicPartition(topic.value, 1)
    val tp2 = new TopicPartition(topic.value, 2)

    assertEquals(KafkaTopicAdmin.mergeSizes(Nil), Map.empty[TopicPartition, Long])
    assertEquals(KafkaTopicAdmin.mergeSizes(List(Map(tp0 -> 1000L))), Map(tp0 -> 1000L))
    assertEquals(
      KafkaTopicAdmin.mergeSizes(
        List(
          Map(tp0 -> 1000L, tp1 -> 40L),
          Map(tp0 -> 2000L, tp2 -> 500L),
          Map(tp0 -> 300L)
        )
      ),
      Map(tp0 -> 3300L, tp1 -> 40L, tp2 -> 500L)
    )
  }

  test("a partition with a replica on a broker that did not answer reports no size at all") {
    // The sum of the copies that answered is a real number that is too small, and a number that is too
    // small is worse than no number: it is indistinguishable from a topic that is genuinely that size.
    val key = new TopicPartition(topic.value, 0)
    val sizes = KafkaTopicAdmin.ReplicaSizes(
      bytes = Map(key -> 1000L),
      unreadableBrokers = Set(BrokerId.unsafe(2))
    )

    assertEquals(sizes.sizeOf(key, List(BrokerId.unsafe(1))), Some(1000L))
    assertEquals(sizes.sizeOf(key, List(BrokerId.unsafe(1), BrokerId.unsafe(2))), None)
  }

  test("a partition carries the size the log directories reported for it") {
    val key = new TopicPartition(topic.value, 3)
    val bounds = KafkaTopicAdmin.OffsetBounds(Map(key -> 0L), Map(key -> 1L))
    val sizes = KafkaTopicAdmin.ReplicaSizes(Map(key -> 4096L), Set.empty)
    val view =
      KafkaTopicAdmin.partitionView(topic, info(3, broker1, List(broker1), List(broker1)), bounds, sizes)

    assertEquals(view.flatMap(_.sizeBytes), Some(4096L))
  }

  test("a cluster that reported no log directories leaves every size absent") {
    val key = new TopicPartition(topic.value, 3)
    val bounds = KafkaTopicAdmin.OffsetBounds(Map(key -> 0L), Map(key -> 1L))
    val view = KafkaTopicAdmin
      .partitionView(topic, info(3, broker1, List(broker1), List(broker1)), bounds)

    assertEquals(view.flatMap(_.sizeBytes), None)
  }

  // ---------------------------------------------------------------------------- configuration

  test("every Kafka config source has a name, and an unknown one does not become a default") {
    import ConfigEntry.ConfigSource as Kafka

    assertEquals(KafkaTopicAdmin.configSource(Kafka.DYNAMIC_TOPIC_CONFIG), ConfigSource.DynamicTopic)
    assertEquals(KafkaTopicAdmin.configSource(Kafka.STATIC_BROKER_CONFIG), ConfigSource.StaticBroker)
    assertEquals(KafkaTopicAdmin.configSource(Kafka.DEFAULT_CONFIG), ConfigSource.Default)
    assertEquals(KafkaTopicAdmin.configSource(Kafka.UNKNOWN), ConfigSource.Unknown)
    // The one that matters: a source KUI does not recognise must not be reported as `Default`, or the
    // Settings tab would show an operator's deliberate override as "unchanged from the default".
    assert(KafkaTopicAdmin.configSource(Kafka.DYNAMIC_BROKER_LOGGER_CONFIG) != ConfigSource.Default)
  }

  test("the default a setting is compared against comes from the broker's own synonyms") {
    // `TopicConfigEntry.defaultValue` derives the default from the synonym whose source is DEFAULT_CONFIG
    // rather than storing it, so this is the adapter's obligation: carry the synonyms through. Dropping
    // them would make every setting look overridden.
    val raw = new ConfigEntry(
      "retention.ms",
      "604800000",
      ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG,
      false,
      false,
      List(
        KuiTopicTestSynonyms
          .synonym("retention.ms", "604800000", ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG),
        KuiTopicTestSynonyms.synonym("log.retention.ms", "-1", ConfigEntry.ConfigSource.DEFAULT_CONFIG)
      ).asJava,
      ConfigEntry.ConfigType.LONG,
      "how long a record is kept"
    )

    val entry = KafkaTopicAdmin.configEntry(raw)

    assertEquals(entry.name, "retention.ms")
    assertEquals(entry.value, Some("604800000"))
    assertEquals(entry.source, ConfigSource.DynamicTopic)
    assertEquals(entry.defaultValue, Some("-1"))
    assert(entry.isOverridden, "a seven-day retention over a default of -1 is an override")
  }

  test("the list's cleanup column is read out of the batched configuration, and never defaulted") {
    // The scrape reads `cleanup.policy` for every topic in one batched `describeConfigs`, and this is the
    // per-topic decision that batch's answer is folded through. `delete` is Kafka's own default, so writing
    // it in for a topic whose configuration could not be read would turn "KUI does not know" into a
    // confident statement about a topic that might be `compact` — the difference between a topic that keeps
    // its records and one that does not.
    val compacted = new Config(List(entryOf("cleanup.policy", "compact")).asJava)
    val other = new Config(List(entryOf("retention.ms", "604800000")).asJava)
    val unreadable = new Config(List(entryOf("cleanup.policy", null)).asJava)

    assertEquals(KafkaTopicAdmin.cleanupPolicyOf(compacted), Some("compact"))
    assertEquals(KafkaTopicAdmin.cleanupPolicyOf(other), None)
    assertEquals(KafkaTopicAdmin.cleanupPolicyOf(unreadable), None)
    assertEquals(KafkaTopicAdmin.cleanupPolicyOf(new Config(List.empty[ConfigEntry].asJava)), None)
  }

  private def entryOf(name: String, value: String | Null): ConfigEntry =
    new ConfigEntry(
      name,
      value,
      ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG,
      false,
      false,
      List.empty[ConfigEntry.ConfigSynonym].asJava,
      ConfigEntry.ConfigType.STRING,
      null
    )

  test("a sensitive setting reports no value and no default") {
    val raw = new ConfigEntry(
      "ssl.key.password",
      null,
      ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG,
      true,
      false,
      List.empty[ConfigEntry.ConfigSynonym].asJava,
      ConfigEntry.ConfigType.PASSWORD,
      null
    )

    val entry = KafkaTopicAdmin.configEntry(raw)

    assertEquals(entry.value, None)
    assertEquals(entry.defaultValue, None)
    assertEquals(entry.documentation, None)
    assert(!entry.isOverridden, "a value KUI cannot see cannot be compared with a default")
  }

  test("a sensitive setting strips both its own value and every synonym value at ingestion") {
    val raw = new ConfigEntry(
      "ssl.key.password",
      "broker-leaked-secret",
      ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG,
      true,
      true,
      List(
        KuiTopicTestSynonyms.synonym(
          "ssl.key.password",
          "synonym-topic-secret",
          ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG
        ),
        KuiTopicTestSynonyms.synonym(
          "ssl.key.password",
          "synonym-default-secret",
          ConfigEntry.ConfigSource.DEFAULT_CONFIG
        )
      ).asJava,
      ConfigEntry.ConfigType.PASSWORD,
      null
    )

    val entry = KafkaTopicAdmin.configEntry(raw)

    assertEquals(entry.isSensitive, true)
    assertEquals(entry.value, None)
    assertEquals(entry.defaultValue, None)
    assertEquals(entry.synonyms.map(_.value), List(None, None))
    assertEquals(
      entry.synonyms.map(_.source),
      List(ConfigSource.DynamicTopic, ConfigSource.Default)
    )
    assert(!entry.toString.contains("broker-leaked-secret"), entry.toString)
    assert(!entry.toString.contains("synonym-topic-secret"), entry.toString)
    assert(!entry.toString.contains("synonym-default-secret"), entry.toString)
  }

  // ---------------------------------------------------------------------------- error classification

  test("permanent auth and configuration failures are non-retryable and never leak raw messages") {
    val sasl = KafkaTopicAdmin.topicError(
      new SaslAuthenticationException("failed for User:CN=svc-kui at kafka-1.internal:9093"),
      Some(topic)
    )
    val ssl = KafkaTopicAdmin.topicError(
      new SslAuthenticationException("keystore secret-pass rejected"),
      Some(topic)
    )
    val config = KafkaTopicAdmin.topicError(
      new ConfigException("No resolvable bootstrap urls: secret.internal:9092"),
      Some(topic)
    )
    val clientConfig = KafkaTopicAdmin.topicError(
      KafkaClientConfigurationFailure(InfrastructureError.AuthFailed("kafka")),
      None
    )
    val unsupportedSasl = KafkaTopicAdmin.topicError(
      new UnsupportedSaslMechanismException("SCRAM-SHA-512 rejected for User:CN=svc-kui"),
      Some(topic)
    )
    val illegalSasl = KafkaTopicAdmin.topicError(
      new IllegalSaslStateException("unexpected SASL state for secret.internal:9093"),
      Some(topic)
    )

    assertEquals(sasl, TopicError.Unreachable("SaslAuthentication", retryable = false))
    assertEquals(ssl, TopicError.Unreachable("SslAuthentication", retryable = false))
    assertEquals(config, TopicError.Unreachable("Config", retryable = false))
    assertEquals(clientConfig, TopicError.Unreachable("KafkaClientConfigurationFailure", retryable = false))
    assertEquals(unsupportedSasl, TopicError.Unreachable("UnsupportedSaslMechanism", retryable = false))
    assertEquals(illegalSasl, TopicError.Unreachable("IllegalSaslState", retryable = false))
    assert(!sasl.message.contains("svc-kui"))
    assert(!ssl.message.contains("secret-pass"))
    assert(!config.message.contains("secret.internal"))
    assert(!unsupportedSasl.message.contains("svc-kui"))
    assert(!illegalSasl.message.contains("secret.internal"))
  }

  test(
    "validateTopicName and parseTopicName delegate to TopicName.from and reject null, reserved, and illegal values"
  ) {
    assertEquals(KafkaTopicAdmin.validateTopicName("orders.v1"), Right(TopicName.unsafe("orders.v1")))
    assertEquals(KafkaTopicAdmin.validateTopicName(null), Left("broker reported a null topic name"))
    List("", ".", "..", "bad/topic", "bad topic", "a" * 250).foreach { invalid =>
      assertEquals(
        KafkaTopicAdmin.validateTopicName(invalid),
        TopicName.from(invalid).left.map(_.message)
      )
    }

    assertEquals(KafkaTopicAdmin.parseTopicName("orders.v1"), Some(TopicName.unsafe("orders.v1")))
    assertEquals(KafkaTopicAdmin.parseTopicName(null), None)
    assertEquals(KafkaTopicAdmin.parseTopicName(""), None)
    assertEquals(KafkaTopicAdmin.parseTopicName("."), None)
    assertEquals(KafkaTopicAdmin.parseTopicName(".."), None)
    assertEquals(KafkaTopicAdmin.parseTopicName("bad/topic"), None)
    assertEquals(KafkaTopicAdmin.parseTopicName("bad topic"), None)
    assertEquals(KafkaTopicAdmin.parseTopicName("a" * 250), None)
  }

  test("both Kafka and java.util.concurrent timeouts are classified as retryable") {
    val kafkaTimeout = KafkaTopicAdmin.topicError(
      new CompletionException(new TimeoutException("request timed out")),
      Some(topic)
    )
    val javaTimeout = KafkaTopicAdmin.topicError(
      new JTimeoutException("future timed out"),
      None
    )

    assertEquals(kafkaTimeout, TopicError.Unreachable("Timeout", retryable = true))
    assertEquals(javaTimeout, TopicError.Unreachable("Timeout", retryable = true))
  }

  test("replicaSizesFromLogDirs rejects null maps, offline dirs, null entries, and negative sizes") {
    val tp = new TopicPartition(topic.value, 0)

    assert(KafkaTopicAdmin.replicaSizesFromLogDirs(null).isLeft)

    val nullDirMap = new java.util.HashMap[String, LogDirDescription]()
    val _ = nullDirMap.put("/data/1", null)
    assert(KafkaTopicAdmin.replicaSizesFromLogDirs(nullDirMap).isLeft)

    val offlineDir = Map(
      "/data/1" -> new LogDirDescription(
        new KafkaStorageException("offline"),
        Map.empty[TopicPartition, KafkaReplicaInfo].asJava,
        -1L,
        -1L
      )
    ).asJava
    assert(KafkaTopicAdmin.replicaSizesFromLogDirs(offlineDir).isLeft)

    val nullReplicaMap = new java.util.HashMap[TopicPartition, KafkaReplicaInfo]()
    val _ = nullReplicaMap.put(tp, null)
    val nullReplicaDir = Map("/data/1" -> new LogDirDescription(null, nullReplicaMap, 1000L, 900L)).asJava
    assert(KafkaTopicAdmin.replicaSizesFromLogDirs(nullReplicaDir).isLeft)

    val nullKeyMap = new java.util.HashMap[TopicPartition, KafkaReplicaInfo]()
    val _ = nullKeyMap.put(null, new KafkaReplicaInfo(100L, 0L, false))
    val nullKeyDir = Map("/data/1" -> new LogDirDescription(null, nullKeyMap, 1000L, 900L)).asJava
    assert(KafkaTopicAdmin.replicaSizesFromLogDirs(nullKeyDir).isLeft)

    val negativeSizeDir = Map(
      "/data/1" -> new LogDirDescription(
        null,
        Map(tp -> new KafkaReplicaInfo(-1L, 0L, false)).asJava,
        1000L,
        900L
      )
    ).asJava
    assert(KafkaTopicAdmin.replicaSizesFromLogDirs(negativeSizeDir).isLeft)

    // Valid empty directory map is still accepted.
    assertEquals(
      KafkaTopicAdmin.replicaSizesFromLogDirs(Map.empty[String, LogDirDescription].asJava),
      Right(Map.empty[TopicPartition, Long])
    )
  }

  test("TopicLogDirs.extractBrokerIds handles nulls, negative nodes, and returns sorted distinct ids") {
    val broker3 = new Node(3, "kafka-3", 9092)
    val replicasWithNulls = new java.util.ArrayList[Node]()
    val _ = replicasWithNulls.add(broker3)
    val _ = replicasWithNulls.add(null)
    val _ = replicasWithNulls.add(Node.noNode)
    val _ = replicasWithNulls.add(broker1)

    val nullReplicasInfo =
      new TopicPartitionInfo(1, broker2, List(broker2).asJava, List(broker2).asJava) {
        override def replicas(): java.util.List[Node] = null
      }

    val partitionsWithNulls = new java.util.ArrayList[TopicPartitionInfo]()
    val _ = partitionsWithNulls.add(null)
    val _ =
      partitionsWithNulls.add(new TopicPartitionInfo(0, broker1, replicasWithNulls, List(broker1).asJava))
    val _ = partitionsWithNulls.add(nullReplicasInfo)
    val _ = partitionsWithNulls.add(info(2, broker2, List(broker2, broker1), List(broker2)))

    val desc1 = new org.apache.kafka.clients.admin.TopicDescription("t1", false, partitionsWithNulls)
    val descNullParts = new org.apache.kafka.clients.admin.TopicDescription("t2", false, null)
    val descriptions = List[org.apache.kafka.clients.admin.TopicDescription](null, desc1, descNullParts)

    assertEquals(
      TopicLogDirs.extractBrokerIds(descriptions),
      List(BrokerId.unsafe(1), BrokerId.unsafe(2), BrokerId.unsafe(3))
    )
    assertEquals(TopicLogDirs.extractBrokerIds(Nil), Nil)
  }

  test("brokerIds rejects null replica lists and null nodes inside replicas or ISR") {
    val nullReplicas =
      new TopicPartitionInfo(0, broker1, List(broker1).asJava, List(broker1).asJava) {
        override def replicas(): java.util.List[Node] = null
      }
    val nullIsr =
      new TopicPartitionInfo(0, broker1, List(broker1).asJava, List(broker1).asJava) {
        override def isr(): java.util.List[Node] = null
      }
    val listWithNull = new java.util.ArrayList[Node]()
    val _ = listWithNull.add(broker1)
    val _ = listWithNull.add(null)
    val nullReplicaNode = new TopicPartitionInfo(0, broker1, listWithNull, List(broker1).asJava)

    assert(
      KafkaTopicAdmin.partitionViewEither(topic, nullReplicas, KafkaTopicAdmin.OffsetBounds.empty).isLeft
    )
    assert(KafkaTopicAdmin.partitionViewEither(topic, nullIsr, KafkaTopicAdmin.OffsetBounds.empty).isLeft)
    assert(
      KafkaTopicAdmin.partitionViewEither(topic, nullReplicaNode, KafkaTopicAdmin.OffsetBounds.empty).isLeft
    )
  }
}
