package kui.kafka.admin

import scala.jdk.CollectionConverters.*

import org.apache.kafka.clients.admin as jadmin
import org.apache.kafka.clients.admin.{KuiTestAdminResults, KuiTestSynonyms}
import org.apache.kafka.common.acl.AclOperation
import org.apache.kafka.common.errors.{
  BrokerNotAvailableException,
  InvalidConfigurationException,
  KafkaStorageException
}
import org.apache.kafka.common.{Node, TopicPartition}
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kafka.SkipReason
import kui.kernel.BrokerId
import kui.testkit.KuiSuite

/** Every rule KUI applies at the Kafka boundary, checked one constructor call at a time.
  *
  * These are the assertions that would otherwise need a cluster in a specific state to make: a controller
  * failover, a broker with no rack, a cluster with no authorizer, a disk that has gone offline, a broker too
  * old to report its disk size. The conversions are pure functions precisely so that each of those is a value
  * rather than a fixture.
  */
final class AdminConversionsSuite extends KuiSuite {

  private def node(id: Int, rack: String | Null = null): Node =
    new Node(id, "broker", 9092, rack)

  // ---------------------------------------------------------------- describeCluster

  test("nullControllerIsNone") {
    // Kafka returns `null` for the controller during a KRaft controller failover. That is a normal
    // state of a healthy cluster; the UI renders "electing".
    assertEquals(AdminConversions.controller(null), None)
  }

  test("negativeControllerIdIsNone") {
    // Any negative node id (including Kafka's `-1` sentinel) violates BrokerId's invariant and means no controller.
    assertEquals(AdminConversions.controller(node(-1)), None)
    assertEquals(AdminConversions.controller(node(-2)), None)
    assertEquals(AdminConversions.controller(node(Int.MinValue)), None)
    assertEquals(AdminConversions.controller(node(0)).map(_.id), Some(BrokerId.unsafe(0)))
  }

  test("aRealControllerIsSome") {
    assertEquals(AdminConversions.controller(node(3)).map(_.id), Some(BrokerId.unsafe(3)))
  }

  test("nullBlankAndOversizedClusterIdIsNone") {
    assertEquals(AdminConversions.clusterId(null), None)
    assertEquals(AdminConversions.clusterId(""), None)
    assertEquals(AdminConversions.clusterId("   "), None)
    assertEquals(AdminConversions.clusterId("\t\n "), None)
    assertEquals(AdminConversions.clusterId("a" * 256), None)
    assertEquals(AdminConversions.clusterId("a" * 255).map(_.value), Some("a" * 255))
    assertEquals(AdminConversions.clusterId("abc").map(_.value), Some("abc"))
  }

  test("nullAuthorizedOperationsIsNoneNotAnEmptySet") {
    // `null` means the cluster has no authorizer configured — ACLs are off — which is a different
    // statement from "you are allowed nothing". Collapsing the two would hide every action on a
    // cluster where the user may in fact do everything.
    assertEquals(AdminConversions.authorizedOperations(null), None)
    assertEquals(
      AdminConversions.authorizedOperations(Set.empty[AclOperation].asJava),
      Some(Set.empty[ClusterOperation])
    )
  }

  test("nullRackIsNone") {
    assertEquals(AdminConversions.node(node(1)).rack, None)
    assertEquals(AdminConversions.node(node(1, "")).rack, None)
    assertEquals(AdminConversions.node(node(1, "eu-west-1a")).rack, Some("eu-west-1a"))
  }

  test("unknownAclOperationBecomesUnknown") {
    // A broker newer than KUI can name an operation this enum does not have. That has to be a
    // value: the alternative is a page that fails because the cluster was upgraded.
    assertEquals(AdminConversions.operation(AclOperation.UNKNOWN), ClusterOperation.Unknown)
    assertEquals(AdminConversions.operation(AclOperation.ANY), ClusterOperation.Unknown)
    assertEquals(AdminConversions.operation(AclOperation.ALTER), ClusterOperation.Alter)
    assertEquals(AdminConversions.operation(AclOperation.ALL), ClusterOperation.All)
  }

  property("nodesAreSortedByBrokerId") {
    forAll(Gen.listOf(Gen.chooseNum(0, 100)).map(_.distinct)) { ids =>
      val described = AdminConversions.clusterDescription(
        "cluster",
        null,
        ids.map(node(_)).asJavaCollection,
        null
      )

      assertEquals(described.nodes.map(_.id.value), ids.sorted)
    }
  }

  // ---------------------------------------------------------------- configuration

  private def entry(
      name: String,
      value: String | Null,
      sensitive: Boolean = false,
      source: jadmin.ConfigEntry.ConfigSource = jadmin.ConfigEntry.ConfigSource.DEFAULT_CONFIG,
      docs: String | Null = null,
      synonyms: List[jadmin.ConfigEntry.ConfigSynonym] = Nil
  ): jadmin.ConfigEntry =
    new jadmin.ConfigEntry(
      name,
      value,
      source,
      sensitive,
      false,
      synonyms.asJava,
      jadmin.ConfigEntry.ConfigType.STRING,
      docs
    )

  test("sensitiveValuesAreNoneAndFlagged") {
    // Kafka sends `null` for the value of a sensitive setting. Rendering that as an empty string
    // would show a password field that looks unset, and an operator would conclude it is missing.
    val converted = AdminConversions.configEntry(entry("ssl.key.password", null, sensitive = true))

    assertEquals(converted.value, None)
    assertEquals(converted.isSensitive, true)
  }

  test("sensitiveConfigEntryStripsNonNullValueAndSynonymValues") {
    // Defense in depth: if a Kafka-compatible broker or proxy returns non-null values on a sensitive
    // entry or its synonyms, conversion unconditionally redacts both to `None`.
    val synonyms = List(
      KuiTestSynonyms.synonym(
        "ssl.key.password",
        "kUiS3cr3t-synonym-static",
        jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG
      ),
      KuiTestSynonyms.synonym(
        "ssl.key.password",
        "kUiS3cr3t-synonym-default",
        jadmin.ConfigEntry.ConfigSource.DEFAULT_CONFIG
      )
    )
    val raw = entry(
      name = "ssl.key.password",
      value = "kUiS3cr3t-entry-value",
      sensitive = true,
      source = jadmin.ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG,
      synonyms = synonyms
    )

    val converted = AdminConversions.configEntry(raw)

    assertEquals(converted.isSensitive, true)
    assertEquals(converted.value, None)
    assertEquals(converted.synonyms.map(_.name), List("ssl.key.password", "ssl.key.password"))
    assertEquals(
      converted.synonyms.map(_.source),
      List(ConfigSource.StaticBrokerConfig, ConfigSource.DefaultConfig)
    )
    assertEquals(converted.synonyms.map(_.value), List(None, None))
  }

  test("isSensitiveConfigName matches credential suffixes/exact keys without false positives") {
    val sensitiveNames = List(
      "password",
      "PASSPHRASE",
      "  passwd  ",
      "ssl.key.password",
      "ssl.keystore.password",
      "ssl.truststore.password",
      "sasl.oauthbearer.assertion.private.key.passphrase",
      "sasl.jaas.config",
      "listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config",
      "ssl.keystore.key",
      "listener.name.ssl.ssl.keystore.key",
      "ssl.keystore.certificate.chain",
      "password.encoder.secret",
      "delegation.token.secret.key",
      "delegation.token.master.key",
      "config.providers.vault.param.token",
      "config.providers.vault.param.vault_token",
      "config.providers.vault.param.secret",
      "config.providers.vault.param.client.secret",
      "config.providers.vault.param.client_secret",
      "config.providers.custom.param.password",
      "config.providers.custom.param.apikey",
      "config.providers.custom.param.api.key",
      "config.providers.custom.param.api_key",
      "config.providers.custom.param.api-key",
      "plugin.authorizer.private.key",
      "plugin.authorizer.private_key",
      "plugin.authorizer.private-key",
      "schema.registry.basic.auth.user.info",
      "custom.plugin.credential",
      "custom.plugin.credentials",
      "custom.plugin.authorization"
    )
    sensitiveNames.foreach { name =>
      assert(AdminConversions.isSensitiveConfigName(name), s"expected '$name' to be classified sensitive")
    }

    val nonSensitiveNames = List(
      "",
      "   ",
      "delegation.token.expiry.time.ms",
      "delegation.token.max.lifetime.ms",
      "delegation.token.expiry.check.interval.ms",
      "password.encoder.iterations",
      "password.encoder.cipher.algorithm",
      "password.encoder.key.length",
      "password.encoder.keyfactory.algorithm",
      "sasl.oauthbearer.token.endpoint.url",
      "sasl.oauthbearer.jwks.endpoint.url",
      "sasl.oauthbearer.assertion.private.key.file",
      "ssl.keystore.location",
      "ssl.truststore.location",
      "ssl.endpoint.identification.algorithm",
      "authorizer.class.name",
      "config.providers",
      "config.providers.vault.class",
      "log.retention.ms"
    )
    nonSensitiveNames.foreach { name =>
      assert(!AdminConversions.isSensitiveConfigName(name), s"expected '$name' to remain non-sensitive")
    }
  }

  test(
    "configEntry and synonym redact sensitive-named plugin/config-provider entries even when broker reports isSensitive=false"
  ) {
    val secretValue = "kUiS3cr3t-vault-token-value"
    val synonymSecret = "kUiS3cr3t-synonym-value"
    val raw = entry(
      name = "config.providers.vault.param.token",
      value = secretValue,
      sensitive = false,
      source = jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG,
      synonyms = List(
        KuiTestSynonyms.synonym(
          "config.providers.vault.param.token",
          synonymSecret,
          jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG
        ),
        KuiTestSynonyms.synonym(
          "custom.alias.name",
          synonymSecret,
          jadmin.ConfigEntry.ConfigSource.DEFAULT_CONFIG
        )
      )
    )

    val converted = AdminConversions.configEntry(raw)
    assertEquals(converted.isSensitive, true)
    assertEquals(converted.value, None)
    assertEquals(converted.synonyms.map(_.value), List(None, None))

    // Non-sensitive entry carrying a sensitive-named synonym still redacts that synonym's value.
    val mixed = AdminConversions.configEntry(
      entry(
        name = "custom.plugin.mode",
        value = "enabled",
        sensitive = false,
        synonyms = List(
          KuiTestSynonyms.synonym(
            "custom.plugin.api_key",
            secretValue,
            jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG
          ),
          KuiTestSynonyms.synonym(
            "custom.plugin.mode",
            "enabled",
            jadmin.ConfigEntry.ConfigSource.DEFAULT_CONFIG
          )
        )
      )
    )
    assertEquals(mixed.isSensitive, false)
    assertEquals(mixed.value, Some("enabled"))
    assertEquals(mixed.synonyms.map(_.value), List(None, Some("enabled")))

    // Direct AdminConversions.synonym call also enforces the name check.
    val directSensitiveSyn = AdminConversions.synonym(
      KuiTestSynonyms.synonym(
        "config.providers.aws.param.secret.key",
        secretValue,
        jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG
      )
    )
    assertEquals(directSensitiveSyn.value, None)
  }

  test("ConfigEntry and ConfigSynonym toString never leak sensitive values") {
    val canary = "kUiS3cr3t-tostring-canary"
    val synCanary = "kUiS3cr3t-synonym-canary"

    val flagged = ConfigEntry(
      name = "custom.broker.setting",
      value = Some(canary),
      source = ConfigSource.StaticBrokerConfig,
      isSensitive = true,
      isReadOnly = false,
      isDefault = false,
      documentation = None,
      synonyms =
        List(ConfigSynonym("custom.broker.setting", Some(synCanary), ConfigSource.StaticBrokerConfig))
    )
    assert(!flagged.toString.contains(canary), flagged.toString)
    assert(!flagged.toString.contains(synCanary), flagged.toString)

    val byName = ConfigEntry(
      name = "config.providers.vault.param.password",
      value = Some(canary),
      source = ConfigSource.StaticBrokerConfig,
      isSensitive = false,
      isReadOnly = false,
      isDefault = false,
      documentation = None,
      synonyms = List(ConfigSynonym("alias.setting", Some(synCanary), ConfigSource.StaticBrokerConfig))
    )
    assert(!byName.toString.contains(canary), byName.toString)
    assert(!byName.toString.contains(synCanary), byName.toString)

    val sensitiveSynonym =
      ConfigSynonym("config.providers.vault.param.apikey", Some(synCanary), ConfigSource.StaticBrokerConfig)
    assert(!sensitiveSynonym.toString.contains(synCanary), sensitiveSynonym.toString)

    val plain = ConfigEntry(
      name = "log.retention.ms",
      value = Some("604800000"),
      source = ConfigSource.DefaultConfig,
      isSensitive = false,
      isReadOnly = false,
      isDefault = true,
      documentation = None,
      synonyms = List(ConfigSynonym("log.retention.ms", Some("604800000"), ConfigSource.DefaultConfig))
    )
    assert(plain.toString.contains("604800000"), plain.toString)
  }

  test("sourcesAreMappedTable") {
    val table = List(
      jadmin.ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG -> ConfigSource.DynamicBrokerConfig,
      jadmin.ConfigEntry.ConfigSource.DYNAMIC_DEFAULT_BROKER_CONFIG ->
        ConfigSource.DynamicDefaultBrokerConfig,
      jadmin.ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG -> ConfigSource.DynamicTopicConfig,
      jadmin.ConfigEntry.ConfigSource.DYNAMIC_BROKER_LOGGER_CONFIG ->
        ConfigSource.DynamicBrokerLoggerConfig,
      jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG -> ConfigSource.StaticBrokerConfig,
      jadmin.ConfigEntry.ConfigSource.DEFAULT_CONFIG -> ConfigSource.DefaultConfig,
      jadmin.ConfigEntry.ConfigSource.UNKNOWN -> ConfigSource.Unknown
    )

    table.foreach((raw, expected) => assertEquals(AdminConversions.configSource(raw), expected))
  }

  test("synonymsArePreservedInOrder") {
    val synonyms = List(
      KuiTestSynonyms.synonym("a", "1", jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG),
      KuiTestSynonyms.synonym("b", "2", jadmin.ConfigEntry.ConfigSource.DEFAULT_CONFIG)
    )

    val converted = AdminConversions.configEntry(entry("x", "1", synonyms = synonyms))

    assertEquals(converted.synonyms.map(_.name), List("a", "b"))
    assertEquals(
      converted.synonyms.map(_.source),
      List(ConfigSource.StaticBrokerConfig, ConfigSource.DefaultConfig)
    )
  }

  test("documentationIsNoneRatherThanEmpty") {
    assertEquals(AdminConversions.configEntry(entry("x", "1")).documentation, None)
    assertEquals(AdminConversions.configEntry(entry("x", "1", docs = "")).documentation, None)
    assertEquals(
      AdminConversions.configEntry(entry("x", "1", docs = "what it does")).documentation,
      Some("what it does")
    )
  }

  property("entriesAreSortedByName") {
    forAll(Gen.listOf(Gen.identifier).map(_.distinct)) { names =>
      val config = new jadmin.Config(names.map(entry(_, "v")).asJavaCollection)

      assertEquals(AdminConversions.config(config).map(_.name), names.sorted)
    }
  }

  // ---------------------------------------------------------------- log directories

  private def description(
      error: org.apache.kafka.common.errors.ApiException | Null,
      total: Long,
      usable: Long,
      replicas: Map[TopicPartition, jadmin.ReplicaInfo] = Map.empty
  ): jadmin.LogDirDescription =
    new jadmin.LogDirDescription(error, replicas.asJava, total, usable)

  test("aPerDirectoryErrorIsPreservedAndTheDirectoryIsStillListed") {
    // "This disk is down" is the single most important thing this screen can say, and a directory
    // that vanished from the list says nothing at all.
    val converted = AdminConversions.logDir(
      "/var/lib/kafka/broken",
      description(new KafkaStorageException("offline"), 100L, 50L)
    )

    assertEquals(converted.path, "/var/lib/kafka/broken")
    assert(converted.error.isDefined, "the offline disk lost its error")
    assertEquals(
      converted.error.map(_.message),
      Some(SkipReason.Failed(kui.kernel.error.ErrorCode.InvalidState, "the log directory is offline").message)
    )
  }

  test("aHealthyDirectoryHasNoError") {
    assertEquals(AdminConversions.logDir("/data", description(null, 10L, 5L)).error, None)
  }

  test("aNonSuppressibleDirectoryErrorKeepsNonEmptyRedactedDetail") {
    val brokerDown = AdminConversions.logDir(
      "/var/lib/kafka/unavail",
      description(new BrokerNotAvailableException("secret-broker-host:9092"), 100L, 50L)
    )

    brokerDown.error match {
      case Some(reason @ SkipReason.Failed(code, detail)) =>
        assertEquals(code, kui.kernel.error.ErrorCode.UpstreamUnavailable)
        assert(detail.nonEmpty, "expected non-empty redacted detail")
        assert(!detail.contains("secret-broker-host"), s"raw broker detail leaked: $detail")
        assertEquals(reason.message, s"${code.wire}: $detail")
        assert(!reason.message.endsWith(": "), reason.message)
      case other => fail(s"expected SkipReason.Failed, got $other")
    }

    val invalidCfg = AdminConversions.logDir(
      "/var/lib/kafka/badcfg",
      description(new InvalidConfigurationException("password=hunter2"), 100L, 50L)
    )

    invalidCfg.error match {
      case Some(reason @ SkipReason.Failed(code, detail)) =>
        assertEquals(code, kui.kernel.error.ErrorCode.Validation)
        assert(detail.nonEmpty, "expected non-empty redacted detail")
        assert(!detail.contains("hunter2"), s"sensitive config text leaked: $detail")
        assertEquals(reason.message, s"${code.wire}: $detail")
      case other => fail(s"expected SkipReason.Failed, got $other")
    }
  }

  test("emptyOptionalTotalsAreNoneAndSoAreMinusOneTotals") {
    // Brokers before 3.3 do not report sizes at all; some report the `-1` sentinel instead of an
    // empty optional. A `-1` rendered as a size is a table cell reading "-1 B".
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.empty()), None)
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(-1L)), None)
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(0L)), Some(0L))
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(42L)), Some(42L))
  }

  property("usedByReplicasBytesSumsTheReplicas") {
    forAll(Gen.listOfN(5, Gen.chooseNum(0L, 1000000L))) { sizes =>
      val replicas = sizes.zipWithIndex.map { (size, index) =>
        new TopicPartition("orders", index) -> new jadmin.ReplicaInfo(size, 0L, false)
      }.toMap

      val converted = AdminConversions.logDir("/data", description(null, 0L, 0L, replicas))

      assertEquals(converted.usedByReplicasBytes, sizes.sum)
      assertEquals(converted.replicas.size, replicas.size)
    }
  }

  test("logDirsAreSortedByPath") {
    val dirs = Map(
      "/z" -> description(null, 1L, 1L),
      "/a" -> description(null, 1L, 1L),
      "/m" -> description(null, 1L, 1L)
    )

    assertEquals(AdminConversions.logDirs(dirs.asJava).map(_.path), List("/a", "/m", "/z"))
  }

  property("quorumLagIsFlooredAtZero") {
    // An observer can briefly report an offset ahead of the high watermark it was told about, and a
    // negative lag in a table reads as a bug in KUI rather than as the millisecond of skew it is.
    forAll(Gen.chooseNum(0L, 1000L), Gen.chooseNum(0L, 1000L)) { (watermark, offset) =>
      val voter = QuorumVoter(BrokerId.unsafe(1), offset, None, None)

      assertEquals(voter.lagFrom(watermark), math.max(0L, watermark - offset))
      assert(voter.lagFrom(watermark) >= 0L)
    }
  }

  test("quorumInfo converts valid quorum, drops negative sentinels, and treats null or electing as None") {
    assertEquals(AdminConversions.quorumInfo(null), None)
    assertEquals(AdminConversions.quorumVoter(null), None)

    val electing = KuiTestAdminResults.quorumInfo(
      leaderId = -1,
      leaderEpoch = 3L,
      highWatermark = 42L,
      voters = List(KuiTestAdminResults.replicaState(1, 42L, 1_000L, 1_000L)).asJava,
      observers = Nil.asJava
    )
    assertEquals(AdminConversions.quorumInfo(electing), None)

    val valid = KuiTestAdminResults.quorumInfo(
      leaderId = 1,
      leaderEpoch = 7L,
      highWatermark = 100L,
      voters = List(
        KuiTestAdminResults.replicaState(1, 100L, 1_000L, 1_000L),
        KuiTestAdminResults.replicaState(2, 90L, -1L, -1L),
        KuiTestAdminResults.replicaState(-1, 50L, 500L, 500L)
      ).asJava,
      observers = List(
        KuiTestAdminResults.replicaState(3, 85L, 900L, -1L),
        KuiTestAdminResults.replicaState(-2, 40L, 400L, 400L)
      ).asJava
    )

    assertEquals(
      AdminConversions.quorumInfo(valid),
      Some(
        QuorumInfo(
          leaderId = BrokerId.unsafe(1),
          leaderEpoch = 7L,
          highWatermark = 100L,
          voters = List(
            QuorumVoter(BrokerId.unsafe(1), 100L, Some(1_000L), Some(1_000L)),
            QuorumVoter(BrokerId.unsafe(2), 90L, None, None)
          ),
          observers = List(QuorumVoter(BrokerId.unsafe(3), 85L, Some(900L), None))
        )
      )
    )
  }

  test("groupDescription converts null and non-null member assignments and authorized operations") {
    val p0 = new TopicPartition("orders", 0)
    val p1 = new TopicPartition("orders", 1)
    val assignedMember = new jadmin.MemberDescription(
      "m-2",
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      "client-b",
      "/10.0.0.2",
      new jadmin.MemberAssignment(Set(p1, p0).asJava),
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )
    val unassignedMember = new jadmin.MemberDescription(
      "m-1",
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      "client-a",
      "/10.0.0.1",
      null,
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )
    val raw = new jadmin.ConsumerGroupDescription(
      "orders-group",
      false,
      List(assignedMember, unassignedMember).asJava,
      "range",
      org.apache.kafka.common.GroupType.CLASSIC,
      org.apache.kafka.common.GroupState.STABLE,
      node(1),
      Set(AclOperation.DESCRIBE, AclOperation.READ).asJava,
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )

    val converted = AdminConversions.groupDescription(kui.kernel.GroupId.unsafe("orders-group"), raw)
    assertEquals(converted.members.map(_.memberId), List("m-1", "m-2"))
    assertEquals(converted.members(0).assignment.partitions, Set.empty[kui.kernel.TopicPartition])
    assertEquals(
      converted.members(1).assignment.partitions,
      Set(
        kui.kernel.TopicPartition(kui.kernel.TopicName.unsafe("orders"), kui.kernel.PartitionId.unsafe(0)),
        kui.kernel.TopicPartition(kui.kernel.TopicName.unsafe("orders"), kui.kernel.PartitionId.unsafe(1))
      )
    )
    assertEquals(converted.authorizedOperations, Some(Set(GroupOperation.Describe, GroupOperation.Read)))
  }

  test("groupDescription rejects negative coordinator ids and guards null coordinator host") {
    def describeWithCoordinator(coord: Node | Null): GroupDescription = {
      val raw = new jadmin.ConsumerGroupDescription(
        "orders-group",
        false,
        List.empty[jadmin.MemberDescription].asJava,
        "range",
        org.apache.kafka.common.GroupType.CLASSIC,
        org.apache.kafka.common.GroupState.EMPTY,
        coord,
        null,
        java.util.Optional.empty(),
        java.util.Optional.empty()
      )
      AdminConversions.groupDescription(kui.kernel.GroupId.unsafe("orders-group"), raw)
    }

    assertEquals(describeWithCoordinator(null).coordinator, None)
    assertEquals(describeWithCoordinator(node(-1)).coordinator, None)
    assertEquals(describeWithCoordinator(node(-2)).coordinator, None)
    assertEquals(describeWithCoordinator(node(Int.MinValue)).coordinator, None)
    assertEquals(
      describeWithCoordinator(new Node(0, null, 9092)).coordinator,
      Some(GroupCoordinator(BrokerId.unsafe(0), "", 9092))
    )
  }

  test("nodeOption and clusterDescription filter null collections, null elements, and negative broker ids") {
    assertEquals(AdminConversions.nodeOption(null), None)
    assertEquals(AdminConversions.nodeOption(Node.noNode()), None)
    assertEquals(AdminConversions.nodeOption(node(-2)), None)
    assertEquals(AdminConversions.nodeOption(node(0)).map(_.id), Some(BrokerId.unsafe(0)))

    val withNullCollection = AdminConversions.clusterDescription("cluster", null, null, null)
    assertEquals(withNullCollection.nodes, Nil)

    val rawNodes = new java.util.ArrayList[Node]()
    val _ = rawNodes.add(node(2))
    val _ = rawNodes.add(null)
    val _ = rawNodes.add(Node.noNode())
    val _ = rawNodes.add(node(-3))
    val _ = rawNodes.add(node(0))

    val described = AdminConversions.clusterDescription("cluster", Node.noNode(), rawNodes, null)
    assertEquals(described.controller, None)
    assertEquals(described.nodes.map(_.id.value), List(0, 2))
  }

  test("reportedSize rejects all negative sentinels and null optionals") {
    assertEquals(AdminConversions.reportedSize(null), None)
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.empty()), None)
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(-1L)), None)
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(-2L)), None)
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(Long.MinValue)), None)
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(0L)), Some(0L))
    assertEquals(AdminConversions.reportedSize(java.util.OptionalLong.of(1024L)), Some(1024L))
  }

  test("topicPartitionOption, replicaInfoOption, and logDir reject invalid or null external Kafka metadata") {
    assertEquals(AdminConversions.topicPartitionOption(null), None)
    assertEquals(AdminConversions.topicPartitionOption(new TopicPartition(null, 0)), None)
    assertEquals(AdminConversions.topicPartitionOption(new TopicPartition("", 0)), None)
    assertEquals(AdminConversions.topicPartitionOption(new TopicPartition("..", 0)), None)
    assertEquals(AdminConversions.topicPartitionOption(new TopicPartition("orders", -1)), None)
    assertEquals(
      AdminConversions.topicPartitionOption(new TopicPartition("orders", 0)),
      Some(kui.kernel.TopicPartition(kui.kernel.TopicName.unsafe("orders"), kui.kernel.PartitionId.unsafe(0)))
    )

    val validReplica = new jadmin.ReplicaInfo(128L, 0L, false)
    assertEquals(AdminConversions.replicaInfoOption(null, validReplica), None)
    assertEquals(AdminConversions.replicaInfoOption(new TopicPartition("orders", 0), null), None)
    assertEquals(AdminConversions.replicaInfoOption(new TopicPartition("", 0), validReplica), None)
    assertEquals(AdminConversions.replicaInfoOption(new TopicPartition("orders", -1), validReplica), None)
    assert(AdminConversions.replicaInfoOption(new TopicPartition("orders", 0), validReplica).isDefined)

    val mixedReplicas = new java.util.HashMap[TopicPartition, jadmin.ReplicaInfo]()
    val _ = mixedReplicas.put(new TopicPartition("orders", 0), validReplica)
    val _ = mixedReplicas.put(new TopicPartition("orders", -1), validReplica)
    val _ = mixedReplicas.put(new TopicPartition("..", 0), validReplica)
    val _ = mixedReplicas.put(new TopicPartition("orders", 1), null)
    val _ = mixedReplicas.put(null, validReplica)

    val dir = AdminConversions.logDir(
      "/data",
      new jadmin.LogDirDescription(null, mixedReplicas, -2L, -5L)
    )
    assertEquals(dir.totalBytes, None)
    assertEquals(dir.usableBytes, None)
    assertEquals(dir.replicas.map(r => (r.topic.value, r.partition.value)), List(("orders", 0)))

    val nullReplicasDescription = new jadmin.LogDirDescription(
      null,
      Map.empty[TopicPartition, jadmin.ReplicaInfo].asJava,
      100L,
      50L
    ) {
      override def replicaInfos(): java.util.Map[TopicPartition, jadmin.ReplicaInfo] = null
    }
    val nullReplicasDir = AdminConversions.logDir("/data-null", nullReplicasDescription)
    assertEquals(nullReplicasDir.replicas, Nil)
  }

  test("groupDescription guards null members and filters invalid topic partitions in member assignments") {
    val invalidPartitions = new java.util.HashSet[TopicPartition]()
    val _ = invalidPartitions.add(new TopicPartition("orders", 0))
    val _ = invalidPartitions.add(new TopicPartition("orders", -1))
    val _ = invalidPartitions.add(new TopicPartition("", 1))

    val assignmentWithNullElement = new jadmin.MemberAssignment(Set.empty[TopicPartition].asJava) {
      override def topicPartitions(): java.util.Set[TopicPartition] = {
        val set = new java.util.HashSet[TopicPartition]()
        val _ = set.add(new TopicPartition("orders", 0))
        val _ = set.add(new TopicPartition("orders", -1))
        val _ = set.add(new TopicPartition("", 1))
        val _ = set.add(null)
        set
      }
    }
    val assignmentWithNullSet = new jadmin.MemberAssignment(Set.empty[TopicPartition].asJava) {
      override def topicPartitions(): java.util.Set[TopicPartition] = null
    }

    val memberWithInvalidPartitions = new jadmin.MemberDescription(
      "m-1",
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      "client-a",
      "/10.0.0.1",
      new jadmin.MemberAssignment(invalidPartitions),
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )
    val memberWithNullElement = new jadmin.MemberDescription(
      "m-2",
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      "client-b",
      "/10.0.0.2",
      assignmentWithNullElement,
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )
    val memberWithNullTopicPartitions = new jadmin.MemberDescription(
      "m-3",
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      "client-c",
      "/10.0.0.3",
      assignmentWithNullSet,
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )

    val membersList = new java.util.ArrayList[jadmin.MemberDescription]()
    val _ = membersList.add(memberWithInvalidPartitions)
    val _ = membersList.add(null)
    val _ = membersList.add(memberWithNullElement)
    val _ = membersList.add(memberWithNullTopicPartitions)

    val raw = new jadmin.ConsumerGroupDescription(
      "orders-group",
      false,
      List.empty[jadmin.MemberDescription].asJava,
      "range",
      org.apache.kafka.common.GroupType.CLASSIC,
      org.apache.kafka.common.GroupState.STABLE,
      node(1),
      null,
      java.util.Optional.empty(),
      java.util.Optional.empty()
    ) {
      override def members(): java.util.Collection[jadmin.MemberDescription] = membersList
    }

    val converted = AdminConversions.groupDescription(kui.kernel.GroupId.unsafe("orders-group"), raw)
    assertEquals(converted.members.map(_.memberId), List("m-1", "m-2", "m-3"))
    val expectedP0 =
      Set(kui.kernel.TopicPartition(kui.kernel.TopicName.unsafe("orders"), kui.kernel.PartitionId.unsafe(0)))
    assertEquals(converted.members(0).assignment.partitions, expectedP0)
    assertEquals(converted.members(1).assignment.partitions, expectedP0)
    assertEquals(converted.members(2).assignment.partitions, Set.empty[kui.kernel.TopicPartition])

    val withNullMembers = new jadmin.ConsumerGroupDescription(
      "orders-group",
      false,
      List.empty[jadmin.MemberDescription].asJava,
      "range",
      org.apache.kafka.common.GroupType.CLASSIC,
      org.apache.kafka.common.GroupState.EMPTY,
      null,
      null,
      java.util.Optional.empty(),
      java.util.Optional.empty()
    ) {
      override def members(): java.util.Collection[jadmin.MemberDescription] = null
    }
    assertEquals(
      AdminConversions.groupDescription(kui.kernel.GroupId.unsafe("orders-group"), withNullMembers).members,
      Nil
    )
  }
}
