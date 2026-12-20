package kui.testkit

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import org.scalacheck.rng.Seed

import kui.kernel.*
import kui.kernel.cluster.*

/** That the generators generate what they claim.
  *
  * A generator nobody checks is a silent source of false confidence: if `validTopicName` produced something
  * Kafka would reject, every property built on it would be testing the wrong thing, and they would all still
  * be green.
  */
final class GeneratorsSuite extends KuiSuite {

  import Generators.given

  property("every generated cluster id and service id is one the kernel accepts") {
    forAll(Generators.validSlug) { raw =>
      assert(raw.nonEmpty && raw.length <= 64, raw)
      assert(ClusterId.from(raw).isRight, raw)
      assert(ServiceId.from(raw).isRight, raw)
    }
  }

  test(
    "validSlug covers the full [1, 64] length domain including 1-char, 33..63-char, and 64-char boundaries"
  ) {
    val samples = (1 to 400).toList.flatMap { i =>
      Generators.validSlug.apply(Gen.Parameters.default, Seed(i.toLong))
    }

    assert(samples.exists(_.length == 1), "validSlug never generated a 1-char slug")
    assert(samples.exists(_.length == 2), "validSlug never generated a 2-char slug")
    assert(
      samples.exists(s => s.length >= 33 && s.length <= 63),
      "validSlug never generated a 33..63-char slug"
    )
    assert(samples.exists(_.length == 64), "validSlug never generated a 64-char slug")
    samples.foreach { raw =>
      assert(ClusterId.from(raw).isRight, raw)
    }
  }

  property("every generated topic name is one the kernel accepts") {
    forAll(Generators.validTopicName)(raw => assert(TopicName.from(raw).isRight, raw))
  }

  property("every generated correlation id is one the kernel accepts") {
    forAll(Generators.validCorrelationId)(raw => assert(CorrelationId.from(raw).isRight, raw))
  }

  property("every generated host is one the kernel accepts") {
    forAll(Generators.validHost)(raw => assert(Host.from(raw).isRight, raw))
  }

  property("every generated bounded name is one the kernel accepts") {
    forAll(Generators.validBoundedName)(raw => assert(Subject.from(raw).isRight, raw))
  }

  property("every generated bounded name is also a group id, whose bound is the wider protocol one") {
    forAll(Generators.validBoundedName)(raw => assert(GroupId.from(raw).isRight, raw))
  }

  property("every invalid cluster id is one the kernel refuses") {
    forAll(Generators.invalidClusterId)(raw => assert(ClusterId.from(raw).isLeft, raw))
  }

  property("every invalid topic name is one the kernel refuses") {
    forAll(Generators.invalidTopicName)(raw => assert(TopicName.from(raw).isLeft, raw))
  }

  property("every invalid bounded name is one the kernel refuses") {
    // `Subject` rather than `GroupId`: a group id is bounded by Kafka's protocol, not by 255 characters,
    // so the 256-character name this generator produces is a perfectly good group id.
    forAll(Generators.invalidBoundedName)(raw => assert(Subject.from(raw).isLeft, raw))
  }

  property("every invalid correlation id is one the kernel refuses") {
    forAll(Generators.invalidCorrelationId)(raw => assert(CorrelationId.from(raw).isLeft, raw))
  }

  property("every invalid page size is one the kernel refuses") {
    forAll(Generators.invalidPageSize)(raw => assert(PageSize.from(raw).isLeft, raw.toString))
  }

  property("every invalid port is one the kernel refuses") {
    forAll(Generators.invalidPort)(raw => assert(Port.from(raw).isLeft, raw.toString))
  }

  property("every invalid host is one the kernel refuses") {
    forAll(Generators.invalidHost)(raw => assert(Host.from(raw).isLeft, raw))
  }

  property("arbitrary identifiers are always valid values of their type") {
    forAll {
      (
          cluster: ClusterId,
          service: ServiceId,
          kafkaCluster: KafkaClusterId,
          topic: TopicName,
          group: GroupId,
          subject: Subject
      ) =>
        assert(ClusterId.from(cluster.value).isRight)
        assert(ServiceId.from(service.value).isRight)
        assert(KafkaClusterId.from(kafkaCluster.value).isRight)
        assert(TopicName.from(topic.value).isRight)
        assert(GroupId.from(group.value).isRight)
        assert(Subject.from(subject.value).isRight)
    }
  }

  property("remaining arbitrary identifiers and numeric ids are always valid") {
    forAll {
      (
          connect: ConnectName,
          connector: ConnectorName,
          user: UserName,
          role: RoleName,
          correlation: CorrelationId,
          host: Host
      ) =>
        assert(ConnectName.from(connect.value).isRight)
        assert(ConnectorName.from(connector.value).isRight)
        assert(UserName.from(user.value).isRight)
        assert(RoleName.from(role.value).isRight)
        assert(CorrelationId.from(correlation.value).isRight)
        assert(Host.from(host.value).isRight)
    }
  }

  property("arbitrary numeric and composite identifiers are valid") {
    forAll {
      (
          tp: TopicPartition,
          replica: TopicPartitionReplica,
          schemaId: SchemaId,
          taskId: TaskId,
          offset: Offset
      ) =>
        assert(TopicName.from(tp.topic.value).isRight)
        assert(PartitionId.from(tp.partition.value).isRight)
        assert(BrokerId.from(replica.broker.value).isRight)
        assert(SchemaId.from(schemaId.value).isRight)
        assert(TaskId.from(taskId.value).isRight)
        assert(Offset.from(offset.value).isRight)
    }
  }

  property("an arbitrary offset range is never inverted") {
    forAll { (range: OffsetRange) =>
      assert(range.size >= 0L)
      assert(OffsetRange.from(range.from, range.until).isRight)
    }
  }

  property("an arbitrary page's metadata agrees with its contents") {
    forAll { (page: Page[Int], order: SortOrder, token: PageToken) =>
      assertEquals(page.totalItems, Some(page.items.size.toLong))
      assert(page.items.sizeIs <= page.pageSize)
      assert(page.page >= 1)
      assert(order == SortOrder.Asc || order == SortOrder.Desc)
      assert(PageToken.from(token.value).isRight)
    }
  }

  property("an arbitrary page request is inside the bounds ADR-026 fixes") {
    forAll { (request: PageRequest) =>
      assert(PageSize.from(request.pageSize.value).isRight)
      assert(request.page.value >= 1)
    }
  }

  property("arbitrary value objects are valid") {
    forAll { (port: Port, size: ByteSize, positive: PositiveInt) =>
      assert(Port.from(port.value).isRight)
      assert(ByteSize.from(size.value).isRight)
      assert(PositiveInt.from(positive.value).isRight)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // ClusterGenerators invariants
  // -----------------------------------------------------------------------------------------------

  property("ClusterGenerators.genBootstrapServers produces valid, duplicate-free bootstrap lists") {
    forAll(ClusterGenerators.genBootstrapServers) { bootstrap =>
      assert(BootstrapServers.from(bootstrap.value).isRight, bootstrap.value)
      val entries = bootstrap.value.split(",").toList
      assert(entries.nonEmpty)
      assertEquals(entries.distinct, entries)
    }
  }

  property("ClusterGenerators.genAwkwardSecretString always carries the marker and no line breaks") {
    forAll(ClusterGenerators.genAwkwardSecretString) { secret =>
      assert(secret.startsWith(ClusterGenerators.SecretMarker), secret)
      assert(secret.length > ClusterGenerators.SecretMarker.length, secret)
      assert(!secret.contains('\n') && !secret.contains('\r'), secret)
    }
  }

  property("ClusterGenerators.genClusterConnection satisfies tuning and secret-extraction invariants") {
    forAll(ClusterGenerators.genClusterConnection) { connection =>
      assert(ClusterId.from(connection.id.value).isRight, connection.id.value)
      assert(BootstrapServers.from(connection.bootstrapServers.value).isRight)
      assert(connection.admin.apiTimeout >= connection.admin.requestTimeout)
      assert(connection.admin.topicChunkSize > 0)
      assert(connection.admin.partitionChunkSize > 0)
      assert(connection.admin.groupChunkSize > 0)
      assert(connection.admin.parallelism > 0)

      val secrets = ClusterGenerators.secretsOf(connection)
      secrets.foreach { secret =>
        assert(secret.startsWith(ClusterGenerators.SecretMarker), secret)
      }

      val sensitiveOverrideValues = connection.overrides.keys.toList.flatMap { key =>
        connection.overrides.get(key).collect { case PropertyValue.Sensitive(s) => s.value }
      }
      sensitiveOverrideValues.foreach { value =>
        assert(secrets.contains(value), s"secretsOf missed sensitive override $value")
      }
    }
  }

  property("ClusterGenerators.genClusterSecurity never attaches TLS config to SASL_PLAINTEXT") {
    forAll(ClusterGenerators.genClusterSecurity) {
      case ClusterSecurity.Sasl(SaslProtocol.SaslPlaintext, _, tls) =>
        assertEquals(tls, None)
      case ClusterSecurity.Plaintext | ClusterSecurity.Ssl(_) |
          ClusterSecurity.Sasl(SaslProtocol.SaslSsl, _, _) =>
        ()
    }
  }

  test(
    "ClusterGenerators.secretsOfSecurity extracts structurally present TLS secrets even on SASL_PLAINTEXT"
  ) {
    val trustInline = s"${ClusterGenerators.SecretMarker}-trust-inline"
    val trustPassword = s"${ClusterGenerators.SecretMarker}-trust-pw"
    val keyInline = s"${ClusterGenerators.SecretMarker}-key-inline"
    val keyPassword = s"${ClusterGenerators.SecretMarker}-key-pw"
    val keyKeyPassword = s"${ClusterGenerators.SecretMarker}-key-key-pw"
    val saslPassword = s"${ClusterGenerators.SecretMarker}-sasl-pw"

    val manual = ClusterSecurity.Sasl(
      protocol = SaslProtocol.SaslPlaintext,
      mechanism = SaslMechanism.Plain("alice", Secret(saslPassword)),
      tls = Some(
        TlsConfig(
          truststore = Some(
            TrustStoreRef(
              StoreSource.Inline(Secret(trustInline)),
              Some(Secret(trustPassword)),
              StoreType.Pkcs12
            )
          ),
          keystore = Some(
            KeyStoreRef(
              StoreSource.Inline(Secret(keyInline)),
              Some(Secret(keyPassword)),
              Some(Secret(keyKeyPassword)),
              StoreType.Jks
            )
          ),
          verifyHostname = true,
          enabledProtocols = None,
          cipherSuites = None
        )
      )
    )

    val extracted = ClusterGenerators.secretsOfSecurity(manual)
    assertEquals(
      extracted.toSet,
      Set(trustInline, trustPassword, keyInline, keyPassword, keyKeyPassword, saslPassword)
    )
  }
}
