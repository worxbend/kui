package kui.cluster.api

import scala.concurrent.duration.*

import io.circe.syntax.*
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.cluster.application.{BrokerListRow, SnapshotFreshness}
import kui.cluster.contract.dto.ClusterProfileDto
import kui.cluster.domain.{
  ClusterProfile,
  ConfigEntry,
  ConfigSource,
  ConfigSynonym,
  ControllerMode,
  ControllerUptime,
  LogDirError,
  ProfileOrigin,
  ProfileVersion,
  QuorumInfo,
  ReplicaState
}
import kui.contracts.cluster.ClusterSummaryDto
import kui.kernel.cluster.*
import kui.kernel.{BrokerId, ClusterId, Secret}

/** That the mapping tells the truth about a cluster, and never tells anyone a credential.
  *
  * The redaction assertions here are the third layer of R-12: the wire types cannot hold a secret
  * (CLAPI-001), the profile endpoint does not publish one (CLAPI-003), and this is where a *live* profile
  * with real credentials in it becomes a response body.
  */
final class ClusterMappingSuite extends ScalaCheckSuite {

  private val profile = ClusterFixtures.profile()

  test("securityDescribesTheShapeAndNeverTheCredential") {
    val dto = ClusterMapping.security(profile.security)

    assertEquals(dto.protocol, "SASL_SSL")
    assertEquals(dto.mechanism, Some("SCRAM-SHA-512"))
    assertEquals(dto.truststoreConfigured, true)
    assertEquals(dto.keystoreConfigured, true)
    assert(!dto.asJson.noSpaces.contains(ClusterFixtures.Canary), dto.asJson.noSpaces)
  }

  property("noProfileProducesASecurityDtoContainingItsSecrets") {
    val secrets = Gen.oneOf("hunter2", ClusterFixtures.Canary, "s3cr3t", "-----BEGIN CERTIFICATE-----")

    forAll(secrets) { secret =>
      val mechanisms = List(
        SaslMechanism.Plain(secret, Secret(secret)),
        SaslMechanism.ScramSha256(secret, Secret(secret)),
        SaslMechanism.OAuthBearer("https://token", secret, Secret(secret), None)
      )

      mechanisms.foreach { mechanism =>
        val security = ClusterSecurity.Sasl(SaslProtocol.SaslSsl, mechanism, Some(TlsConfig.default))
        val rendered = ClusterMapping.security(security).asJson.noSpaces

        assert(!rendered.contains(secret), rendered)
      }
    }
  }

  test("aProfileBecomesARowWithoutItsCredentials, and with the address an operator needs") {
    val row = ClusterMapping.row(profile, None, SnapshotFreshness.Loading, ClusterFixtures.At)
    val rendered = row.asJson.noSpaces

    assertEquals(row.bootstrapServers, "broker-1.example.com:9093")
    assert(!rendered.contains(ClusterFixtures.Canary), rendered)
    // The override map's *keys* are not on a row at all - only the profile endpoint publishes those.
    assert(!rendered.contains("ssl.truststore.password"), rendered)
  }

  test("theProfileDtoPublishesEverythingAKafkaClientIsBuiltFrom") {
    // The one mapping in this service that does not redact (ADR-046). It is legitimate because the only
    // route that uses it is on `/internal/v1`; `SecretLeakSuite` is what turns that from a claim into a
    // fact, by walking every declared endpoint.
    val dto = ClusterMapping.profile(profile, ClusterFixtures.At)
    val rendered = dto.asJson.noSpaces

    assertEquals(dto.version, 7L)
    assertEquals(dto.properties.keys, Set("ssl.truststore.password"))
    assert(rendered.contains(ClusterFixtures.Canary), rendered)

    // And the round trip a consumer actually performs: the connection it rebuilds is the one the
    // cluster service holds, field for field.
    val decoded = dto.asJson.as[ClusterProfileDto].fold(failure => fail(failure.message), identity)
    assertEquals(ClusterProfileDto.connectionOf(decoded), profile.connection)
  }

  test("redactedProfileReplacesEverySecretAndSensitivePropertyWhileKeepingWireShape") {
    val withAllSecrets = ClusterProfile
      .from(
        id = ClusterId.unsafe("prod-eu"),
        displayName = "Production EU",
        bootstrap = BootstrapServers.unsafe("broker-1.example.com:9093"),
        security = ClusterSecurity.Sasl(
          SaslProtocol.SaslSsl,
          SaslMechanism.ScramSha512("kui-service", Secret(ClusterFixtures.Canary)),
          Some(
            TlsConfig(
              truststore = Some(
                TrustStoreRef(
                  StoreSource.Inline(Secret(ClusterFixtures.Canary)),
                  Some(Secret(ClusterFixtures.Canary)),
                  StoreType.Jks
                )
              ),
              keystore = Some(
                KeyStoreRef(
                  StoreSource.Inline(Secret(ClusterFixtures.Canary)),
                  Some(Secret(ClusterFixtures.Canary)),
                  Some(Secret(ClusterFixtures.Canary)),
                  StoreType.Pkcs12
                )
              ),
              verifyHostname = true,
              enabledProtocols = Some(List("TLSv1.3")),
              cipherSuites = None
            )
          )
        ),
        properties = ClientProperties.fromMap(
          Map(
            "ssl.endpoint.identification.algorithm" -> PropertyValue.Plain("https"),
            "ssl.truststore.password" -> PropertyValue.Sensitive(Secret(ClusterFixtures.Canary)),
            "custom.token" -> PropertyValue.Plain(ClusterFixtures.Canary),
            " ssl.key.password " -> PropertyValue.Plain(ClusterFixtures.Canary)
          )
        ),
        admin = AdminTuning.default,
        readOnly = false,
        colour = None,
        version = ProfileVersion.unsafe(7L),
        origin = ProfileOrigin.Stored
      )
      .fold(error => fail(error.message), identity)

    val dto = ClusterMapping.redactedProfile(withAllSecrets, ClusterFixtures.At)
    val rendered = dto.asJson.noSpaces

    assert(!rendered.contains(ClusterFixtures.Canary), rendered)
    assertEquals(dto.id, withAllSecrets.id)
    assertEquals(dto.name, withAllSecrets.label)
    assertEquals(dto.version, 7L)
    assertEquals(dto.bootstrapServers, withAllSecrets.bootstrap)
    assertEquals(dto.properties.unsafeValues("ssl.endpoint.identification.algorithm"), "https")
    assertEquals(dto.properties.unsafeValues("ssl.truststore.password"), PropertyValue.RedactedMarker)
    assertEquals(dto.properties.unsafeValues("custom.token"), PropertyValue.RedactedMarker)
    assertEquals(dto.properties.unsafeValues(" ssl.key.password "), PropertyValue.RedactedMarker)
    dto.security match {
      case ClusterSecurity.Sasl(
            SaslProtocol.SaslSsl,
            SaslMechanism.ScramSha512("kui-service", pw),
            Some(tls)
          ) =>
        assertEquals(pw.value, PropertyValue.RedactedMarker)
        assertEquals(
          tls.truststore.map(_.source),
          Some(StoreSource.Inline(Secret(PropertyValue.RedactedMarker)))
        )
        assertEquals(tls.truststore.flatMap(_.password.map(_.value)), Some(PropertyValue.RedactedMarker))
        assertEquals(
          tls.keystore.map(_.source),
          Some(StoreSource.Inline(Secret(PropertyValue.RedactedMarker)))
        )
        assertEquals(tls.keystore.flatMap(_.password.map(_.value)), Some(PropertyValue.RedactedMarker))
        assertEquals(tls.keystore.flatMap(_.keyPassword.map(_.value)), Some(PropertyValue.RedactedMarker))
      case other => fail(s"unexpected redacted security: $other")
    }
  }

  test("redactedProfileRedactsEveryCredentialBearingSaslMechanismAndPreservesNonSecretOnes") {
    val oauth = ClusterProfile
      .from(
        id = ClusterId.unsafe("oauth"),
        displayName = "OAuth",
        bootstrap = BootstrapServers.unsafe("broker-1.example.com:9093"),
        security = ClusterSecurity.Sasl(
          SaslProtocol.SaslSsl,
          SaslMechanism
            .OAuthBearer("https://issuer/token", "kui-client", Secret(ClusterFixtures.Canary), None),
          None
        ),
        properties = ClientProperties.empty,
        admin = AdminTuning.default,
        readOnly = false,
        colour = None,
        version = ProfileVersion.unsafe(1L),
        origin = ProfileOrigin.Stored
      )
      .fold(error => fail(error.message), identity)

    val redactedOauth = ClusterMapping.redactedProfile(oauth, ClusterFixtures.At)
    assert(!redactedOauth.asJson.noSpaces.contains(ClusterFixtures.Canary))
    assertEquals(
      redactedOauth.security,
      ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.OAuthBearer(
          "https://issuer/token",
          "kui-client",
          Secret(PropertyValue.RedactedMarker),
          None
        ),
        None
      )
    )

    val sslPath = ClusterProfile
      .from(
        id = ClusterId.unsafe("ssl-path"),
        displayName = "SSL Path",
        bootstrap = BootstrapServers.unsafe("broker-1.example.com:9093"),
        security = ClusterSecurity.Ssl(
          TlsConfig(
            truststore = Some(
              TrustStoreRef(
                StoreSource.FromPath("/etc/kui/truststore.p12"),
                Some(Secret(ClusterFixtures.Canary)),
                StoreType.Pkcs12
              )
            ),
            keystore = None,
            verifyHostname = true,
            enabledProtocols = None,
            cipherSuites = None
          )
        ),
        properties = ClientProperties.empty,
        admin = AdminTuning.default,
        readOnly = false,
        colour = None,
        version = ProfileVersion.unsafe(1L),
        origin = ProfileOrigin.Stored
      )
      .fold(error => fail(error.message), identity)

    val redactedSsl = ClusterMapping.redactedProfile(sslPath, ClusterFixtures.At)
    assert(!redactedSsl.asJson.noSpaces.contains(ClusterFixtures.Canary))
    assertEquals(
      redactedSsl.security.tlsConfig.flatMap(_.truststore.map(_.source)),
      Some(StoreSource.FromPath("/etc/kui/truststore.p12"))
    )
    assertEquals(
      redactedSsl.security.tlsConfig.flatMap(_.truststore.flatMap(_.password.map(_.value))),
      Some(PropertyValue.RedactedMarker)
    )
  }

  test("aStaticallyConfiguredClusterCarriesNoStoreVersionRatherThanAZeroOne") {
    // `version` is an optimistic-concurrency token: a write sends it back and the store refuses if the
    // record has moved. A statically configured cluster was never written, so there is no version for a
    // write to replace, and sending one would ask the store to *create* a cluster that is already on the
    // screen. The mapping's own comment says exactly this and nothing asserted it.
    val static = ClusterMapping.row(profile, None, SnapshotFreshness.Loading, ClusterFixtures.At)

    assertEquals(static.version, None)
    assertEquals(static.origin, "static")
  }

  test("aStoredClusterCarriesTheVersionAWriteHasToSendBack") {
    val stored = ClusterMapping.row(
      ClusterFixtures.profile(origin = ProfileOrigin.Stored),
      None,
      SnapshotFreshness.Loading,
      ClusterFixtures.At
    )

    assertEquals(stored.version, Some(7L))
  }

  test("aLogDirectorysReplicasArriveBiggestFirst") {
    // The list the browser truncates. Sorting is done here so that every client gets the same order, and
    // truncating an unsorted list drops exactly the large partitions the operator opened the page to find.
    val dir = ClusterMapping.logDir(BrokerId.unsafe(1), ClusterFixtures.logDirOfSizes)

    assertEquals(dir.replicas.map(_.sizeBytes), List(9_000L, 4_000L, 4_000L, 1_000L))
    // Ties break by topic then partition, so two replicas of the same size still have one order.
    assertEquals(
      dir.replicas.map(replica => (replica.topic, replica.partition)).take(3),
      List(("orders", 1), ("audit", 0), ("orders", 0))
    )
    assertEquals(dir.topicCount, 3)
    assertEquals(dir.partitionCount, 4)
  }

  test("logDirHandlesEmptyReplicasAndExtremeSizesWithoutOverflow") {
    val empty = kui.cluster.domain.LogDir
      .from(kui.cluster.domain.LogDirPath.unsafe("/mnt/empty"), None, Some(100L), Some(100L), Nil)
      .fold(error => fail(error.message), identity)
    val emptyDto = ClusterMapping.logDir(BrokerId.unsafe(1), empty)
    assertEquals(emptyDto.topicCount, 0)
    assertEquals(emptyDto.partitionCount, 0)
    assertEquals(emptyDto.replicas, Nil)

    val big = kui.cluster.domain.ReplicaInfo(
      kui.kernel.TopicPartition(kui.kernel.TopicName.unsafe("b"), kui.kernel.PartitionId.unsafe(0)),
      sizeBytes = Long.MaxValue,
      offsetLag = 0L,
      isFuture = false
    )
    val zero = kui.cluster.domain.ReplicaInfo(
      kui.kernel.TopicPartition(kui.kernel.TopicName.unsafe("a"), kui.kernel.PartitionId.unsafe(0)),
      sizeBytes = 0L,
      offsetLag = 0L,
      isFuture = false
    )
    val extreme = kui.cluster.domain.LogDir
      .from(kui.cluster.domain.LogDirPath.unsafe("/mnt/big"), None, None, None, List(zero, big))
      .fold(error => fail(error.message), identity)
    val extremeDto = ClusterMapping.logDir(BrokerId.unsafe(1), extreme)
    assertEquals(extremeDto.replicas.map(_.sizeBytes), List(Long.MaxValue, 0L))
    assertEquals(extremeDto.topicCount, 2)
    assertEquals(extremeDto.partitionCount, 2)
  }

  test("aSummaryReportsWhatKafkaSaidAndNothingItDidNot") {
    val summary = ClusterMapping.summary(ClusterFixtures.topology(), ClusterFixtures.At)

    assertEquals(summary.brokerCount, 1)
    assertEquals(summary.controllerKind, ClusterSummaryDto.KRaft)
    assertEquals(summary.controllerId.map(_.value), Some(1))
    // The release number, not the broker's own words. The words for the feature-level source are
    // `level 30`, which is not a thing any version cell should show; the raw string stays on the domain
    // value for the detail panel.
    assertEquals(summary.version, Some("4.0"))
    assertEquals(summary.features, List("log-dirs"))
    // The three numbers M1 cannot produce. `None` renders as an em dash; a 0 would read as a fact.
    assertEquals(summary.onlinePartitionCount, None)
    assertEquals(summary.offlinePartitionCount, None)
    assertEquals(summary.underReplicatedPartitionCount, None)
  }

  test("aBrokerReportsTheReplicasItHoldsAndClaimsNothingAboutWhichAreInSync") {
    // The case every other test in this repository misses, because every other one describes a healthy
    // cluster where the total replica count and the in-sync count are the same number.
    //
    // Here they differ: the broker holds 147 replicas and only 96 of them are caught up, which is what a
    // three-broker cluster with one broker stopped looks like from a survivor. Until 2026-09-04 the wire
    // field was called `inSyncReplicaCount` and was filled from `row.replicas` - this same 147 - so the
    // response said "147 replicas in sync" at the exact moment 51 of them were not, and kept saying it for
    // as long as the outage lasted.
    //
    // Nothing in `describeCluster` or `describeLogDirs` carries the ISR: a log directory lists the replicas
    // stored on this disk, in sync or not (`research/kafka/admin-capabilities.md`). The topic sweep does
    // know, and its answer is published as a *cluster* count rather than folded into this per-broker one.
    // So the assertion is in two halves - the number is the total, and no field on the wire offers an
    // in-sync count for anyone to read the total as.
    val hosted = 147
    val actuallyInSync = 96
    assertNotEquals(hosted, actuallyInSync)

    val row = BrokerListRow(
      broker = ClusterFixtures.broker(1),
      isController = true,
      partitions = Some(hosted),
      leaders = Some(50),
      replicas = Some(hosted),
      skewPercent = Some(0.0d),
      leaderSkewPercent = Some(0.0d),
      totalBytes = None,
      usableBytes = None,
      usedByKafkaBytes = Some(1024L),
      offlineDirCount = 0
    )

    val dto = ClusterMapping.broker(row)
    assertEquals(dto.replicaCount, Some(hosted))

    val rendered = dto.asJson.noSpaces
    assert(rendered.contains(""""replicaCount":147"""), rendered)
    assert(!rendered.toLowerCase.contains("insync"), rendered)

    // Where under-replication *is* honestly reported: the cluster summary, from a count Kafka gives us.
    val topology = ClusterFixtures.topology()
    val summary = ClusterMapping.summary(
      topology.copy(census = Some(ClusterFixtures.census(online = 200, underReplicated = 51))),
      ClusterFixtures.At
    )
    assertEquals(summary.underReplicatedPartitionCount, Some(hosted - actuallyInSync))
  }

  test("aControllerWindowThatIsNotFullSendsANullPercentageAndItsLengthAnyway") {
    // The state a browser meets most often — a KUI that restarted this morning — and the one where a
    // literal in the client would be wrong: `null` with `windowSeconds` present is what lets the card say
    // "collecting, 41m of 6h" instead of drawing an empty ring or, worse, a zero.
    val collecting = ControllerUptime(window = 6.hours, coverage = 41.minutes, percent = None)
    val summary = ClusterMapping.summary(
      ClusterFixtures.topology().copy(controllerUptime = Some(collecting)),
      ClusterFixtures.At
    )

    assertEquals(summary.controllerUptime.flatMap(_.percent), None)
    assertEquals(summary.controllerUptime.map(_.windowSeconds), Some(21600L))
    assertEquals(summary.controllerUptime.map(_.coverageSeconds), Some(2460L))

    val rendered = summary.asJson.noSpaces
    assert(rendered.contains(""""percent":null"""), rendered)
    assert(rendered.contains(""""windowSeconds":21600"""), rendered)
  }

  test("aClusterKeepingNoWindowAtAllSendsNoUptimeObjectRatherThanAnEmptyOne") {
    // Absent and "collecting" are different claims and a client renders them differently, so the mapping
    // must not manufacture an object for a window nobody is keeping.
    val summary = ClusterMapping.summary(ClusterFixtures.topology(), ClusterFixtures.At)

    assertEquals(summary.controllerUptime, None)
    assert(summary.asJson.noSpaces.contains(""""controllerUptime":null"""), summary.asJson.noSpaces)
  }

  test("controllerKindIsTheWireWordAndNotTheEnumName") {
    assertEquals(ClusterMapping.controllerKind(ControllerMode.KRaft), "kraft")
    assertEquals(ClusterMapping.controllerKind(ControllerMode.ZooKeeper), "zookeeper")
    assertEquals(ClusterMapping.controllerKind(ControllerMode.Unknown), "unknown")
  }

  test("anOfflineLogDirectoryCarriesItsOwnErrorRatherThanDisappearing") {
    // A broker with one failed disk and three good ones is a good answer with a warning in it. Dropping
    // the directory would hide exactly the fact the operator opened the page to find.
    val dir = ClusterMapping.logDir(
      kui.kernel.BrokerId.unsafe(1),
      ClusterFixtures.logDir("/mnt/broken", Some(LogDirError.Offline))
    )

    assertEquals(dir.path, "/mnt/broken")
    assertEquals(dir.error, Some(LogDirError.Offline.describe))
    assertEquals(dir.partitionCount, 1)
    assertEquals(dir.topicCount, 1)
  }

  test("skewPercentIsHandComputableAndRoundsToTwoDecimals") {
    assertEquals(ClusterMapping.skewPercent(3, 2.0d), Some(50.0d))
    assertEquals(ClusterMapping.skewPercent(1, 2.0d), Some(-50.0d))
    assertEquals(ClusterMapping.skewPercent(2, 2.0d), Some(0.0d))
    assertEquals(ClusterMapping.skewPercent(1, 3.0d), Some(-66.67d))
  }

  test("skewPercentIsNoneWhenThereIsNoMeanToDivergeFrom") {
    // Not 0.0: "perfectly balanced" and "there is nothing to measure" are different statements, and a
    // cluster with no partitions must render an em dash rather than claim balance.
    assertEquals(ClusterMapping.skewPercent(0, 0.0d), None)
    assertEquals(ClusterMapping.skewPercent(0, -0.0d), None)
    assertEquals(ClusterMapping.skewPercent(5, -1.0d), None)
    assertEquals(ClusterMapping.skewPercent(5, Double.NaN), None)
    assertEquals(ClusterMapping.skewPercent(5, Double.PositiveInfinity), None)
    assertEquals(ClusterMapping.skewPercent(5, Double.NegativeInfinity), None)
    assertEquals(ClusterMapping.skewPercent(1, Double.MinPositiveValue), None)
  }

  test("configEntryDefensivelyOmitsValueWhenSensitive") {
    val unsanitized = ConfigEntry(
      name = "ssl.keystore.password",
      value = Some(ClusterFixtures.Canary),
      source = ConfigSource.StaticBroker,
      isSensitive = true,
      isReadOnly = true,
      isDefault = false,
      documentation = Some("Keystore password"),
      synonyms =
        List(ConfigSynonym("ssl.keystore.password", Some(ClusterFixtures.Canary), ConfigSource.StaticBroker))
    )

    val dto = ClusterMapping.configEntry(unsanitized)
    assertEquals(dto.value, None)
    assert(dto.isSensitive)
    assert(!dto.asJson.noSpaces.contains(ClusterFixtures.Canary), dto.asJson.noSpaces)
  }

  property("skewPercentNeverProducesANonFiniteNumber") {
    forAll(Gen.choose(0, 100000), Gen.choose(0.0d, 100000.0d)) { (value, mean) =>
      ClusterMapping.skewPercent(value, mean).foreach(skew => assert(skew.isFinite, s"$value / $mean"))
    }
  }

  test("everyQuorumMembersLagIsComputedAgainstTheSameHighWatermark") {
    // The reason the lag is computed here rather than left to a browser: it is a subtraction against the
    // leader's high watermark, and a client doing it itself would be free to pair one snapshot's watermark
    // with another snapshot's offsets. The first client to get that wrong shows a negative lag.
    val info = QuorumInfo
      .from(
        leaderId = BrokerId.unsafe(1),
        leaderEpoch = 7L,
        highWatermark = 1000L,
        voters = List(
          ReplicaState(BrokerId.unsafe(1), 1000L, None, None),
          ReplicaState(BrokerId.unsafe(2), 940L, Some(ClusterFixtures.At), Some(ClusterFixtures.At))
        ),
        observers = List(ReplicaState(BrokerId.unsafe(9), 1200L, Some(ClusterFixtures.At), None))
      )
      .fold(error => fail(error.message), identity)

    val dto = ClusterMapping.quorum(info)

    assertEquals(dto.leaderId.value, 1)
    assertEquals(dto.highWatermark, 1000L)
    assertEquals(dto.voters.map(m => (m.replicaId.value, m.lag)), List((1, 0L), (2, 60L)))
    assertEquals(dto.voters.map(_.isLeader), List(true, false))
    assert(dto.voters.forall(_.isVoter))

    // An observer reporting an offset above the leader's high watermark is a racing read, not a member
    // that is ahead of the truth. The domain clamps it at zero and the wire carries that.
    assertEquals(dto.observers.map(m => (m.replicaId.value, m.lag)), List((9, 0L)))
    assert(dto.observers.forall(!_.isVoter))
  }
}
