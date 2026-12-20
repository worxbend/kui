package kui.cluster.api

import java.time.Instant

import scala.collection.mutable

import kui.cluster.application.{BrokerListRow, SnapshotFreshness}
import kui.cluster.contract.dto.ClusterProfileDto
import kui.cluster.domain.*
import kui.contracts.Section
import kui.contracts.cluster.*
import kui.kernel.cluster.*
import kui.kernel.{ClusterId, Secret, TopicName}

/** Turning what this service knows into what a browser reads.
  *
  * ADR-041 makes this the only layer that may see both an application type and a wire type, and ADR-033 puts
  * the mapping here rather than on either side of it. The point is not ceremony: a domain type that is also a
  * DTO grows a field the first time the wire needs one, and from then on the model is shaped by JSON.
  *
  * The mapping is also the seam that absorbs a difference in *shape*. `ClusterTopology` holds a
  * `Map[BrokerId, BrokerLoad]` because that is how the domain reasons about a cluster; a browser wants a flat
  * row per broker. Neither has to move to accommodate the other.
  *
  * **Only [[profile]] emits credentials, and only for the internal profile endpoint (ADR-046).** The only
  * value in the domain that holds a secret is `ClusterProfile`, whose secrets are `Secret[String]`: [[row]]
  * reads only its shape through [[security]], [[redactedProfile]] replaces every secret and sensitive
  * property value with `***`, and everything else in this file starts from a `ClusterTopology`, which holds a
  * `ClusterRef` and has no field a secret could be in.
  */
object ClusterMapping {

  /** One dashboard row: identity from configuration, live data from the snapshot.
    *
    * The identity half is outside the section on purpose. The milestone promises that a cluster KUI cannot
    * reach still renders a row a user can click, and a row whose name lived inside the failed section would
    * have nothing to draw.
    */
  def row(
      profile: ClusterProfile,
      topology: Option[ClusterTopology],
      freshness: SnapshotFreshness,
      at: Instant
  ): ClusterRowDto =
    ClusterRowDto(
      id = profile.id,
      name = profile.label,
      readOnly = profile.readOnly,
      bootstrapServers = profile.bootstrap.value,
      security = security(profile.security),
      summary =
        SectionMapping.of(topology, freshness, at)(summary(_, freshness.scrapedAtOption.getOrElse(at))),
      // The store version, and only for a profile that actually has one. A statically configured cluster
      // was never written, so there is no version for a write to replace — and sending zero would be
      // asking the store to *create* a cluster that is already on the screen.
      version = Option.when(profile.origin != ProfileOrigin.Static)(profile.version.value),
      origin = originOf(profile.origin)
    )

  /** The wire spelling of where a cluster's definition came from.
    *
    * The administration screen reads it to decide whether to offer an edit at all. Answering that question
    * before the form is opened is the difference between "this one lives in your configuration file" and a
    * 409 after the operator has typed everything in again.
    */
  def originOf(origin: ProfileOrigin): String = origin match {
    case ProfileOrigin.Static => ClusterRowDto.OriginStatic
    case ProfileOrigin.Stored => ClusterRowDto.OriginStored
    case ProfileOrigin.StaticThenStored => ClusterRowDto.OriginStaticThenStored
  }

  /** What one scrape found.
    *
    * The three partition counts come from `topology.partitions`, which is itself `None` unless the last
    * `describeTopics` sweep covered every topic. The refusal is made once, in the domain, and read here — a
    * mapping that re-derived it would be a second place for it to be got wrong, and the whole argument for
    * the figure is that it is absent rather than partial.
    */
  def summary(topology: ClusterTopology, scrapedAt: Instant): ClusterSummaryDto =
    ClusterSummaryDto(
      kafkaClusterId = topology.description.kafkaClusterId,
      // `display`, not `raw`. `raw` is the broker's own words, and for the feature-level source those
      // words are `level 30` — a string no version cell should ever show. `display` is the release
      // number, with "or newer" appended when KUI's level table is older than the cluster and the
      // number is therefore only a lower bound.
      version = topology.version.map(_.display),
      controllerId = topology.description.controller.map(_.id),
      controllerKind = controllerKind(topology.description.controllerMode),
      brokerCount = topology.brokerCount,
      onlinePartitionCount = topology.partitions.map(_.online),
      offlinePartitionCount = topology.partitions.map(_.offline),
      underReplicatedPartitionCount = topology.partitions.map(_.underReplicated),
      // The field is named for *usage*, so it carries what Kafka's data occupies, summed over every broker's
      // log directories. It used to carry `totalDiskBytes`, the size of the filesystem the log directories sit
      // on, so the cluster list reported the quickstart's broker - which holds about a hundred records - as
      // using 468.8 GiB of disk. How full the underlying filesystem is remains worth showing and is not shown
      // anywhere; that is a column somebody has to add, not a reason to keep answering the wrong question.
      totalDiskUsageBytes = topology.usedByKafkaBytes,
      features = topology.features.tokens.toList.sorted,
      scrapedAt = scrapedAt,
      controllerUptime = topology.controllerUptime.map(uptime)
    )

  /** The uptime window, with its two durations flattened to whole seconds.
    *
    * Seconds rather than an ISO-8601 duration string because the browser's use of it is arithmetic — it
    * formats "6h" and compares coverage against the window — and a client that had to parse `PT6H` first
    * would be one parser away from printing a window nobody configured.
    */
  def uptime(measured: ControllerUptime): ControllerUptimeDto =
    ControllerUptimeDto(
      percent = measured.percent,
      windowSeconds = measured.window.toSeconds,
      coverageSeconds = measured.coverage.toSeconds
    )

  /** The wire spelling of how a cluster is controlled. Lowercase words rather than the enum's own names,
    * because they are a contract a browser matches on and the enum's names are Scala's.
    */
  def controllerKind(mode: ControllerMode): String = mode match {
    case ControllerMode.KRaft => ClusterSummaryDto.KRaft
    case ControllerMode.ZooKeeper => ClusterSummaryDto.ZooKeeper
    case ControllerMode.Unknown => ClusterSummaryDto.UnknownController
  }

  /** One broker row.
    *
    * `replicaSkewPercent` is computed in the domain across the whole broker set rather than here, because a
    * skew computed one broker at a time divides by a different denominator than its neighbour and the two
    * numbers do not add up on the page they are shown on together.
    */
  /** The metadata quorum, with every member's lag computed here rather than left to a client.
    *
    * The lag is a subtraction against the leader's high watermark, and the domain owns that arithmetic
    * (`QuorumInfo.lagOf`) precisely so that two members' lags cannot be computed against two different
    * watermarks. Sending the raw offsets and letting a browser subtract would hand that invariant to every
    * client that ever reads this — and the first one to get it wrong would show a negative lag.
    */
  def quorum(info: QuorumInfo): QuorumDto = {
    def member(state: ReplicaState, isVoter: Boolean): QuorumMemberDto =
      QuorumMemberDto(
        replicaId = state.replicaId,
        logEndOffset = state.logEndOffset,
        lag = info.lagOf(state),
        isLeader = state.replicaId == info.leaderId,
        isVoter = isVoter,
        lastFetch = state.lastFetch,
        lastCaughtUp = state.lastCaughtUp
      )

    QuorumDto(
      leaderId = info.leaderId,
      leaderEpoch = info.leaderEpoch,
      highWatermark = info.highWatermark,
      voters = info.voters.toList.sortBy(_.replicaId.value).map(member(_, isVoter = true)),
      observers = info.observers.sortBy(_.replicaId.value).map(member(_, isVoter = false))
    )
  }

  def broker(row: BrokerListRow): BrokerDto =
    BrokerDto(
      id = row.broker.id,
      host = row.broker.host.value,
      port = row.broker.port.value,
      rack = row.broker.rack.map(_.value),
      isController = row.isController,
      // Both from the same sweep and therefore absent together. A row with a partition count and no leader
      // count would mean the two were counted separately, which they never are.
      partitionCount = row.partitions,
      leaderCount = row.leaders,
      // Every replica this broker holds, in-sync or not. Until 2026-09-04 this same number was sent as
      // `inSyncReplicaCount`, which is true only while nothing is broken: stopping one broker of three left
      // both survivors reporting their old figure as an in-sync count. Nothing in `describeCluster` or
      // `describeLogDirs` knows which replicas are in the ISR - only `describeTopics` does, and this service
      // does not sweep topics - so the field is named for what it actually holds.
      replicaCount = row.replicas,
      replicaSkewPercent = row.skewPercent,
      // Filled since 2026-09-06. It was `None` while `leaderCount` was, and it is derived from the filled
      // count by the same `BrokerLoad.skewOf` the replica skew above goes through — one function, so the two
      // adjacent columns cannot end up on two scales. It refuses with `leaderCount` and not with
      // `replicaCount`: the leaderships come from the topic sweep and the replicas from the log directories.
      leaderSkewPercent = row.leaderSkewPercent,
      // What Kafka's own data occupies on this broker: the sum of the replica sizes its log directories
      // report. It used to be `totalBytes - usableBytes`, the filesystem's used space, which on any shared
      // disk is mostly other people's files - the quickstart's broker holds about a hundred records and that
      // subtraction read 184 GiB. The column is labelled "Disk" on a Kafka broker list, so it has to be the
      // Kafka number. `None` when the broker reported no log directories, which is what a broker older than
      // Kafka 3.3 looks like and is different from a broker holding nothing.
      diskUsageBytes = row.usedByKafkaBytes,
      segmentCount = None
    )

  def configEntry(entry: ConfigEntry): BrokerConfigEntryDto =
    BrokerConfigEntryDto(
      name = entry.name,
      value = if entry.isSensitive then None else entry.value,
      source = entry.source.token,
      isSensitive = entry.isSensitive,
      isReadOnly = entry.isReadOnly,
      documentation = entry.documentation,
      synonyms = entry.synonyms.map(_.name)
    )

  private val LogDirReplicaOrdering: Ordering[LogDirReplicaDto] = (a, b) => {
    val bySize = java.lang.Long.compare(b.sizeBytes, a.sizeBytes)
    if bySize != 0 then bySize
    else {
      val byTopic = a.topic.compareTo(b.topic)
      if byTopic != 0 then byTopic
      else Integer.compare(a.partition, b.partition)
    }
  }

  /** One log directory. The per-directory error is carried across as its own description rather than folded
    * into the section: a broker with one offline disk and three healthy ones is a good answer with a warning
    * in it, not a failure.
    */
  def logDir(brokerId: kui.kernel.BrokerId, dir: LogDir): LogDirDto = {
    val buffer = mutable.ArrayBuffer.empty[LogDirReplicaDto]
    val topics = mutable.HashSet.empty[TopicName]

    dir.replicas.foreach { replica =>
      val _ = topics.add(replica.partition.topic)
      val _ = buffer.addOne(
        LogDirReplicaDto(
          topic = replica.partition.topic.value,
          partition = replica.partition.partition.value,
          sizeBytes = replica.sizeBytes,
          offsetLag = replica.offsetLag,
          isFuture = replica.isFuture
        )
      )
    }

    val _ = buffer.sortInPlace()(using LogDirReplicaOrdering)

    LogDirDto(
      brokerId = brokerId,
      path = dir.path.value,
      error = dir.error.map(_.describe),
      totalBytes = dir.totalBytes,
      usableBytes = dir.usableBytes,
      topicCount = topics.size,
      partitionCount = buffer.size,
      // The breakdown behind the two counts above, biggest first. Sorting here rather than in the browser is
      // deliberate: every client that renders this list wants the same order, and a broker with thousands of
      // topic-partitions is a list the screen will want to truncate — truncating an unsorted list would drop
      // exactly the large partitions the operator opened the page to find.
      replicas = buffer.toList
    )
  }

  /** A connection's *shape*: which protocol, which mechanism, whether stores were configured.
    *
    * Every branch reads a boolean or a documented wire name off the ADT. There is no branch that reads a
    * username or unwraps a `Secret`, which is what makes "no credential reaches the wire" checkable by
    * reading twenty lines rather than by auditing a call graph.
    */
  def security(security: ClusterSecurity): ClusterSecurityDto = {
    val tls = security.tlsConfig

    ClusterSecurityDto(
      protocol = security.securityProtocol,
      mechanism = security.saslMechanism.map(_.wireName),
      truststoreConfigured = tls.exists(_.truststore.isDefined),
      keystoreConfigured = tls.exists(_.keystore.isDefined)
    )
  }

  /** The internal profile, credentials and all (ADR-046).
    *
    * This is the one mapping in the cluster service that does not redact. `ClusterRowDto` maps through
    * [[security]], `PUT /internal/v1/clusters/{id}` maps through [[redactedProfile]], and `SecretLeakSuite`
    * asserts over every declared endpoint that the sentinel it plants reaches only
    * `GET /internal/v1/clusters/{id}/profile`.
    */
  def profile(profile: ClusterProfile, updatedAt: Instant): ClusterProfileDto =
    ClusterProfileDto(
      id = profile.id,
      name = profile.label,
      version = profile.version.value,
      readOnly = profile.readOnly,
      bootstrapServers = profile.bootstrap,
      security = profile.security,
      properties = profile.properties,
      admin = profile.admin,
      updatedAt = updatedAt
    )

  /** The profile with every secret and sensitive property value replaced by `***`.
    *
    * Preserves the exact `ClusterProfileDto` wire shape while ensuring public `/api/v1` write responses (`PUT
    * /clusters/{clusterId}`) never echo credentials back over the wire or into proxy logs.
    */
  def redactedProfile(profile: ClusterProfile, updatedAt: Instant): ClusterProfileDto =
    ClusterProfileDto(
      id = profile.id,
      name = profile.label,
      version = profile.version.value,
      readOnly = profile.readOnly,
      bootstrapServers = profile.bootstrap,
      security = redactSecurity(profile.security),
      properties = redactProperties(profile.properties),
      admin = profile.admin,
      updatedAt = updatedAt
    )

  private val RedactedSecret: Secret[String] = Secret(PropertyValue.RedactedMarker)

  private def redactSecurity(security: ClusterSecurity): ClusterSecurity = security match {
    case ClusterSecurity.Plaintext => ClusterSecurity.Plaintext
    case ClusterSecurity.Ssl(tls) => ClusterSecurity.Ssl(redactTls(tls))
    case ClusterSecurity.Sasl(protocol, mechanism, tls) =>
      ClusterSecurity.Sasl(protocol, redactMechanism(mechanism), tls.map(redactTls))
  }

  private def redactMechanism(mechanism: SaslMechanism): SaslMechanism = mechanism match {
    case SaslMechanism.Plain(username, _) => SaslMechanism.Plain(username, RedactedSecret)
    case SaslMechanism.ScramSha256(username, _) => SaslMechanism.ScramSha256(username, RedactedSecret)
    case SaslMechanism.ScramSha512(username, _) => SaslMechanism.ScramSha512(username, RedactedSecret)
    case SaslMechanism.OAuthBearer(tokenEndpoint, clientId, _, scope) =>
      SaslMechanism.OAuthBearer(tokenEndpoint, clientId, RedactedSecret, scope)
    case other: (SaslMechanism.Gssapi | SaslMechanism.AwsMskIam | SaslMechanism.AzureEntra |
          SaslMechanism.GcpManagedKafka.type) =>
      other
  }

  private def redactTls(tls: TlsConfig): TlsConfig =
    tls.copy(
      truststore = tls.truststore.map(redactTrustStore),
      keystore = tls.keystore.map(redactKeyStore)
    )

  private def redactStoreSource(source: StoreSource): StoreSource = source match {
    case StoreSource.Inline(_) => StoreSource.Inline(RedactedSecret)
    case path: StoreSource.FromPath => path
  }

  private def redactTrustStore(ref: TrustStoreRef): TrustStoreRef =
    ref.copy(
      source = redactStoreSource(ref.source),
      password = ref.password.map(_ => RedactedSecret)
    )

  private def redactKeyStore(ref: KeyStoreRef): KeyStoreRef =
    ref.copy(
      source = redactStoreSource(ref.source),
      password = ref.password.map(_ => RedactedSecret),
      keyPassword = ref.keyPassword.map(_ => RedactedSecret)
    )

  private def redactProperties(properties: ClientProperties): ClientProperties =
    ClientProperties.fromMap(properties.entries.map { (key, value) =>
      val redacted = value match {
        case PropertyValue.Sensitive(_) => PropertyValue.Sensitive(RedactedSecret)
        case PropertyValue.Plain(_) if ClientProperties.isSensitiveKey(key.trim) =>
          PropertyValue.Sensitive(RedactedSecret)
        case plain: PropertyValue.Plain => plain
      }
      key -> redacted
    })

  /** Divergence from the mean, as a percentage rounded to two decimals, or `None` when there is no mean to
    * diverge from.
    *
    * Kafbat computes this in the browser. Computing it server-side means one implementation and one rounding
    * rule for the table, a CSV export and any later alert — and `None` renders as an em dash rather than as
    * `0.00%`, which would claim a perfectly balanced cluster where there is simply nothing to measure.
    */
  def skewPercent(value: Int, mean: Double): Option[Double] =
    if !mean.isFinite || mean <= 0.0d then None
    else {
      val ratio = (value.toDouble - mean) / mean * 100.0d
      if !ratio.isFinite then None
      else Some(math.round(ratio * 100.0d).toDouble / 100.0d)
    }

  /** Wraps a list that came from a live call rather than from a snapshot.
    *
    * A live call's answer is current by definition, so it is `Ok` at the instant it returned. A failure has a
    * `KuiError` in hand and goes through `Section.fromEither`, which classifies by failure case.
    */
  def liveSection[A, B](result: Either[kui.kernel.error.KuiError, A], at: Instant)(
      render: A => B
  ): Section[B] =
    Section.fromEither(result.map(render), at)

  /** The cluster ids of a registry listing, for a log line that must not carry a bootstrap string. */
  def idsOf(profiles: List[ClusterProfile]): List[ClusterId] = profiles.map(_.id)
}
