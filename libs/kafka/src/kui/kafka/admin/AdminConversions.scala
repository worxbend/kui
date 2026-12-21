package kui.kafka.admin

import java.util.Locale

import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*

import org.apache.kafka.clients.admin as jadmin
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.acl.AclOperation
import org.apache.kafka.common.{GroupState as KafkaGroupState, GroupType, Node, TopicPartition}

import kui.kafka.KafkaErrorMapper
import kui.kernel.group.{GroupProtocol, GroupState}
import kui.kernel.{BrokerId, GroupId, KafkaClusterId, Offset, PartitionId, TopicName, ValidationError}

/** Kafka's objects, turned into KUI's.
  *
  * These are pure functions in their own object rather than private methods on the adapter for one reason:
  * almost every rule this milestone cares about at the Kafka boundary is a *conversion* rule — a `null` that
  * means "electing", a `null` that means "ACLs are off", a `-1` that means "not reported", a sensitive value
  * that arrives as `null` and must stay absent. Testing those through a live broker would need a cluster in
  * every state; testing them here needs a constructor call.
  *
  * The adapter above is then only plumbing: issue the call, hand the result to one of these.
  */
object AdminConversions {

  def node(raw: Node): KafkaNode = KafkaNode(
    id = BrokerId.unsafe(raw.id),
    host = Option(raw.host).getOrElse(""),
    port = raw.port,
    // Never the empty string. The domain asserts the same thing one layer up, deliberately: a rack
    // rendered as "" looks like a rack named "" rather than like a broker without one.
    rack = Option(raw.rack).filter(_.nonEmpty)
  )

  /** Converts a Kafka `Node` only when it is non-null and carries a valid non-negative `BrokerId`. */
  def nodeOption(raw: Node | Null): Option[KafkaNode] =
    Option(raw).flatMap { rawNode =>
      BrokerId.from(rawNode.id).toOption.map { id =>
        KafkaNode(
          id = id,
          host = Option(rawNode.host).getOrElse(""),
          port = rawNode.port,
          rack = Option(rawNode.rack).filter(_.nonEmpty)
        )
      }
    }

  /** Converts a Kafka `TopicPartition` only when it is non-null and carries a valid `TopicName` and
    * non-negative `PartitionId`.
    */
  def topicPartitionOption(raw: TopicPartition | Null): Option[kui.kernel.TopicPartition] =
    Option(raw).flatMap { tp =>
      for {
        rawTopic <- Option(tp.topic)
        topic <- TopicName.from(rawTopic).toOption
        partitionId <- PartitionId.from(tp.partition).toOption
      } yield kui.kernel.TopicPartition(topic, partitionId)
    }

  /** `null`, and any negative node id (such as Kafka's `-1` sentinel), both mean "there is no controller
    * right now".
    */
  def controller(raw: Node | Null): Option[KafkaNode] =
    nodeOption(raw)

  def clusterId(raw: String | Null): Option[KafkaClusterId] =
    Option(raw).filterNot(_.isBlank).flatMap(KafkaClusterId.from(_).toOption)

  /** `null` means the cluster has no authorizer configured — ACLs are off — which is not the same statement
    * as "you are allowed nothing". Collapsing the two into an empty set would make KUI hide every action on a
    * cluster where the user may in fact do everything.
    */
  def authorizedOperations(raw: java.util.Set[AclOperation] | Null): Option[Set[ClusterOperation]] =
    Option(raw).map(_.asScala.iterator.map(operation).toSet)

  def operation(raw: AclOperation): ClusterOperation = raw match {
    case AclOperation.DESCRIBE => ClusterOperation.Describe
    case AclOperation.DESCRIBE_CONFIGS => ClusterOperation.DescribeConfigs
    case AclOperation.ALTER => ClusterOperation.Alter
    case AclOperation.ALTER_CONFIGS => ClusterOperation.AlterConfigs
    case AclOperation.CLUSTER_ACTION => ClusterOperation.ClusterAction
    case AclOperation.CREATE => ClusterOperation.Create
    case AclOperation.DELETE => ClusterOperation.Delete
    case AclOperation.IDEMPOTENT_WRITE => ClusterOperation.IdempotentWrite
    case AclOperation.ALL => ClusterOperation.All
    // A broker newer than KUI can name an operation this enum does not have. That is a value, not
    // an exception: the alternative is a page that fails because a cluster was upgraded.
    case _ => ClusterOperation.Unknown
  }

  /** The description, with its nodes sorted by broker id.
    *
    * The broker list is rendered in this order, and an order that depends on the broker's response is an
    * order that reshuffles between refreshes while an operator is reading it.
    */
  def clusterDescription(
      rawClusterId: String | Null,
      rawController: Node | Null,
      rawNodes: java.util.Collection[Node] | Null,
      rawOperations: java.util.Set[AclOperation] | Null
  ): ClusterDescription = ClusterDescription(
    kafkaClusterId = clusterId(rawClusterId),
    controller = controller(rawController),
    nodes = Option(rawNodes)
      .fold(List.empty[KafkaNode])(_.asScala.iterator.flatMap(nodeOption).toList)
      .sortBy(_.id.value),
    authorizedOperations = authorizedOperations(rawOperations)
  )

  // ------------------------------------------------------------------ configuration

  private val SensitiveConfigExactOrSuffixedTerms: Vector[String] = Vector(
    "password",
    "passphrase",
    "passwd",
    "sasl.jaas.config",
    "ssl.keystore.key",
    "ssl.keystore.certificate.chain",
    "secret",
    "secret.key",
    "secret_key",
    "secret-key",
    "client.secret",
    "master.key",
    "master_key",
    "master-key",
    "private.key",
    "private_key",
    "private-key",
    "api.key",
    "apikey",
    "api_key",
    "api-key",
    "basic.auth.user.info",
    "token",
    "credential",
    "credentials",
    "authorization"
  )

  private def matchesSensitiveTerm(lowered: String, term: String): Boolean =
    lowered == term || (
      lowered.length > term.length &&
        lowered.endsWith(term) && {
          val sep = lowered.charAt(lowered.length - term.length - 1)
          sep == '.' || sep == '_' || sep == '-'
        }
    )

  /** False-positive-safe name-based sensitivity check for broker configuration keys and synonyms.
    *
    * Matches known credential suffixes/exact keys (case-insensitive, trimmed, delimited by start-of-string or
    * `.`, `_`, `-`) so custom broker/plugin/authorizer credentials and
    * `config.providers.<name>.param.<secret|token|password|apikey>` entries are redacted even when a broker
    * reports `isSensitive = false`, while avoiding broad substring matches that would hide non-sensitive
    * settings such as `delegation.token.expiry.time.ms`, `password.encoder.iterations`, or
    * `sasl.oauthbearer.assertion.private.key.file`.
    */
  private[admin] def isSensitiveConfigName(name: String): Boolean = {
    val lowered = name.trim.toLowerCase(Locale.ROOT)
    lowered.nonEmpty && SensitiveConfigExactOrSuffixedTerms.exists(matchesSensitiveTerm(lowered, _))
  }

  def configSource(raw: jadmin.ConfigEntry.ConfigSource): ConfigSource = raw match {
    case jadmin.ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG => ConfigSource.DynamicBrokerConfig
    case jadmin.ConfigEntry.ConfigSource.DYNAMIC_DEFAULT_BROKER_CONFIG =>
      ConfigSource.DynamicDefaultBrokerConfig
    case jadmin.ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG => ConfigSource.DynamicTopicConfig
    case jadmin.ConfigEntry.ConfigSource.DYNAMIC_BROKER_LOGGER_CONFIG =>
      ConfigSource.DynamicBrokerLoggerConfig
    case jadmin.ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG => ConfigSource.StaticBrokerConfig
    case jadmin.ConfigEntry.ConfigSource.DEFAULT_CONFIG => ConfigSource.DefaultConfig
    case _ => ConfigSource.Unknown
  }

  def synonym(raw: jadmin.ConfigEntry.ConfigSynonym): ConfigSynonym = {
    val name = Option(raw.name).getOrElse("")
    val sensitive = isSensitiveConfigName(name)
    ConfigSynonym(
      name = name,
      value = if sensitive then None else Option(raw.value),
      source = configSource(raw.source)
    )
  }

  /** One entry.
    *
    * A sensitive entry keeps `isSensitive = true` and `value = None`, always, and strips synonym values too:
    * standard Kafka sends `null` for sensitive values, and enforcing the invariant unconditionally here (for
    * both broker-flagged entries and known sensitive key names) guarantees a non-standard broker, proxy, or
    * plugin/config-provider entry cannot leak a secret through either the entry or its synonyms.
    */
  def configEntry(raw: jadmin.ConfigEntry): ConfigEntry = {
    val name = Option(raw.name).getOrElse("")
    val sensitive = raw.isSensitive || isSensitiveConfigName(name)
    val synonyms = Option(raw.synonyms).fold(List.empty[ConfigSynonym]) { list =>
      list.asScala.iterator
        .flatMap(Option(_))
        .map { rawSynonym =>
          val converted = synonym(rawSynonym)
          if sensitive then converted.copy(value = None) else converted
        }
        .toList
    }

    ConfigEntry(
      name = name,
      value = if sensitive then None else Option(raw.value),
      source = configSource(raw.source),
      isSensitive = sensitive,
      isReadOnly = raw.isReadOnly,
      isDefault = raw.isDefault,
      documentation = Option(raw.documentation).filter(_.nonEmpty),
      synonyms = synonyms
    )
  }

  /** A whole broker configuration, sorted by name. A table that reorders between refreshes is unusable, and
    * Kafka does not promise an order.
    */
  def config(raw: jadmin.Config): List[ConfigEntry] =
    Option(raw)
      .flatMap(cfg => Option(cfg.entries))
      .fold(List.empty[ConfigEntry])(_.asScala.iterator.flatMap(Option(_)).map(configEntry).toList)
      .sortBy(_.name)

  // ------------------------------------------------------------------ log directories

  def replicaInfo(partition: TopicPartition, raw: jadmin.ReplicaInfo): ReplicaInfo = ReplicaInfo(
    topic = TopicName.unsafe(partition.topic),
    partition = PartitionId.unsafe(partition.partition),
    sizeBytes = raw.size,
    offsetLag = raw.offsetLag,
    isFuture = raw.isFuture
  )

  /** Converts a replica entry only when both partition and replica metadata are non-null and valid. */
  def replicaInfoOption(
      partition: TopicPartition | Null,
      raw: jadmin.ReplicaInfo | Null
  ): Option[ReplicaInfo] =
    for {
      tp <- topicPartitionOption(partition)
      info <- Option(raw)
    } yield ReplicaInfo(
      topic = tp.topic,
      partition = tp.partition,
      sizeBytes = info.size,
      offsetLag = info.offsetLag,
      isFuture = info.isFuture
    )

  /** An `OptionalLong` that is empty, or carries any negative sentinel (such as Kafka's `-1`), is treated as
    * "not reported". A negative value rendered as a size produces "-1 B" or causes downstream domain
    * validation to drop the entire directory.
    */
  def reportedSize(raw: java.util.OptionalLong): Option[Long] =
    Option(raw).flatMap(_.toScala).filter(_ >= 0L)

  /** One directory.
    *
    * A directory with an error is still listed. "This disk is down" is the single most important thing this
    * screen can say, and a directory that vanished from the list says nothing at all.
    */
  def logDir(path: String, raw: jadmin.LogDirDescription): LogDir = LogDir(
    path = path,
    error = Option(raw.error).map(KafkaErrorMapper.toSkipReason("describeLogDirs", _)),
    totalBytes = reportedSize(raw.totalBytes),
    usableBytes = reportedSize(raw.usableBytes),
    replicas = Option(raw.replicaInfos)
      .fold(List.empty[ReplicaInfo])(
        _.asScala.iterator
          .flatMap((partition, info) => replicaInfoOption(partition, info))
          .toList
      )
      .sortBy(replica => (replica.topic.value, replica.partition.value))
  )

  def logDirs(raw: java.util.Map[String, jadmin.LogDirDescription]): List[LogDir] =
    Option(raw)
      .fold(List.empty[LogDir])(
        _.asScala.iterator
          .flatMap { (path, description) =>
            Option(path).zip(Option(description)).map((p, d) => logDir(p, d))
          }
          .toList
      )
      .sortBy(_.path)

  // ------------------------------------------------------------------ KRaft metadata quorum

  /** Converts a KRaft `QuorumInfo` into KUI's model.
    *
    * During a KRaft controller election Kafka reports `leaderId = -1` (no elected leader). Treat that
    * transient state (and `null`) as absent quorum rather than wrapping a negative id into `BrokerId`, which
    * violates `BrokerId`'s non-negative invariant and fails downstream domain validation.
    */
  def quorumInfo(raw: jadmin.QuorumInfo | Null): Option[QuorumInfo] =
    Option(raw).flatMap { quorum =>
      BrokerId.from(quorum.leaderId).toOption.map { leaderId =>
        QuorumInfo(
          leaderId = leaderId,
          leaderEpoch = quorum.leaderEpoch,
          highWatermark = quorum.highWatermark,
          voters = Option(quorum.voters).fold(Nil)(_.asScala.toList.flatMap(quorumVoter)),
          observers = Option(quorum.observers).fold(Nil)(_.asScala.toList.flatMap(quorumVoter))
        )
      }
    }

  def quorumVoter(raw: jadmin.QuorumInfo.ReplicaState | Null): Option[QuorumVoter] =
    Option(raw).flatMap { state =>
      BrokerId.from(state.replicaId).toOption.map { replicaId =>
        QuorumVoter(
          replicaId = replicaId,
          logEndOffset = state.logEndOffset,
          // `-1` is the sentinel for "never fetched", and it renders as a date in 1970.
          lastFetchTimestamp = Option(state.lastFetchTimestamp).flatMap(_.toScala).filter(_ >= 0L),
          lastCaughtUpTimestamp = Option(state.lastCaughtUpTimestamp).flatMap(_.toScala).filter(_ >= 0L)
        )
      }
    }

  // ------------------------------------------------------------------ consumer groups

  /** The only place in KUI that reads a Kafka group-state value.
    *
    * Total by construction. A state this build of KUI has never heard of — Kafka adds them, and `ASSIGNING`,
    * `RECONCILING` and `NOT_READY` arrived with KIP-848 — maps to `GroupState.Unknown` rather than throwing.
    * A broker newer than KUI is not an error.
    *
    * `None` maps to `Unknown` and emphatically not to `Dead`: `groupState()` is an `Optional` because a
    * broker older than 2.6 does not report one, and telling an operator that a perfectly healthy group is
    * being removed is the single most consequential mistake this function could make.
    *
    * The KIP-848 rebalance states are folded onto the classic pair an operator already knows: `ASSIGNING` is
    * the coordinator computing a new assignment (`PreparingRebalance`) and `RECONCILING` is members moving
    * onto it (`CompletingRebalance`). Two vocabularies on one screen would mean an operator has to know which
    * protocol a group speaks before they can read its chip.
    */
  private[kafka] def toGroupState(raw: Option[KafkaGroupState]): GroupState = raw match {
    case Some(KafkaGroupState.STABLE) => GroupState.Stable
    case Some(KafkaGroupState.EMPTY) => GroupState.Empty
    case Some(KafkaGroupState.DEAD) => GroupState.Dead
    case Some(KafkaGroupState.PREPARING_REBALANCE) => GroupState.PreparingRebalance
    case Some(KafkaGroupState.COMPLETING_REBALANCE) => GroupState.CompletingRebalance
    case Some(KafkaGroupState.ASSIGNING) => GroupState.PreparingRebalance
    case Some(KafkaGroupState.RECONCILING) => GroupState.CompletingRebalance
    case Some(KafkaGroupState.NOT_READY) => GroupState.PreparingRebalance
    case Some(KafkaGroupState.UNKNOWN) => GroupState.Unknown
    case None => GroupState.Unknown
  }

  /** Which protocol a group speaks, as far as the broker will say.
    *
    * `STREAMS` maps to `Unknown` rather than gaining a case: KUI does not list Kafka Streams groups as
    * consumer groups, and a name in this enum that no screen renders is decoration.
    */
  private[kafka] def toGroupProtocol(raw: Option[GroupType]): GroupProtocol = raw match {
    case Some(GroupType.CLASSIC) => GroupProtocol.Classic
    case Some(GroupType.CONSUMER) => GroupProtocol.Consumer
    case _ => GroupProtocol.Unknown
  }

  /** Whether a listing is a consumer group at all.
    *
    * Kafka 4's `listGroups` sees share groups and Streams groups too (KIP-932, KIP-1071). KUI lists consumer
    * groups — classic and KIP-848 — and nothing else, so anything else is dropped here, counted by the
    * caller, and never rendered as a consumer group with no members.
    */
  private[kafka] def isConsumerGroup(raw: Option[GroupType]): Boolean = raw match {
    case Some(GroupType.CLASSIC) => true
    case Some(GroupType.CONSUMER) => true
    // A broker that reports no type at all is a broker older than 3.8, which had only consumer groups.
    case None => true
    case _ => false
  }

  /** One listing, or the reason its id cannot be a `GroupId`.
    *
    * The id goes through the smart constructor, not `unsafe`. A listing is encoded to JSON and decoded again
    * by every service above this one, and decoding runs `GroupId.from`. An id that skipped the check here
    * would therefore fail that decode, and it would take the whole page down with it. `GroupId` accepts every
    * id the protocol can carry except the empty one, the legacy id of clients that commit with no group. KUI
    * cannot address that one, so the caller drops it, the same way it drops share and Streams groups.
    */
  private[kafka] def groupListing(raw: jadmin.GroupListing): Either[ValidationError, GroupListing] =
    GroupId
      .from(Option(raw.groupId).getOrElse(""))
      .map(id =>
        GroupListing(
          groupId = id,
          isSimple = raw.isSimpleConsumerGroup,
          state = toGroupState(raw.groupState.toScala),
          protocol = toGroupProtocol(raw.`type`.toScala)
        )
      )

  private[kafka] def groupDescription(
      id: GroupId,
      raw: jadmin.ConsumerGroupDescription
  ): GroupDescription = {
    val protocol = toGroupProtocol(Option(raw.`type`))

    GroupDescription(
      groupId = id,
      isSimple = raw.isSimpleConsumerGroup,
      state = toGroupState(Option(raw.groupState)),
      protocol = protocol,
      partitionAssignor = Option(raw.partitionAssignor).getOrElse(""),
      members = Option(raw.members)
        .fold(List.empty[GroupMember])(
          _.asScala.iterator.flatMap(Option(_)).map(member => groupMember(member, protocol)).toList
        )
        .sorted,
      coordinator = nodeOption(raw.coordinator).map(n => GroupCoordinator(n.id, n.host, n.port)),
      // `null` means the cluster has no authorizer: ACLs are off, which is not an empty permission set.
      authorizedOperations =
        Option(raw.authorizedOperations).map(_.asScala.iterator.map(groupOperation).toSet)
    )
  }

  /** One member, and where the coordinator is moving it to.
    *
    * `targetAssignment()` is a KIP-848 field: a classic member never reports one, and a consumer-protocol
    * member reports one on every describe, equal to its assignment when it is settled. `GroupMember.of`
    * collapses that equal case, so a member is "rebalancing" only when it really is.
    */
  private[kafka] def groupMember(
      raw: jadmin.MemberDescription,
      protocol: GroupProtocol
  ): GroupMember =
    GroupMember.of(
      memberId = raw.consumerId,
      groupInstanceId = raw.groupInstanceId.toScala,
      clientId = raw.clientId,
      host = raw.host,
      assignment = MemberAssignment(memberAssignment(raw.assignment)),
      target = Option
        .when(protocol == GroupProtocol.Consumer)(raw.targetAssignment.toScala)
        .flatten
        .map(target => MemberAssignment(memberAssignment(target)))
    )

  private def memberAssignment(raw: jadmin.MemberAssignment | Null): Set[kui.kernel.TopicPartition] =
    Option(raw)
      .flatMap(assignment => Option(assignment.topicPartitions))
      .fold(Set.empty[kui.kernel.TopicPartition])(
        _.asScala.iterator.flatMap(topicPartitionOption).toSet
      )

  private[kafka] def partition(raw: TopicPartition): kui.kernel.TopicPartition =
    kui.kernel.TopicPartition(TopicName.unsafe(raw.topic), PartitionId.unsafe(raw.partition))

  /** The inverse of `partition`: KUI's partition, as the `Admin` client names it. */
  private[kafka] def kafkaPartition(partition: kui.kernel.TopicPartition): TopicPartition =
    new TopicPartition(partition.topic.value, partition.partition.value)

  private[kafka] def groupOperation(raw: AclOperation): GroupOperation = raw match {
    case AclOperation.DESCRIBE => GroupOperation.Describe
    case AclOperation.READ => GroupOperation.Read
    case AclOperation.DELETE => GroupOperation.Delete
    case AclOperation.ALL => GroupOperation.All
    case _ => GroupOperation.Unknown
  }

  /** The committed offsets of one group, with the partitions it has never committed on left out.
    *
    * Kafka reports "never committed" as a `null` `OffsetAndMetadata`, and the reference product's `orElse(0)`
    * on that value is exactly how "we do not know" becomes "you are perfectly caught up" on a capacity
    * dashboard. Here the partition is simply absent, and that absence travels to `LagAnomaly.NoCommit` rather
    * than to a zero.
    *
    * `committedAt` is always `None`: the AdminClient's `OffsetAndMetadata` carries an offset, a leader epoch
    * and free-text metadata, and no commit timestamp. The field stays on the type because M5 reads
    * `__consumer_offsets` directly, where the timestamp does exist.
    */
  private[kafka] def committedOffsets(
      raw: java.util.Map[TopicPartition, OffsetAndMetadata]
  ): List[CommittedOffset] =
    Option(raw)
      .fold(List.empty[CommittedOffset])(
        _.asScala.iterator
          .flatMap { (tp, committed) =>
            for {
              validatedPartition <- topicPartitionOption(tp)
              value <- Option(committed)
              offset <- Offset.from(value.offset).toOption
            } yield CommittedOffset(
              partition = validatedPartition,
              offset = offset,
              metadata = Option(value.metadata).filter(_.nonEmpty),
              committedAt = None
            )
          }
          .toList
      )
      .sortBy(_.partition)
}
