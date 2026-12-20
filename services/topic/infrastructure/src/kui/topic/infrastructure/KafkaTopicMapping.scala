package kui.topic.infrastructure

import java.util.Objects

import scala.collection.mutable
import scala.jdk.CollectionConverters.*

import cats.syntax.all.*
import org.apache.kafka.clients.admin.{Config, ConfigEntry, TopicDescription}
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.{AuthenticationException, TimeoutException}
import org.apache.kafka.common.{Node, TopicPartition, TopicPartitionInfo}

import kui.kafka.{KafkaClientConfigurationFailure, KafkaErrorMapper, KafkaFutures}
import kui.kernel.{BrokerId, PartitionId, TopicName, ValidationError}
import kui.topic.domain as dom

/** Pure Kafka-to-topic-domain translation and read-error classification.
  *
  * Extracted from [[KafkaTopicAdmin]] so topic/partition/config translation and `TopicError` classification
  * live in a cohesive unit separate from batched Kafka RPC orchestration and log-dir aggregation.
  */
private[infrastructure] object KafkaTopicMapping {

  val CleanupPolicy: String = "cleanup.policy"

  /** The sentence shown against a topic that could not be described. Display text, one sentence, safe to show
    * a user — `ScrapeResult.incomplete`'s contract.
    */
  val UnreadableTopic: String =
    "this topic could not be described; KUI may not be authorized to read it, or it was deleted during " +
      "the scrape"

  private val NullTopicNameReason: String = "broker reported a null topic name"

  final case class MalformedPartition(
      topic: TopicName,
      partitionId: Int,
      error: ValidationError
  )

  def validateTopicName(raw: String): Either[String, TopicName] =
    Option(raw)
      .toRight(NullTopicNameReason)
      .flatMap(TopicName.from(_).left.map(_.message))

  def validateOptionalTopicName(raw: Option[String]): Either[String, TopicName] =
    raw.toRight(NullTopicNameReason).flatMap(validateTopicName)

  def parseTopicName(raw: String): Option[TopicName] =
    validateTopicName(raw).toOption

  def sanitizeTopicDiagnostic(raw: Option[String]): String =
    raw match {
      case None => "<null>"
      case Some(value) =>
        val cleaned = value.map(ch => if Character.isISOControl(ch) then '?' else ch)
        if cleaned.length <= 128 then cleaned else s"${cleaned.take(128)}...(${cleaned.length} chars)"
    }

  /** @param topic
    *   the topic the call was about, when it was about one. It is what lets `UnknownTopicOrPartition` become
    *   a `NotFound` that names the topic the user asked for; a scrape is about no topic in particular, so the
    *   same exception there is reported as an unreachable cluster rather than as a 404 for a name nobody
    *   typed.
    */
  def topicError(failure: Throwable, topic: Option[TopicName]): dom.TopicError = {
    val unwrapped = KafkaFutures.unwrap(failure)

    unwrapped match {
      case _: AuthenticationException | _: ConfigException | _: KafkaClientConfigurationFailure =>
        dom.TopicError.Unreachable(KafkaAdminSupport.describe(unwrapped), retryable = false)
      case _: TimeoutException | _: java.util.concurrent.TimeoutException =>
        dom.TopicError.Unreachable(KafkaAdminSupport.describe(unwrapped), retryable = true)
      case _ =>
        KafkaErrorMapper.classify(unwrapped) match {
          case KafkaErrorMapper.FailureClass.NotAuthorized =>
            dom.TopicError.Forbidden(KafkaAdminSupport.describe(unwrapped))
          case KafkaErrorMapper.FailureClass.NotFound =>
            topic.fold(dom.TopicError.Unreachable(KafkaAdminSupport.describe(unwrapped), retryable = true))(
              dom.TopicError.NotFound.apply
            )
          case KafkaErrorMapper.FailureClass.Unsupported =>
            dom.TopicError.Unreachable(KafkaAdminSupport.describe(unwrapped), retryable = false)
          case KafkaErrorMapper.FailureClass.Reconnect | KafkaErrorMapper.FailureClass.Request =>
            dom.TopicError.Unreachable(KafkaAdminSupport.describe(unwrapped), retryable = true)
        }
    }
  }

  def collectPartitionViews(
      topic: TopicName,
      infos: java.util.List[TopicPartitionInfo],
      offsets: KafkaTopicAdmin.OffsetBounds,
      sizes: KafkaTopicAdmin.ReplicaSizes,
      warnings: mutable.Builder[MalformedPartition, List[MalformedPartition]]
  ): List[dom.PartitionView] = {
    val views = List.newBuilder[dom.PartitionView]
    Option(infos).foreach { list =>
      val iter = list.iterator
      while iter.hasNext do
        Option(iter.next()).foreach { info =>
          partitionViewEither(topic, info, offsets, sizes) match {
            case Right(view) =>
              val _ = views.addOne(view)
            case Left(error) =>
              val _ = warnings.addOne(MalformedPartition(topic, info.partition, error))
          }
        }
    }
    views.result()
  }

  /** The partitions of a topic that have a leader, as Kafka's own key type. */
  def leadPartitions(description: TopicDescription): List[TopicPartition] = {
    val out = List.newBuilder[TopicPartition]
    appendLeadPartitions(description, out)
    out.result()
  }

  def collectLeadPartitions(descriptions: Iterable[TopicDescription]): List[TopicPartition] = {
    val out = List.newBuilder[TopicPartition]
    descriptions.iterator.foreach(appendLeadPartitions(_, out))
    out.result()
  }

  private def appendLeadPartitions(
      description: TopicDescription,
      out: mutable.Builder[TopicPartition, List[TopicPartition]]
  ): Unit = {
    val topic = description.name
    Option(description.partitions).foreach { partitions =>
      val iter = partitions.iterator
      while iter.hasNext do
        Option(iter.next()).foreach { info =>
          if leaderOf(info).isDefined then {
            val _ = out.addOne(new TopicPartition(topic, info.partition))
          }
        }
    }
  }

  /** A partition's leader, with Kafka's two ways of saying "there isn't one" folded into `None`. */
  def leaderOf(info: TopicPartitionInfo): Option[Node] =
    Option(info.leader).filter(_.id >= 0)

  /** One partition, in the domain's words, or nothing when the cluster described something impossible. */
  def partitionViewEither(
      topic: TopicName,
      info: TopicPartitionInfo,
      offsets: KafkaTopicAdmin.OffsetBounds,
      sizes: KafkaTopicAdmin.ReplicaSizes = KafkaTopicAdmin.ReplicaSizes.unavailable
  ): Either[ValidationError, dom.PartitionView] = {
    val key = new TopicPartition(topic.value, info.partition)
    for {
      partition <- PartitionId.from(info.partition)
      leader <- leaderOf(info).traverse(node => BrokerId.from(node.id))
      replicas <- brokerIds("replicas", info.replicas)
      inSync <- brokerIds("isr", info.isr)
      view <- dom.PartitionView.from(
        partition = partition,
        leader = leader,
        replicas = replicas,
        inSync = inSync,
        earliestOffset = leader.flatMap(_ => offsets.earliest.get(key)),
        latestOffset = leader.flatMap(_ => offsets.latest.get(key)),
        sizeBytes = sizes.sizeOf(key, replicas)
      )
    } yield view
  }

  /** A replica list as validated broker ids. A missing list, a missing node or a negative id refuses. */
  private def brokerIds(
      field: String,
      nodes: java.util.List[Node]
  ): Either[ValidationError, List[BrokerId]] =
    if Objects.isNull(nodes) then Left(ValidationError.Invariant(field, "the broker reported no list"))
    else {
      val builder = List.newBuilder[BrokerId]
      val iter = nodes.iterator
      var error: Option[ValidationError] = None
      while iter.hasNext && error.isEmpty do {
        val node = iter.next()
        if Objects.isNull(node) then
          error = Some(ValidationError.Invariant(field, "the broker reported an absent node"))
        else {
          val id = node.id
          if id >= 0 then {
            val _ = builder.addOne(BrokerId.unsafe(id))
          } else {
            error = BrokerId.from(id).left.toOption
          }
        }
      }
      error match {
        case Some(err) => Left(err)
        case None => Right(builder.result())
      }
    }

  def partitionView(
      topic: TopicName,
      info: TopicPartitionInfo,
      offsets: KafkaTopicAdmin.OffsetBounds,
      sizes: KafkaTopicAdmin.ReplicaSizes = KafkaTopicAdmin.ReplicaSizes.unavailable
  ): Option[dom.PartitionView] =
    partitionViewEither(topic, info, offsets, sizes).toOption

  /** One topic's `cleanup.policy`, out of the configuration the broker reported for it. */
  def cleanupPolicyOf(config: Config): Option[String] =
    Option(config.get(CleanupPolicy)).flatMap(entry => Option(entry.value))

  /** Kafka's `ConfigEntry` in the topic domain's words, synonyms included. */
  def configEntry(raw: ConfigEntry): dom.TopicConfigEntry = {
    val sensitive = raw.isSensitive

    dom.TopicConfigEntry(
      name = raw.name,
      value = if sensitive then None else Option(raw.value),
      source = configSource(raw.source),
      isSensitive = sensitive,
      isReadOnly = raw.isReadOnly,
      documentation = Option(raw.documentation),
      synonyms = Option(raw.synonyms).toList.flatMap(_.asScala.toList).map { synonym =>
        dom.ConfigSynonym(
          synonym.name,
          if sensitive then None else Option(synonym.value),
          configSource(synonym.source)
        )
      }
    )
  }

  def configSource(raw: ConfigEntry.ConfigSource): dom.ConfigSource = {
    import ConfigEntry.ConfigSource as Kafka

    raw match {
      case Kafka.DYNAMIC_TOPIC_CONFIG => dom.ConfigSource.DynamicTopic
      case Kafka.DYNAMIC_BROKER_CONFIG | Kafka.DYNAMIC_DEFAULT_BROKER_CONFIG =>
        dom.ConfigSource.DynamicDefaultBroker
      case Kafka.STATIC_BROKER_CONFIG => dom.ConfigSource.StaticBroker
      case Kafka.DEFAULT_CONFIG => dom.ConfigSource.Default
      case _ => dom.ConfigSource.Unknown
    }
  }
}
