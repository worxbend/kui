package kui.topic.infrastructure

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import org.apache.kafka.clients.admin.{
  Admin,
  Config,
  ConfigEntry,
  KuiTopicAdminResults,
  ListOffsetsResult,
  LogDirDescription,
  TopicDescription,
  TopicListing
}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.{TopicAuthorizationException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.{KafkaFuture, Node, TopicCollection, TopicPartition, TopicPartitionInfo, Uuid}

import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.{ClusterId, TopicName}
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.domain.{PortContractSuite, TopicAdmin}

/** Holds the live `KafkaTopicAdmin` adapter to the port's full contract without skipping a single case. */
final class KafkaTopicAdminContractSuite extends PortContractSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val orders: TopicName = TopicName.unsafe("orders")
  private val internal: TopicName = TopicName.unsafe("__consumer_offsets")
  private val offline: TopicName = TopicName.unsafe("offline")
  private val locked: TopicName = TopicName.unsafe("locked")
  private val vanished: TopicName = TopicName.unsafe("vanished")

  private val broker: Node = new Node(1, "broker-1.example", 9092)

  private val connection: ClusterConnection = ClusterConnection(
    id = cluster,
    bootstrapServers = BootstrapServers.unsafe("broker-1.example:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private def healthyPartition(id: Int): TopicPartitionInfo =
    new TopicPartitionInfo(id, broker, List(broker).asJava, List(broker).asJava)

  private def leaderlessPartition(id: Int): TopicPartitionInfo =
    new TopicPartitionInfo(id, Node.noNode(), List(broker).asJava, List.empty[Node].asJava)

  private def descriptionOf(
      name: String,
      isInternal: Boolean,
      partitions: List[TopicPartitionInfo]
  ): TopicDescription =
    new TopicDescription(
      name,
      isInternal,
      partitions.asJava,
      java.util.Set.of[org.apache.kafka.common.acl.AclOperation](),
      Uuid.ZERO_UUID
    )

  private val descriptions: Map[String, Either[Throwable, TopicDescription]] = Map(
    orders.value -> Right(descriptionOf(orders.value, isInternal = false, List(healthyPartition(0)))),
    internal.value -> Right(descriptionOf(internal.value, isInternal = true, List(healthyPartition(0)))),
    offline.value -> Right(
      descriptionOf(offline.value, isInternal = false, List(healthyPartition(0), leaderlessPartition(1)))
    ),
    locked.value -> Right(descriptionOf(locked.value, isInternal = false, List(healthyPartition(0)))),
    vanished.value -> Left(new TopicAuthorizationException("cannot describe vanished"))
  )

  private def policyConfig(value: String): Config =
    new Config(
      List(
        new ConfigEntry(
          "cleanup.policy",
          value,
          ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG,
          false,
          false,
          List.empty[ConfigEntry.ConfigSynonym].asJava,
          ConfigEntry.ConfigType.STRING,
          null
        )
      ).asJava
    )

  private def stubAdmin: Admin = StubAdmin {
    case ("listTopics", _) =>
      val listings = List(
        orders.value -> new TopicListing(orders.value, Uuid.randomUuid(), false),
        internal.value -> new TopicListing(internal.value, Uuid.randomUuid(), true),
        offline.value -> new TopicListing(offline.value, Uuid.randomUuid(), false),
        locked.value -> new TopicListing(locked.value, Uuid.randomUuid(), false),
        vanished.value -> new TopicListing(vanished.value, Uuid.randomUuid(), false)
      ).toMap.asJava
      KuiTopicAdminResults.listTopics(listings)

    case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
      val futures = asked.topicNames.asScala.toList
        .map { name =>
          val future = descriptions.get(name) match {
            case Some(Right(desc)) => KafkaFuture.completedFuture(desc)
            case Some(Left(err)) => KuiTopicAdminResults.failed[TopicDescription](err)
            case None =>
              KuiTopicAdminResults.failed[TopicDescription](
                new UnknownTopicOrPartitionException(s"unknown topic $name")
              )
          }
          name -> future
        }
        .toMap
        .asJava
      KuiTopicAdminResults.describeTopics(futures)

    case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
      new ListOffsetsResult(
        asked.keySet.asScala.toList
          .collect { case partition: TopicPartition => partition: TopicPartition }
          .map(partition =>
            partition -> KafkaFuture.completedFuture(
              new ListOffsetsResult.ListOffsetsResultInfo(10L, 0L, java.util.Optional.empty[Integer])
            )
          )
          .toMap
          .asJava
      )

    case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
      KuiTopicAdminResults.describeLogDirs(
        asked.asScala.toList
          .collect { case id: Integer => id: Integer }
          .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
          .toMap
          .asJava
      )

    case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
      KuiTopicAdminResults.describeConfigs(
        asked.asScala.toList
          .collect { case resource: ConfigResource => resource: ConfigResource }
          .map { resource =>
            val future =
              if resource.name == locked.value then
                KuiTopicAdminResults.failed[Config](new TopicAuthorizationException("no describeConfigs acl"))
              else KafkaFuture.completedFuture(policyConfig("delete"))
            resource -> future
          }
          .toMap
          .asJava
      )
  }

  def admin: IO[TopicAdmin[IO]] =
    for {
      pool <- RecordingAdminPool(stubAdmin)
      logger <- FakeStructuredLogger[IO]
    } yield new KafkaTopicAdmin[IO](pool, id => Option.when(id == cluster)(connection), "__", logger)

  def knownCluster: ClusterId = cluster
  def knownTopic: TopicName = orders

  override def topicWithoutConfigPermission: Option[TopicName] = Some(locked)
  override def leaderlessTopic: Option[TopicName] = Some(offline)
  override def clusterWithAnIncompleteScrape: Option[ClusterId] = Some(cluster)

  test("scrapeRetainsInternalTopicsFlaggedAsInternal") {
    admin.flatMap(_.scrape(knownCluster)).map {
      case Left(error) => fail(s"expected scrape success: ${error.message}")
      case Right(result) =>
        assert(
          result.topics.exists(row => row.name == internal && row.isInternal),
          s"expected internal topic $internal to be present and flagged internal: ${result.topics.map(_.name)}"
        )
    }
  }
}
