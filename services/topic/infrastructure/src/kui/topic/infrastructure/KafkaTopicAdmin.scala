package kui.topic.infrastructure

import java.util.Objects

import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Try

import cats.effect.kernel.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{
  Config,
  DescribeConfigsOptions,
  DescribeLogDirsOptions,
  ListTopicsOptions,
  LogDirDescription,
  OffsetSpec,
  TopicDescription
}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.{Node, TopicCollection, TopicPartition, TopicPartitionInfo}
import org.typelevel.log4cats.StructuredLogger

import kui.kafka.{AdminClientPool, KafkaErrorMapper, KafkaFutures}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.{BrokerId, ClusterId, TopicName, ValidationError}
import kui.topic.application.InternalTopics
import kui.topic.domain as dom
import kui.topic.domain.{ScrapeResult, TopicAdmin as TopicAdminPort}

/** The topic domain's `TopicAdmin` port, over the raw Kafka `Admin` client.
  *
  * Orchestrates batched Kafka Admin RPCs (`listTopics`, `describeTopics`, `listOffsets`, `describeLogDirs`,
  * `describeConfigs`) using per-cluster [[kui.kernel.cluster.AdminTuning]] chunk sizes (`topicChunkSize`,
  * `partitionChunkSize`, `parallelism`). Log-directory aggregation lives in [[TopicLogDirs]] and pure
  * Kafka-to-domain translation lives in [[KafkaTopicMapping]].
  *
  * ==Guarantees==
  *
  * Every method is total: a failure is a `TopicError`, never a raised exception. That is the port's contract
  * and `PortContractSuite` asserts it.
  */
final class KafkaTopicAdmin[F[_]: Async] private (
    pool: AdminClientPool[F],
    lookup: KafkaAdminSupport.ConnectionLookup[F],
    internalPrefix: String,
    logger: StructuredLogger[F]
) extends TopicAdminPort[F] {

  def this(
      pool: AdminClientPool[F],
      connections: ClusterId => Option[ClusterConnection],
      internalPrefix: String,
      logger: StructuredLogger[F]
  ) = this(pool, KafkaAdminSupport.ConnectionLookup.sync[F](connections), internalPrefix, logger)

  import KafkaTopicAdmin.*

  // ---------------------------------------------------------------------------------- scrape

  def scrape(cluster: ClusterId): F[Either[dom.TopicError, ScrapeResult]] =
    withConnection(cluster) { connection =>
      for {
        listings <- listTopics(connection)
        described <- describeTopics(connection, listings.keys.toList)
        // Offsets are asked for only for the partitions that have a leader. A leaderless partition
        // cannot answer a `listOffsets`, and `PartitionView.from` rejects a leaderless partition that
        // carries offsets anyway — an invariant that exists precisely so that a number nobody could
        // have measured never reaches a screen.
        offsets <- listOffsets(connection, KafkaTopicMapping.collectLeadPartitions(described.values))
        // The one call that can answer "how much disk is this topic using". It is a per-broker call and
        // it is made once per scrape, not once per page view, which is what makes it affordable here and
        // not on the topic detail page.
        sizes <- replicaSizes(connection, described.values)
        // The list's cleanup column, batched by the cluster's configured `admin.topicChunkSize`.
        policies <- cleanupPolicies(connection, described.keys.toList)
        result <- {
          val warnings = List.newBuilder[KafkaTopicMapping.MalformedPartition]
          val rows = List.newBuilder[dom.TopicSummary]
          described.iterator.foreach { case (name, description) =>
            val partitions =
              KafkaTopicMapping.collectPartitionViews(name, description.partitions, offsets, sizes, warnings)
            val _ = rows.addOne(
              dom.TopicSummary.of(
                name = name,
                isInternal = InternalTopics
                  .isInternal(name, listings.getOrElse(name, description.isInternal), internalPrefix),
                partitions = partitions,
                cleanupPolicy = policies.get(name)
              )
            )
          }
          val incomplete = {
            val builder = Map.newBuilder[TopicName, String]
            val iter = listings.keysIterator
            while iter.hasNext do {
              val name = iter.next()
              if !described.contains(name) then {
                val _ = builder.addOne(name -> KafkaTopicMapping.UnreadableTopic)
              }
            }
            builder.result()
          }
          val scrapeResult = ScrapeResult(rows.result().sortBy(_.name.value), incomplete)
          val dropped = warnings.result()
          if dropped.isEmpty then scrapeResult.pure[F]
          else warnMalformed(cluster, dropped).as(scrapeResult)
        }
      } yield result
    }

  // ---------------------------------------------------------------------------------- detail

  def detail(cluster: ClusterId, topic: TopicName): F[Either[dom.TopicError, dom.TopicDetail]] =
    withConnection(cluster, Some(topic)) { connection =>
      for {
        described <- describeOne(connection, topic)
        offsets <- listOffsets(connection, leadPartitions(described))
        policy <- cleanupPolicy(connection, topic)
        partitions <- partitionViews(cluster, topic, described.partitions, offsets)
      } yield dom.TopicDetail.of(
        name = topic,
        isInternal = InternalTopics.isInternal(topic, described.isInternal, internalPrefix),
        partitions = partitions,
        cleanupPolicy = policy,
        segmentCount = None,
        topicId =
          Option(described.topicId).filterNot(_ == org.apache.kafka.common.Uuid.ZERO_UUID).map(_.toString)
      )
    }

  // ---------------------------------------------------------------------------------- config

  def config(cluster: ClusterId, topic: TopicName): F[Either[dom.TopicError, dom.TopicConfigView]] =
    withConnection(cluster, Some(topic)) { connection =>
      describeConfigs(connection, topic).map(entries => dom.TopicConfigView.of(entries))
    }.flatMap {
      // A topic KUI may see and may not describe is `NotPermitted` and never `Forbidden`: a 403 here
      // would take the whole topic page down and the partitions the user *is* entitled to see would
      // vanish with the tab they are not.
      case Left(dom.TopicError.Forbidden(detail)) =>
        dom.TopicConfigView.NotPermitted(detail).asRight[dom.TopicError].pure[F].widen
      case other => other.pure[F]
    }

  // ---------------------------------------------------------------------------------- Kafka calls

  private def listTopics(connection: ClusterConnection): F[Map[TopicName, Boolean]] =
    pool
      .run(connection, "listTopics") { admin =>
        KafkaAdminSupport
          .awaitOptionalFuture {
            val result = admin.listTopics(new ListTopicsOptions().listInternal(true))
            Option(result).flatMap(r => Option(r.namesToListings()))
          }
          .map(
            _.flatMap(Option(_))
              .fold(List.empty[org.apache.kafka.clients.admin.TopicListing])(_.values.asScala.toList)
          )
      }
      .flatMap { listings =>
        val valid = Map.newBuilder[TopicName, Boolean]
        val malformed = List.newBuilder[(Option[String], String)]
        listings.foreach { listing =>
          val rawName = Option(listing).flatMap(entry => Option(entry.name))
          KafkaTopicMapping.validateOptionalTopicName(rawName) match {
            case Right(name) =>
              val _ = valid.addOne(name -> listing.isInternal)
            case Left(reason) =>
              val _ = malformed.addOne(rawName -> reason)
          }
        }
        val result = valid.result()
        val dropped = malformed.result()
        if dropped.isEmpty then result.pure[F]
        else warnMalformedTopicNames(connection.id, "listTopics", dropped).as(result)
      }

  /** Every topic, one future each, batched by `connection.admin.topicChunkSize`, so that a topic KUI may not
    * describe becomes a row in `incomplete` rather than the failure of the whole list.
    */
  private def describeTopics(
      connection: ClusterConnection,
      names: List[TopicName]
  ): F[Map[TopicName, TopicDescription]] =
    if names.isEmpty then Map.empty[TopicName, TopicDescription].pure[F]
    else {
      val chunkSize = math.max(1, connection.admin.topicChunkSize)
      names
        .grouped(chunkSize)
        .toList
        .flatTraverse { batch =>
          pool.run(connection, "describeTopics") { admin =>
            KafkaAdminSupport.traverseFutures {
              val result =
                admin.describeTopics(TopicCollection.ofTopicNames(batch.map(_.value).asJava))
              Option(result.topicNameValues).map(_.asScala.toList).getOrElse(Nil)
            } { (raw, future) =>
              validateTopicName(raw) match {
                case Right(name) =>
                  KafkaFutures
                    .fromNullableFuture(Async[F].pure(future))
                    .map(_.map(name -> _))
                    .handleErrorWith { failure =>
                      if KafkaErrorMapper.suppressible(failure).isDefined then
                        safeLog(
                          logger.debug(KafkaFutures.unwrap(failure))(
                            s"topic '${name.value}' could not be described and is reported as incomplete"
                          )
                        ).as(None)
                      else Async[F].raiseError(failure)
                    }
                case Left(reason) =>
                  warnMalformedTopicNames(connection.id, "describeTopics", List(Option(raw) -> reason))
                    .as(Option.empty[(TopicName, TopicDescription)])
              }
            }
          }
        }
        .map(_.flatten.toMap)
    }

  private def describeOne(connection: ClusterConnection, topic: TopicName): F[TopicDescription] =
    pool.run(connection, "describeTopic") { admin =>
      def missingTopic: F[TopicDescription] =
        Async[F].raiseError(
          new UnknownTopicOrPartitionException(
            s"topic '${topic.value}' was not returned by describeTopics"
          )
        )

      KafkaAdminSupport
        .awaitOptionalFuture {
          val result = admin.describeTopics(TopicCollection.ofTopicNames(List(topic.value).asJava))
          Option(result).flatMap(r => Option(r.topicNameValues)).flatMap(m => Option(m.get(topic.value)))
        }
        .flatMap { result =>
          result.flatMap(Option(_)) match {
            case Some(description) => description.pure[F]
            case None => missingTopic
          }
        }
    }

  /** The earliest and latest offset of every partition given, batched by
    * `connection.admin.partitionChunkSize`.
    */
  private def listOffsets(
      connection: ClusterConnection,
      partitions: List[TopicPartition]
  ): F[OffsetBounds] =
    if partitions.isEmpty then OffsetBounds.empty.pure[F]
    else
      bound(connection, partitions, OffsetSpec.earliest(), "listOffsets.earliest").flatMap {
        case (earliest, true) => OffsetBounds(earliest, Map.empty).pure[F]
        case (earliest, false) =>
          bound(connection, partitions, OffsetSpec.latest(), "listOffsets.latest").map { case (latest, _) =>
            OffsetBounds(earliest, latest)
          }
      }

  private def bound(
      connection: ClusterConnection,
      partitions: List[TopicPartition],
      spec: OffsetSpec,
      operation: String
  ): F[(Map[TopicPartition, Long], Boolean)] =
    KafkaAdminSupport.runBatchedInto(partitions, math.max(1, connection.admin.partitionChunkSize))(
      runBatch = (batch, acc) =>
        pool.run(connection, operation) { admin =>
          KafkaFutures.withPending(
            acquire = Async[F].delay {
              val request =
                new java.util.HashMap[TopicPartition, OffsetSpec](math.max(16, (batch.size * 4) / 3 + 1))
              batch.foreach { partition =>
                val _ = request.put(partition, spec)
              }
              admin.listOffsets(request)
            },
            pending = result =>
              Option(result).toList.flatMap(r =>
                batch.flatMap(partition => Try(r.partitionResult(partition)).toOption)
              )
          ) { result =>
            KafkaFutures
              .fromFuture(Async[F].delay(result.all()))
              .map { rawMap =>
                if Objects.nonNull(rawMap) then {
                  val iter = rawMap.entrySet.iterator
                  while iter.hasNext do {
                    val entry = iter.next()
                    val _ = acc.put(entry.getKey, entry.getValue.offset)
                  }
                }
              }
          }
        },
      onAbort = (unwrapped, remaining) =>
        safeLog(
          logger.warn(unwrapped)(
            s"cluster ${connection.id.value} did not answer $operation; " +
              s"aborting remaining $remaining batch(es) so message counts will be absent"
          )
        ),
      onBatchFailure = (unwrapped, _) =>
        safeLog(
          logger.warn(unwrapped)(
            s"cluster ${connection.id.value} did not answer $operation; message counts will be absent"
          )
        )
    )

  /** How many bytes each topic-partition occupies on disk, read from the brokers' log directories in waves
    * bounded by `connection.admin.parallelism`.
    */
  private def replicaSizes(
      connection: ClusterConnection,
      descriptions: Iterable[TopicDescription]
  ): F[ReplicaSizes] = {
    val brokers = TopicLogDirs.extractBrokerIds(descriptions)
    if brokers.isEmpty then ReplicaSizes.unavailable.pure[F]
    else {
      val parallelism = math.max(1, connection.admin.parallelism)
      val waves = brokers.grouped(parallelism).toList
      runLogDirWaves(connection, waves, parallelism).flatMap { case (bytes, unreadable, abortCause) =>
        warnUnreadableBrokers(connection.id, unreadable, abortCause)
          .as(ReplicaSizes(bytes, unreadable))
      }
    }
  }

  private def runLogDirWaves(
      connection: ClusterConnection,
      waves: List[List[BrokerId]],
      parallelism: Int
  ): F[(Map[TopicPartition, Long], Set[BrokerId], Option[Throwable])] =
    Async[F].defer {
      val totals = mutable.HashMap.empty[TopicPartition, Long]
      val unreadable = mutable.HashSet.empty[BrokerId]

      waves.tailRecM {
        case Nil =>
          Right((totals.toMap, unreadable.toSet, Option.empty[Throwable])).pure[F]
        case wave :: rest =>
          wave.parTraverseN(parallelism)(queryBrokerLogDirs(connection, _)).map { outcomes =>
            outcomes.foreach {
              case (_, TopicLogDirs.BrokerLogDirOutcome.Readable(sizes)) =>
                TopicLogDirs.addAll(totals, sizes)
              case (
                    broker,
                    TopicLogDirs.BrokerLogDirOutcome.Unreadable(_) |
                    TopicLogDirs.BrokerLogDirOutcome.Failed(_)
                  ) =>
                val _ = unreadable.add(broker)
            }
            TopicLogDirs.classifyWaveAbort(outcomes) match {
              case Some(cause) if rest.nonEmpty =>
                rest.foreach(_.foreach { broker =>
                  val _ = unreadable.add(broker)
                })
                Right((totals.toMap, unreadable.toSet, Some(cause)))
              case _ =>
                Left(rest)
            }
          }
      }
    }

  private def queryBrokerLogDirs(
      connection: ClusterConnection,
      broker: BrokerId
  ): F[(BrokerId, TopicLogDirs.BrokerLogDirOutcome)] =
    logDirsOf(connection, broker).attempt.map {
      case Right(Right(sizes)) => broker -> TopicLogDirs.BrokerLogDirOutcome.Readable(sizes)
      case Right(Left(reason)) => broker -> TopicLogDirs.BrokerLogDirOutcome.Unreadable(reason)
      case Left(failure) => broker -> TopicLogDirs.BrokerLogDirOutcome.Failed(failure)
    }

  private def warnUnreadableBrokers(
      cluster: ClusterId,
      unreadable: Set[BrokerId],
      abortCause: Option[Throwable]
  ): F[Unit] = {
    def brokerList: String = unreadable.toList.map(_.value).sorted.mkString(", ")
    abortCause match {
      case Some(cause) =>
        safeLog(
          logger.warn(KafkaFutures.unwrap(cause))(
            s"cluster ${cluster.value} aborted describeLogDirs after a cluster-wide failure; " +
              s"brokers $brokerList will report no size"
          )
        )
      case None if unreadable.nonEmpty =>
        safeLog(
          logger.warn(
            s"cluster ${cluster.value} did not report log directories for brokers " +
              s"$brokerList; the topics stored there will report no size"
          )
        )
      case None => Async[F].unit
    }
  }

  private def logDirsOf(
      connection: ClusterConnection,
      broker: BrokerId
  ): F[Either[String, Map[TopicPartition, Long]]] =
    pool.run(connection, "describeLogDirs") { admin =>
      KafkaAdminSupport
        .awaitOptionalFuture {
          val brokerId = Integer.valueOf(broker.value)
          val result = admin.describeLogDirs(List(brokerId).asJava, new DescribeLogDirsOptions())
          Option(result).flatMap(r => Option(r.descriptions)).flatMap(map => Option(map.get(brokerId)))
        }
        .map {
          case Some(raw) => replicaSizesFromLogDirs(raw)
          case None => Left("broker was omitted from describeLogDirs response")
        }
    }

  private def describeConfigs(
      connection: ClusterConnection,
      topic: TopicName
  ): F[List[dom.TopicConfigEntry]] =
    pool.run(connection, "describeConfigs") { admin =>
      val resource = new ConfigResource(ConfigResource.Type.TOPIC, topic.value)
      val options = new DescribeConfigsOptions().includeSynonyms(true).includeDocumentation(true)

      KafkaAdminSupport
        .awaitOptionalFuture {
          val result = admin.describeConfigs(List(resource).asJava, options)
          Option(result).flatMap(r => Option(r.values)).flatMap(map => Option(map.get(resource)))
        }
        .map(_.flatMap(Option(_)).toList.flatMap(_.entries.asScala.toList.map(configEntry)))
    }

  private def cleanupPolicy(connection: ClusterConnection, topic: TopicName): F[Option[String]] =
    describeConfigs(connection, topic)
      .map(_.find(_.name == KafkaTopicMapping.CleanupPolicy).flatMap(_.value))
      .handleErrorWith { failure =>
        safeLog(
          logger.debug(KafkaFutures.unwrap(failure))(
            s"cluster ${connection.id.value} could not read ${KafkaTopicMapping.CleanupPolicy} for topic '${topic.value}'; " +
              "detail header will report none"
          )
        ).as(None)
      }

  /** Every topic's `cleanup.policy`, batched by `connection.admin.topicChunkSize`, for the topics each batch
    * could cover.
    */
  private def cleanupPolicies(
      connection: ClusterConnection,
      topics: List[TopicName]
  ): F[Map[TopicName, String]] =
    KafkaAdminSupport
      .runBatched(topics, math.max(1, connection.admin.topicChunkSize))(
        runBatch = batch =>
          pool
            .run(connection, "describeConfigs.batch") { admin =>
              KafkaAdminSupport.traverseFutures {
                val resources =
                  batch.map(topic => new ConfigResource(ConfigResource.Type.TOPIC, topic.value))
                val result = admin.describeConfigs(resources.asJava, new DescribeConfigsOptions())
                Option(result.values).map(_.asScala.toList).getOrElse(Nil)
              } { (resource, future) =>
                val rawName = Option(resource).flatMap(r => Option(r.name))
                KafkaTopicMapping.validateOptionalTopicName(rawName) match {
                  case Right(name) =>
                    KafkaFutures
                      .fromFuture(Async[F].pure(future))
                      .map(config => cleanupPolicyOf(config).map(name -> _))
                      .handleErrorWith { failure =>
                        if KafkaAdminSupport.isClusterWideAbort(failure) then Async[F].raiseError(failure)
                        else
                          safeLog(
                            logger.debug(KafkaFutures.unwrap(failure))(
                              s"the cleanup policy of '${name.value}' could not be read; its row reports none"
                            )
                          ).as(None)
                      }
                  case Left(reason) =>
                    warnMalformedTopicNames(connection.id, "describeConfigs.batch", List(rawName -> reason))
                      .as(Option.empty[(TopicName, String)])
                }
              }
            }
            .map(_.flatten),
        onAbort = (unwrapped, remaining) =>
          safeLog(
            logger.warn(unwrapped)(
              s"cluster ${connection.id.value} did not answer describeConfigs; " +
                s"aborting remaining $remaining batch(es) so rows report no cleanup policy"
            )
          ),
        onBatchFailure = (unwrapped, batchSize) =>
          safeLog(
            logger.debug(unwrapped)(
              s"cluster ${connection.id.value} did not answer describeConfigs for a batch of " +
                s"$batchSize topics; those rows report no cleanup policy"
            )
          )
      )
      .map(_._1)

  // ---------------------------------------------------------------------------------- plumbing

  private def partitionViews(
      cluster: ClusterId,
      topic: TopicName,
      infos: java.util.List[TopicPartitionInfo],
      offsets: OffsetBounds,
      sizes: ReplicaSizes = ReplicaSizes.unavailable
  ): F[List[dom.PartitionView]] = {
    val warnings = List.newBuilder[KafkaTopicMapping.MalformedPartition]
    val views = KafkaTopicMapping.collectPartitionViews(topic, infos, offsets, sizes, warnings)
    val dropped = warnings.result()
    if dropped.isEmpty then views.pure[F]
    else warnMalformed(cluster, dropped).as(views)
  }

  private def warnMalformed(
      cluster: ClusterId,
      warnings: List[KafkaTopicMapping.MalformedPartition]
  ): F[Unit] =
    warnings.traverse_ { warning =>
      safeLog(
        logger.warn(
          Map(
            "cluster.id" -> cluster.value,
            "topic" -> warning.topic.value,
            "partition" -> warning.partitionId.toString
          )
        )(s"dropping malformed partition metadata reported by broker: ${warning.error.message}")
      )
    }

  private def warnMalformedTopicNames(
      cluster: ClusterId,
      operation: String,
      malformed: List[(Option[String], String)]
  ): F[Unit] =
    malformed.traverse_ { case (raw, reason) =>
      safeLog(
        logger.warn(
          Map(
            "cluster.id" -> cluster.value,
            "operation" -> operation,
            "topic.raw" -> KafkaTopicMapping.sanitizeTopicDiagnostic(raw)
          )
        )(s"dropping malformed topic name reported by broker: $reason")
      )
    }

  private def safeLog(write: => F[Unit]): F[Unit] = KafkaAdminSupport.safeLog(write)

  private def withConnection[A](
      cluster: ClusterId,
      topic: Option[TopicName] = None
  )(call: ClusterConnection => F[A]): F[Either[dom.TopicError, A]] =
    KafkaAdminSupport.withConnectionF(lookup, logger, "read", KafkaTopicAdmin.topicError)(cluster, topic)(
      call
    )
}

object KafkaTopicAdmin {

  /** Builds a [[KafkaTopicAdmin]] resolving live [[ClusterConnection]] values asynchronously per call. */
  def fromLookup[F[_]: Async](
      pool: AdminClientPool[F],
      connections: ClusterId => F[Option[ClusterConnection]],
      internalPrefix: String,
      logger: StructuredLogger[F]
  ): KafkaTopicAdmin[F] =
    new KafkaTopicAdmin[F](pool, KafkaAdminSupport.ConnectionLookup(connections), internalPrefix, logger)

  /** The earliest and latest offset of each partition, whichever of the two calls answered. */
  final case class OffsetBounds(earliest: Map[TopicPartition, Long], latest: Map[TopicPartition, Long])

  object OffsetBounds {
    val empty: OffsetBounds = OffsetBounds(Map.empty, Map.empty)
  }

  /** What the brokers said about disk, and which brokers said nothing.
    *
    * The second field is why this is a type and not a `Map`. A partition's size is the sum over its replicas,
    * and a sum is only correct when every replica was counted; without the set of brokers that failed there
    * is no way to tell "this partition holds 40 MB" from "this partition holds 40 MB on the one broker of
    * three that answered".
    */
  final case class ReplicaSizes(bytes: Map[TopicPartition, Long], unreadableBrokers: Set[BrokerId]) {

    /** The partition's size, or `None` when nobody could have measured it. */
    def sizeOf(partition: TopicPartition, replicas: List[BrokerId]): Option[Long] =
      if replicas.exists(unreadableBrokers.contains) then None else bytes.get(partition)
  }

  object ReplicaSizes {
    val unavailable: ReplicaSizes = ReplicaSizes(Map.empty, Set.empty)
  }

  // Forwarding `private[infrastructure]` facades preserving existing test and internal signatures.

  private[infrastructure] def validateTopicName(raw: String): Either[String, TopicName] =
    KafkaTopicMapping.validateTopicName(raw)

  private[infrastructure] def parseTopicName(raw: String): Option[TopicName] =
    KafkaTopicMapping.parseTopicName(raw)

  private[infrastructure] def topicError(failure: Throwable, topic: Option[TopicName]): dom.TopicError =
    KafkaTopicMapping.topicError(failure, topic)

  private[infrastructure] def replicaSizesFromLogDirs(
      raw: java.util.Map[String, LogDirDescription]
  ): Either[String, Map[TopicPartition, Long]] =
    TopicLogDirs.replicaSizesFromLogDirs(raw)

  private[infrastructure] def mergeSizes(
      perBroker: Iterable[Map[TopicPartition, Long]]
  ): Map[TopicPartition, Long] =
    TopicLogDirs.mergeSizes(perBroker)

  private[infrastructure] def leadPartitions(description: TopicDescription): List[TopicPartition] =
    KafkaTopicMapping.leadPartitions(description)

  private[infrastructure] def leaderOf(info: TopicPartitionInfo): Option[Node] =
    KafkaTopicMapping.leaderOf(info)

  private[infrastructure] def partitionViewEither(
      topic: TopicName,
      info: TopicPartitionInfo,
      offsets: OffsetBounds,
      sizes: ReplicaSizes = ReplicaSizes.unavailable
  ): Either[ValidationError, dom.PartitionView] =
    KafkaTopicMapping.partitionViewEither(topic, info, offsets, sizes)

  private[infrastructure] def partitionView(
      topic: TopicName,
      info: TopicPartitionInfo,
      offsets: OffsetBounds,
      sizes: ReplicaSizes = ReplicaSizes.unavailable
  ): Option[dom.PartitionView] =
    KafkaTopicMapping.partitionView(topic, info, offsets, sizes)

  private[infrastructure] def cleanupPolicyOf(config: Config): Option[String] =
    KafkaTopicMapping.cleanupPolicyOf(config)

  private[infrastructure] def configEntry(
      raw: org.apache.kafka.clients.admin.ConfigEntry
  ): dom.TopicConfigEntry =
    KafkaTopicMapping.configEntry(raw)

  private[infrastructure] def configSource(
      raw: org.apache.kafka.clients.admin.ConfigEntry.ConfigSource
  ): dom.ConfigSource =
    KafkaTopicMapping.configSource(raw)
}
