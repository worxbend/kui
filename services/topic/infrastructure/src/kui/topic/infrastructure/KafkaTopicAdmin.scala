package kui.topic.infrastructure

import scala.annotation.tailrec
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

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
  ReplicaInfo,
  TopicDescription
}
import org.apache.kafka.common.config.{ConfigException, ConfigResource}
import org.apache.kafka.common.errors.{
  AuthenticationException,
  TimeoutException,
  UnknownTopicOrPartitionException
}
import org.apache.kafka.common.{Node, TopicCollection, TopicPartition, TopicPartitionInfo}
import org.typelevel.log4cats.StructuredLogger

import kui.kafka.admin.LogDir
import kui.kafka.{AdminClientPool, KafkaClientConfigurationFailure, KafkaErrorMapper, KafkaFutures}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.{BrokerId, ClusterId, PartitionId, TopicName, ValidationError}
import kui.topic.application.InternalTopics
import kui.topic.domain as dom
import kui.topic.domain.{ScrapeResult, TopicAdmin as TopicAdminPort}

/** The topic domain's `TopicAdmin` port, over the raw Kafka `Admin` client.
  *
  * This is the file the port's own scaladoc promises: "one exhaustively-matched file in `infrastructure`,
  * which is where every shape a real cluster produces gets a name". Kafka's vocabulary goes in — a `Node`
  * whose id is `-1` because the partition has no leader, a `KafkaFuture` per topic so that one unreadable
  * topic does not fail the other nine thousand — and the topic domain's vocabulary comes out.
  *
  * ==Why it does not go through `libs/kafka`==
  *
  * It should. The M2 plan's tasks TOP-002…TOP-005 put a `TopicAdmin` beside `ClusterAdmin` and `GroupAdmin`
  * in `libs/kafka`, so that the message service and the consumer service can reuse the same offset and
  * describe calls. That module was not built. Rather than leave the whole topic service unreachable waiting
  * for it, the Kafka calls live here, written against the same `AdminClientPool` that `libs/kafka` uses — so
  * the client lifecycle, the timeouts, the metrics and the reconnect handling are still the shared ones, and
  * only the four call shapes are local. Hoisting them later is a move, not a rewrite.
  *
  * ==Guarantees==
  *
  * Every method is total: a failure is a `TopicError`, never a raised exception. That is the port's contract
  * and `PortContractSuite` asserts it.
  *
  * @param connections
  *   turns a cluster id into connection material. `None` is `TopicError.ClusterNotFound`, which is a 404 at
  *   the edge and never an empty list.
  * @param internalPrefix
  *   `kui.topics.internalPrefix`. This adapter is the one place in the product that holds both halves of
  *   "internal" at once — Kafka's `isInternal` flag comes back on the wire here, and the prefix is pure
  *   configuration — so this is where [[InternalTopics.isInternal]] combines them, exactly once, for both the
  *   list and the detail page. Before this parameter existed the flag was passed through alone and the
  *   configured prefix did nothing at all: a cluster's `_schemas` or `__kui_config` sat in the operator's own
  *   topic list with no way to hide it.
  */
final class KafkaTopicAdmin[F[_]: Async](
    pool: AdminClientPool[F],
    connections: ClusterId => Option[ClusterConnection],
    internalPrefix: String,
    logger: StructuredLogger[F]
) extends TopicAdminPort[F] {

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
        offsets <- listOffsets(connection, collectLeadPartitions(described.values))
        // The one call that can answer "how much disk is this topic using". It is a per-broker call and
        // it is made once per scrape, not once per page view, which is what makes it affordable here and
        // not on the topic detail page.
        sizes <- replicaSizes(connection, described.values)
        // The list's cleanup column, in as few round trips as the batch size allows. One
        // `describeConfigs` per row is what made this field expensive enough that nobody added it: on ten
        // thousand topics that is ten thousand calls for one string each. Batched at `ConfigBatch` = 200, it
        // is fifty.
        policies <- cleanupPolicies(connection, described.keys.toList)
        result <- {
          val warnings = List.newBuilder[MalformedPartition]
          val rows = List.newBuilder[dom.TopicSummary]
          described.iterator.foreach { case (name, description) =>
            val partitions = collectPartitionViews(name, description.partitions, offsets, sizes, warnings)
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
          val incomplete = listings.keySet.diff(described.keySet).map(_ -> UnreadableTopic).toMap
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
        // The Settings tab reads the whole configuration; the detail header needs exactly one key of
        // it, and asking for it here is what lets the header say "compact" without the user opening
        // another tab. A configuration KUI may not read costs the header that one field and nothing
        // else, which is why this is an `attempt`-shaped read rather than a second failure mode.
        policy <- cleanupPolicy(connection, topic)
        partitions <- partitionViews(cluster, topic, described.partitions, offsets)
      } yield dom.TopicDetail.of(
        name = topic,
        isInternal = InternalTopics.isInternal(topic, described.isInternal, internalPrefix),
        partitions = partitions,
        cleanupPolicy = policy,
        // Segment counts come from `describeLogDirs`, which is a per-broker call over every partition
        // on the cluster. It is not worth a topic page's latency, and a number that is sometimes there
        // and sometimes not is worse than one that is honestly absent.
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
      // vanish with the tab they are not. The port's own scaladoc requires this, and it is the one
      // place in the adapter where a typed failure is deliberately turned back into a value.
      case Left(dom.TopicError.Forbidden(detail)) =>
        dom.TopicConfigView.NotPermitted(detail).asRight[dom.TopicError].pure[F].widen
      case other => other.pure[F]
    }

  // ---------------------------------------------------------------------------------- Kafka calls

  private def listTopics(connection: ClusterConnection): F[Map[TopicName, Boolean]] =
    pool
      .run(connection, "listTopics") { admin =>
        KafkaFutures
          .fromFuture(Async[F].delay(admin.listTopics(new ListTopicsOptions().listInternal(true)).listings()))
          .map(_.asScala.toList)
      }
      .flatMap { listings =>
        val valid = Map.newBuilder[TopicName, Boolean]
        val malformed = List.newBuilder[Option[String]]
        listings.foreach { listing =>
          val rawName = Option(listing).flatMap(entry => Option(entry.name))
          rawName.flatMap(TopicName.from(_).toOption) match {
            case Some(name) =>
              val _ = valid.addOne(name -> listing.isInternal)
            case None =>
              val _ = malformed.addOne(rawName)
          }
        }
        val result = valid.result()
        val dropped = malformed.result()
        if dropped.isEmpty then result.pure[F]
        else warnMalformedTopicNames(connection.id, "listTopics", dropped).as(result)
      }

  /** Every topic, one future each, so that a topic KUI may not describe becomes a row in `incomplete` rather
    * than the failure of the whole list.
    *
    * `topicNameValues` and not `all`: `all` is a single future that fails if any one topic fails, which would
    * turn one unauthorized topic into an empty topics screen.
    */
  private def describeTopics(
      connection: ClusterConnection,
      names: List[TopicName]
  ): F[Map[TopicName, TopicDescription]] =
    if names.isEmpty then Map.empty[TopicName, TopicDescription].pure[F]
    else
      names
        .grouped(DescribeBatch)
        .toList
        .flatTraverse { batch =>
          pool.run(connection, "describeTopics") { admin =>
            KafkaAdminSupport.traverseFutures {
              val result =
                admin.describeTopics(TopicCollection.ofTopicNames(batch.map(_.value).asJava))
              Option(result.topicNameValues).map(_.asScala.toList).getOrElse(Nil)
            } { (raw, future) =>
              parseTopicName(raw) match {
                case Some(name) =>
                  KafkaFutures
                    .fromNullableFuture(Async[F].pure(future))
                    .map(_.map(name -> _))
                    .handleErrorWith { failure =>
                      if KafkaErrorMapper.suppressible(failure).isDefined then
                        logger
                          .debug(KafkaFutures.unwrap(failure))(
                            s"topic '${name.value}' could not be described and is reported as incomplete"
                          )
                          .as(None)
                      else Async[F].raiseError(failure)
                    }
                case None =>
                  warnMalformedTopicNames(connection.id, "describeTopics", List(Option(raw)))
                    .as(Option.empty[(TopicName, TopicDescription)])
              }
            }
          }
        }
        .map(_.flatten.toMap)

  private def describeOne(connection: ClusterConnection, topic: TopicName): F[TopicDescription] =
    pool.run(connection, "describeTopic") { admin =>
      def missingTopic: F[TopicDescription] =
        Async[F].raiseError(
          new UnknownTopicOrPartitionException(
            s"topic '${topic.value}' was not returned by describeTopics"
          )
        )

      Async[F].uncancelable { poll =>
        Async[F]
          .delay {
            val result = admin.describeTopics(TopicCollection.ofTopicNames(List(topic.value).asJava))
            Option(result).flatMap(r => Option(r.topicNameValues)).flatMap(m => Option(m.get(topic.value)))
          }
          .flatMap {
            case None => missingTopic
            case Some(future) =>
              poll(KafkaFutures.fromNullableFuture(Async[F].pure(future)))
                .onCancel(Async[F].delay {
                  if !future.isDone then {
                    val _ = future.cancel(true)
                  }
                })
                .flatMap {
                  case Some(description) => description.pure[F]
                  case None => missingTopic
                }
          }
      }
    }

  /** The earliest and latest offset of every partition given, in one round trip per bound.
    *
    * A failure here costs the counts and not the page: a topic list whose message counts are blank is
    * readable, and one that failed to render is not. So this returns what it managed to read.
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
    KafkaAdminSupport.runBatched(partitions, OffsetBatch)(
      runBatch = batch =>
        pool.run(connection, operation) { admin =>
          KafkaFutures
            .fromFuture(
              Async[F].delay {
                val request =
                  new java.util.HashMap[TopicPartition, OffsetSpec](math.max(16, (batch.size * 4) / 3 + 1))
                batch.foreach { partition =>
                  val _ = request.put(partition, spec)
                }
                admin.listOffsets(request).all()
              }
            )
            .map(_.asScala.iterator.map { case (partition, info) => partition -> info.offset }.toList)
        },
      onAbort = (unwrapped, remaining) =>
        logger.warn(unwrapped)(
          s"cluster ${connection.id.value} did not answer $operation; " +
            s"aborting remaining $remaining batch(es) so message counts will be absent"
        ),
      onBatchFailure = (unwrapped, _) =>
        logger.warn(unwrapped)(
          s"cluster ${connection.id.value} did not answer $operation; message counts will be absent"
        )
    )

  /** How many bytes each topic-partition occupies on disk, read from the brokers' log directories.
    *
    * `describeLogDirs` is the only Kafka call that reports a size, and it reports it per replica: the same
    * partition is listed once by every broker that stores a copy. The sizes are summed, so a topic with three
    * replicas reports the disk all three copies occupy together — the figure an operator sizing a cluster
    * needs, and the one the reference products show.
    *
    * One call per broker, bounded by the cluster's own `admin.parallelism`, because a single call covering
    * every broker is stalled by one slow disk and its timeout then loses every broker's figures
    * (`research/kafka/admin-capabilities.md` §1, "Log dirs"). A broker that does not answer is not silently
    * dropped: it comes back in `unreadableBrokers`, and every partition with a replica there reports no size
    * at all rather than the sum of the copies that did answer, which would be a real number that is too
    * small.
    *
    * The brokers to ask are taken from the replica assignments already in hand, so this adds no
    * `describeCluster` round trip and asks only brokers that actually store something.
    */
  private def replicaSizes(
      connection: ClusterConnection,
      descriptions: Iterable[TopicDescription]
  ): F[ReplicaSizes] = {
    val brokerIds = Set.newBuilder[Int]
    descriptions.iterator.foreach { description =>
      Option(description.partitions).foreach { partitions =>
        partitions.asScala.iterator.foreach { info =>
          Option(info).flatMap(i => Option(i.replicas)).foreach { replicas =>
            replicas.asScala.iterator.foreach { node =>
              Option(node).foreach { present =>
                val id = present.id
                if id >= 0 then {
                  val _ = brokerIds.addOne(id)
                }
              }
            }
          }
        }
      }
    }
    val brokers = brokerIds.result().toList.sorted.map(BrokerId.unsafe)

    if brokers.isEmpty then ReplicaSizes.unavailable.pure[F]
    else {
      val parallelism = math.max(1, connection.admin.parallelism)
      val waves = brokers.grouped(parallelism).toList

      (waves, List.empty[Map[TopicPartition, Long]], Set.empty[BrokerId], Option.empty[Throwable])
        .tailRecM {
          case (Nil, collected, unreadable, abortCause) =>
            Right((collected, unreadable, abortCause)).pure[F]

          case (wave :: rest, collected, unreadable, _) =>
            wave
              .parTraverseN(parallelism) { broker =>
                logDirsOf(connection, broker).attempt.map {
                  case Right(Right(sizes)) => broker -> BrokerLogDirOutcome.Readable(sizes)
                  case Right(Left(reason)) => broker -> BrokerLogDirOutcome.Unreadable(reason)
                  case Left(failure) => broker -> BrokerLogDirOutcome.Failed(failure)
                }
              }
              .map { outcomes =>
                val waveSizes = outcomes.collect { case (_, BrokerLogDirOutcome.Readable(sizes)) => sizes }
                val waveUnreadable = outcomes.collect {
                  case (broker, BrokerLogDirOutcome.Unreadable(_) | BrokerLogDirOutcome.Failed(_)) => broker
                }
                val permanentAbort = outcomes.collectFirst {
                  case (_, BrokerLogDirOutcome.Failed(failure))
                      if KafkaAdminSupport.isClusterWidePermanent(failure) =>
                    failure
                }
                val allWaveReconnectOrTimeout =
                  outcomes.nonEmpty && outcomes.forall {
                    case (_, BrokerLogDirOutcome.Failed(failure)) =>
                      KafkaAdminSupport.isReconnectOrTimeout(failure)
                    case _ => false
                  }
                val reconnectAbort =
                  if allWaveReconnectOrTimeout then
                    outcomes.collectFirst { case (_, BrokerLogDirOutcome.Failed(failure)) => failure }
                  else None
                val abortFailure = permanentAbort.orElse(reconnectAbort)

                val nextCollected = collected ++ waveSizes
                val nextUnreadable = unreadable ++ waveUnreadable

                abortFailure match {
                  case Some(cause) if rest.nonEmpty =>
                    val skippedBrokers = rest.flatten
                    Right((nextCollected, nextUnreadable ++ skippedBrokers, Some(cause)))
                  case _ =>
                    Left((rest, nextCollected, nextUnreadable, None))
                }
              }
        }
        .flatMap { case (collected, unreadable, abortCause) =>
          val warn =
            abortCause match {
              case Some(cause) =>
                logger.warn(KafkaFutures.unwrap(cause))(
                  s"cluster ${connection.id.value} aborted describeLogDirs after a cluster-wide failure; " +
                    s"brokers ${unreadable.toList.map(_.value).sorted.mkString(", ")} will report no size"
                )
              case None if unreadable.nonEmpty =>
                logger.warn(
                  s"cluster ${connection.id.value} did not report log directories for brokers " +
                    s"${unreadable.toList.map(_.value).sorted.mkString(", ")}; the topics stored there " +
                    "will report no size"
                )
              case None => Async[F].unit
            }

          warn.as(ReplicaSizes(mergeSizes(collected), unreadable))
        }
    }
  }

  /** One broker's non-future replica sizes across all its log directories. `descriptions()` and not
    * `allDescriptions()`, so that a broker answering for itself is not lost to another broker's failure.
    *
    * Returns `Left(reason)` (without invalidating the pooled client) when the broker was omitted from the
    * response, returned a null map/entry, reported a log-directory error (e.g. `KafkaStorageException`), or
    * reported a negative replica size.
    */
  private def logDirsOf(
      connection: ClusterConnection,
      broker: BrokerId
  ): F[Either[String, Map[TopicPartition, Long]]] =
    pool.run(connection, "describeLogDirs") { admin =>
      Async[F].uncancelable { poll =>
        Async[F]
          .delay {
            val brokerId = Integer.valueOf(broker.value)
            val result =
              admin.describeLogDirs(List(brokerId).asJava, new DescribeLogDirsOptions())
            Option(result).flatMap(r => Option(r.descriptions)).flatMap(map => Option(map.get(brokerId)))
          }
          .flatMap {
            case Some(future) =>
              poll(KafkaFutures.fromFuture(Async[F].pure(future)))
                .onCancel(Async[F].delay {
                  if !future.isDone then {
                    val _ = future.cancel(true)
                  }
                })
                .map(replicaSizesFromLogDirs)
            case None =>
              Async[F].pure(Left("broker was omitted from describeLogDirs response"))
          }
      }
    }

  private def describeConfigs(
      connection: ClusterConnection,
      topic: TopicName
  ): F[List[dom.TopicConfigEntry]] =
    pool.run(connection, "describeConfigs") { admin =>
      val resource = new ConfigResource(ConfigResource.Type.TOPIC, topic.value)
      val options = new DescribeConfigsOptions().includeSynonyms(true).includeDocumentation(true)

      KafkaFutures
        .fromFuture(Async[F].delay(admin.describeConfigs(List(resource).asJava, options).all()))
        .map(_.asScala.get(resource).toList.flatMap(_.entries.asScala.toList.map(configEntry)))
    }

  private def cleanupPolicy(connection: ClusterConnection, topic: TopicName): F[Option[String]] =
    describeConfigs(connection, topic)
      .map(_.find(_.name == CleanupPolicy).flatMap(_.value))
      .handleErrorWith { failure =>
        logger
          .debug(KafkaFutures.unwrap(failure))(
            s"cluster ${connection.id.value} could not read $CleanupPolicy for topic '${topic.value}'; " +
              "detail header will report none"
          )
          .as(None)
      }

  /** Every topic's `cleanup.policy`, batched, for the topics the batch could cover.
    *
    * ==Batched, and one future per topic inside each batch==
    *
    * `describeConfigs` takes a collection of resources, and its `values` map gives a future per resource, so
    * this borrows [[describeTopics]]'s shape for the same reason: a topic KUI may see and may not describe
    * costs that topic's policy and not the whole batch. Reconnect-class failures escape `pool.run` so the
    * pool invalidates the broken client and remaining batches are short-circuited instead of multiplying
    * timeouts across batches. Either way the rows are still returned with `cleanupPolicy = None`, because a
    * scrape that dropped its rows over a cosmetic column would be a worse answer than the em dash.
    *
    * No synonyms and no documentation: this asks for one key of each topic's configuration and the Settings
    * tab's own read is what needs the rest. Including them here would multiply the size of a response
    * covering two hundred topics for two fields nothing on the list renders.
    */
  private def cleanupPolicies(
      connection: ClusterConnection,
      topics: List[TopicName]
  ): F[Map[TopicName, String]] =
    KafkaAdminSupport
      .runBatched(topics, ConfigBatch)(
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
                rawName.flatMap(TopicName.from(_).toOption) match {
                  case Some(name) =>
                    KafkaFutures
                      .fromFuture(Async[F].pure(future))
                      .map(config => cleanupPolicyOf(config).map(name -> _))
                      .handleErrorWith { failure =>
                        if KafkaAdminSupport.isClusterWideAbort(failure) then Async[F].raiseError(failure)
                        else
                          logger
                            .debug(KafkaFutures.unwrap(failure))(
                              s"the cleanup policy of '${name.value}' could not be read; its row reports none"
                            )
                            .as(None)
                      }
                  case None =>
                    warnMalformedTopicNames(connection.id, "describeConfigs.batch", List(rawName))
                      .as(Option.empty[(TopicName, String)])
                }
              }
            }
            .map(_.flatten),
        onAbort = (unwrapped, remaining) =>
          logger.warn(unwrapped)(
            s"cluster ${connection.id.value} did not answer describeConfigs; " +
              s"aborting remaining $remaining batch(es) so rows report no cleanup policy"
          ),
        onBatchFailure = (unwrapped, batchSize) =>
          logger.debug(unwrapped)(
            s"cluster ${connection.id.value} did not answer describeConfigs for a batch of " +
              s"$batchSize topics; those rows report no cleanup policy"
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
    val warnings = List.newBuilder[MalformedPartition]
    val views = collectPartitionViews(topic, infos, offsets, sizes, warnings)
    val dropped = warnings.result()
    if dropped.isEmpty then views.pure[F]
    else warnMalformed(cluster, dropped).as(views)
  }

  private def warnMalformed(cluster: ClusterId, warnings: List[MalformedPartition]): F[Unit] =
    warnings.traverse_ { warning =>
      logger.warn(
        Map(
          "cluster.id" -> cluster.value,
          "topic" -> warning.topic.value,
          "partition" -> warning.partitionId.toString
        )
      )(s"dropping malformed partition metadata reported by broker: ${warning.error.message}")
    }

  private def warnMalformedTopicNames(
      cluster: ClusterId,
      operation: String,
      malformed: List[Option[String]]
  ): F[Unit] =
    malformed.traverse_ { raw =>
      logger.warn(
        Map(
          "cluster.id" -> cluster.value,
          "operation" -> operation,
          "topic.raw" -> sanitizeTopicDiagnostic(raw)
        )
      )(s"dropping malformed topic name reported by broker: ${malformedTopicReason(raw)}")
    }

  /** Resolves the cluster, runs the call, logs the original exception with its stack trace, and turns
    * anything thrown into a `TopicError`.
    */
  private def withConnection[A](
      cluster: ClusterId,
      topic: Option[TopicName] = None
  )(call: ClusterConnection => F[A]): F[Either[dom.TopicError, A]] =
    KafkaAdminSupport.withConnection(connections, logger, "read", KafkaTopicAdmin.topicError)(cluster, topic)(
      call
    )
}

object KafkaTopicAdmin {

  /** How many topics are described in one admin request.
    *
    * Kafka answers a `describeTopics` of ten thousand names in a single response that the broker has to build
    * in memory, and a request big enough to matter is also a request big enough to time out as a whole.
    * Batching is what turns one all-or-nothing call into a sequence whose failures are localised.
    */
  private val DescribeBatch: Int = 500

  /** The same, for partitions: a cluster with ten thousand topics has far more partitions than topics. */
  private val OffsetBatch: Int = 2000

  /** How many topics' configurations are asked for in one `describeConfigs`.
    *
    * Smaller than [[DescribeBatch]] because a config response carries every key of every topic in it, which
    * is two orders of magnitude more bytes per topic than a description. The number that matters is that it
    * is not one: the reason the list's cleanup column did not exist is that a call per row is a call per row.
    */
  private val ConfigBatch: Int = 200

  private val CleanupPolicy: String = "cleanup.policy"

  /** The sentence shown against a topic that could not be described. Display text, one sentence, safe to show
    * a user — `ScrapeResult.incomplete`'s contract.
    */
  private val UnreadableTopic: String =
    "this topic could not be described; KUI may not be authorized to read it, or it was deleted during " +
      "the scrape"

  private[infrastructure] def parseTopicName(raw: String): Option[TopicName] =
    Option(raw).flatMap(TopicName.from(_).toOption)

  private def sanitizeTopicDiagnostic(raw: Option[String]): String =
    raw match {
      case None => "<null>"
      case Some(value) =>
        val cleaned = value.map(ch => if Character.isISOControl(ch) then '?' else ch)
        if cleaned.length <= 128 then cleaned else s"${cleaned.take(128)}...(${cleaned.length} chars)"
    }

  private def malformedTopicReason(raw: Option[String]): String =
    raw match {
      case None => "broker reported a null topic name"
      case Some(value) if value.isEmpty => "topic name must not be empty"
      case Some(value) if value == "." || value == ".." => "topic name must not be '.' or '..'"
      case Some(value) if value.length > 249 =>
        s"topic name length (${value.length}) exceeds 249 characters"
      case Some(_) => "topic name contains characters outside [a-zA-Z0-9._-]"
    }

  /** @param topic
    *   the topic the call was about, when it was about one. It is what lets `UnknownTopicOrPartition` become
    *   a `NotFound` that names the topic the user asked for; a scrape is about no topic in particular, so the
    *   same exception there is reported as an unreachable cluster rather than as a 404 for a name nobody
    *   typed.
    */
  private[infrastructure] def topicError(failure: Throwable, topic: Option[TopicName]): dom.TopicError = {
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
    * three that answered". The first is a fact and the second is an understatement that looks like a fact.
    */
  final case class ReplicaSizes(bytes: Map[TopicPartition, Long], unreadableBrokers: Set[BrokerId]) {

    /** The partition's size, or `None` when nobody could have measured it.
      *
      * `None` in three situations, all of them honest: a replica sits on a broker that did not answer, the
      * whole call was never made or failed everywhere, or the partition appeared in no directory listing at
      * all — which is what a replica on an offline disk looks like, since the directory carrying it reports
      * an error instead of its contents.
      */
    def sizeOf(partition: TopicPartition, replicas: List[BrokerId]): Option[Long] =
      if replicas.exists(unreadableBrokers.contains) then None else bytes.get(partition)
  }

  object ReplicaSizes {

    /** No sizes and no named failure: what a scrape uses before it has asked, and what the pure conversions
      * are tested against.
      */
    val unavailable: ReplicaSizes = ReplicaSizes(Map.empty, Set.empty)
  }

  private enum BrokerLogDirOutcome {
    case Readable(sizes: Map[TopicPartition, Long])
    case Unreadable(reason: String)
    case Failed(failure: Throwable)
  }

  final private case class MalformedPartition(
      topic: TopicName,
      partitionId: Int,
      error: ValidationError
  )

  private def collectPartitionViews(
      topic: TopicName,
      infos: java.util.List[TopicPartitionInfo],
      offsets: OffsetBounds,
      sizes: ReplicaSizes,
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

  private[infrastructure] def replicaSizesFromLogDirs(
      raw: java.util.Map[String, LogDirDescription]
  ): Either[String, Map[TopicPartition, Long]] =
    Option(raw) match {
      case None => Left("broker returned a null log-directory map")
      case Some(dirs) =>
        val totals = mutable.HashMap.empty[TopicPartition, Long]
        val dirIter = dirs.values.iterator

        @tailrec
        def visitDirs(): Either[String, Map[TopicPartition, Long]] =
          if !dirIter.hasNext then Right(totals.toMap)
          else
            Option(dirIter.next()) match {
              case None => Left("broker reported a null log-directory description")
              case Some(description) =>
                Option(description.error) match {
                  case Some(dirError) =>
                    Left(
                      s"broker reported an unreadable log directory (${KafkaAdminSupport.describe(dirError)})"
                    )
                  case None =>
                    Option(description.replicaInfos) match {
                      case None => visitDirs()
                      case Some(replicas) =>
                        visitReplicas(replicas.entrySet.iterator) match {
                          case Left(reason) => Left(reason)
                          case Right(()) => visitDirs()
                        }
                    }
                }
            }

        @tailrec
        def visitReplicas(
            repIter: java.util.Iterator[java.util.Map.Entry[TopicPartition, ReplicaInfo]]
        ): Either[String, Unit] =
          if !repIter.hasNext then Right(())
          else
            Option(repIter.next()) match {
              case None => Left("broker reported a null replica entry in log directory")
              case Some(entry) =>
                (Option(entry.getKey), Option(entry.getValue)) match {
                  case (None, _) => Left("broker reported a null partition key in log directory")
                  case (_, None) => Left("broker reported a null replica info in log directory")
                  case (Some(partition), Some(info)) =>
                    if info.isFuture then visitReplicas(repIter)
                    else if info.size < 0L then Left("broker reported a negative replica size")
                    else {
                      val current = totals.get(partition) match {
                        case Some(existing) => existing
                        case None => 0L
                      }
                      totals(partition) = current + info.size
                      visitReplicas(repIter)
                    }
                }
            }

        visitDirs()
    }

  private def mergeSizes(
      perBroker: Iterable[Map[TopicPartition, Long]]
  ): Map[TopicPartition, Long] = {
    val iter = perBroker.iterator
    if !iter.hasNext then Map.empty
    else {
      val first = iter.next()
      if !iter.hasNext then first
      else {
        val totals = mutable.HashMap.empty[TopicPartition, Long]
        totals.sizeHint(first.size)
        first.foreach { case (partition, bytes) =>
          totals(partition) = bytes
        }
        while iter.hasNext do
          iter.next().foreach { case (partition, bytes) =>
            val current = totals.get(partition) match {
              case Some(existing) => existing
              case None => 0L
            }
            totals(partition) = current + bytes
          }
        totals.toMap
      }
    }
  }

  /** Sums the replica entries of every directory by topic-partition.
    *
    * Future replicas are excluded. A `isFuture` entry is a second copy being written by an in-progress
    * `alterReplicaLogDirs` move, and counting it would report a partition as twice its size for as long as
    * the move runs.
    */
  private[infrastructure] def sizesOf(dirs: List[LogDir]): Map[TopicPartition, Long] = {
    val totals = mutable.HashMap.empty[TopicPartition, Long]
    dirs.iterator.foreach { dir =>
      dir.replicas.iterator.foreach { replica =>
        if !replica.isFuture then {
          val key = new TopicPartition(replica.topic.value, replica.partition.value)
          val current = totals.get(key) match {
            case Some(existing) => existing
            case None => 0L
          }
          totals(key) = current + replica.sizeBytes
        }
      }
    }
    totals.toMap
  }

  /** The partitions of a topic that have a leader, as Kafka's own key type. */
  private[infrastructure] def leadPartitions(description: TopicDescription): List[TopicPartition] =
    Option(description.partitions).toList.flatMap(
      _.asScala.iterator
        .filter(info => Option(info).exists(i => leaderOf(i).isDefined))
        .map(info => new TopicPartition(description.name, info.partition))
        .toList
    )

  private def collectLeadPartitions(descriptions: Iterable[TopicDescription]): List[TopicPartition] = {
    val out = List.newBuilder[TopicPartition]
    descriptions.iterator.foreach { description =>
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
    out.result()
  }

  /** A partition's leader, with Kafka's two ways of saying "there isn't one" folded into `None`.
    *
    * `null` and a `Node` whose id is `-1` (`Node.noNode`) both mean leaderless, and code that checks only one
    * of them reports broker `-1` as the leader of an offline partition.
    */
  private[infrastructure] def leaderOf(info: TopicPartitionInfo): Option[Node] =
    Option(info.leader).filter(_.id >= 0)

  /** One partition, in the domain's words, or nothing when the cluster described something impossible.
    *
    * `PartitionView.from` can refuse: a replica listed twice, an in-sync replica that is not a replica, a
    * leader that is not one of the replicas, an earliest offset after the latest. Every one of those is a
    * statement no healthy broker makes, and each has an invariant precisely because rendering it would put a
    * number on a screen that cannot be true — "more replicas in sync than exist" is the example the
    * invariant's own message gives.
    *
    * So a refusal drops that one partition rather than raising. Dropping is visible (the partition table is
    * short and the count beside it does not match) and raising is not (the whole topic list would blank over
    * one bad row). Neither is good; the visible one is the one an operator can act on.
    */
  private[infrastructure] def partitionViewEither(
      topic: TopicName,
      info: TopicPartitionInfo,
      offsets: OffsetBounds,
      sizes: ReplicaSizes = ReplicaSizes.unavailable
  ): Either[ValidationError, dom.PartitionView] = {
    val key = new TopicPartition(topic.value, info.partition)
    for {
      // The ids are validated, never `unsafe`-wrapped: they are untrusted broker metadata, and a negative
      // partition id or a `Node.noNode()` (id -1) in the replica set would otherwise reach the wire as a
      // value `Decoder[PartitionId]` / `Decoder[BrokerId]` refuse downstream.
      partition <- PartitionId.from(info.partition)
      leader <- leaderOf(info).traverse(node => BrokerId.from(node.id))
      replicas <- brokerIds("replicas", info.replicas)
      inSync <- brokerIds("isr", info.isr)
      view <- dom.PartitionView.from(
        partition = partition,
        leader = leader,
        replicas = replicas,
        inSync = inSync,
        // Offsets only where there is a leader. A leaderless partition cannot answer a `listOffsets`,
        // and the invariant rejects one that carries offsets anyway — which is how a number nobody
        // could have measured is kept off a screen.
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
    Option(nodes)
      .toRight(ValidationError.Invariant(field, "the broker reported no list"))
      .flatMap(
        _.asScala.toList.traverse(node =>
          Option(node)
            .toRight(ValidationError.Invariant(field, "the broker reported an absent node"))
            .flatMap(present => BrokerId.from(present.id))
        )
      )

  private[infrastructure] def partitionView(
      topic: TopicName,
      info: TopicPartitionInfo,
      offsets: OffsetBounds,
      sizes: ReplicaSizes = ReplicaSizes.unavailable
  ): Option[dom.PartitionView] =
    partitionViewEither(topic, info, offsets, sizes).toOption

  /** One topic's `cleanup.policy`, out of the configuration the broker reported for it.
    *
    * `None` for a key the broker did not report and for one it reported without a value. Never a default
    * substituted here: `delete` is Kafka's default and writing it in would turn "KUI could not read this
    * topic's configuration" into a confident statement about a topic whose policy might be `compact`, which
    * is the difference between a topic that keeps its records and one that does not.
    */
  private[infrastructure] def cleanupPolicyOf(config: Config): Option[String] =
    Option(config.get(CleanupPolicy)).flatMap(entry => Option(entry.value))

  /** Kafka's `ConfigEntry` in the topic domain's words, synonyms included.
    *
    * The synonyms are the point. `TopicConfigEntry.defaultValue` derives the default from the synonym whose
    * source is `DEFAULT_CONFIG` rather than storing it, so "is this setting overridden" is answered from what
    * the broker reported instead of from a table KUI would have to keep in step with every Kafka release.
    *
    * Sensitive entries have both their own value and every synonym value stripped at ingestion so a broker
    * that echoes sensitive values or synonyms can never smuggle credentials into the domain layer.
    */
  private[infrastructure] def configEntry(
      raw: org.apache.kafka.clients.admin.ConfigEntry
  ): dom.TopicConfigEntry = {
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

  private[infrastructure] def configSource(
      raw: org.apache.kafka.clients.admin.ConfigEntry.ConfigSource
  ): dom.ConfigSource = {
    import org.apache.kafka.clients.admin.ConfigEntry.ConfigSource as Kafka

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
