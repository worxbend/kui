package kui.kafka.admin

import java.time.Instant
import java.util.concurrent.TimeoutException as JavaTimeoutException

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*

import cats.effect.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{DescribeClusterOptions, DescribeConfigsOptions, DescribeLogDirsOptions}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.{
  ClusterAuthorizationException,
  InvalidRequestException,
  UnknownTopicOrPartitionException,
  UnsupportedVersionException
}
import org.typelevel.log4cats.Logger

import kui.kafka.*
import kui.kernel.BrokerId
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{InfrastructureError, KuiError}

/** `ClusterAdmin` over the raw `Admin` client, through `AdminClientPool`.
  *
  * The plumbing lives here and the rules live in `AdminConversions`, which is where the `null`s that mean
  * "electing", the `-1`s that mean "not reported" and the sensitive values that must stay absent are handled
  * — and where they are tested.
  */
object KafkaClusterAdmin {

  /** The `inter.broker.protocol.version` broker setting, the fallback version source. */
  private val InterBrokerProtocolVersion: String = "inter.broker.protocol.version"

  /** The finalized feature that carries a KRaft cluster's metadata level. */
  private val MetadataVersionFeature: String = "metadata.version"

  private val DeleteTopicEnable: String = "delete.topic.enable"

  private enum BrokerLogDirOutcome {
    case Succeeded(broker: BrokerId, dirs: List[LogDir])
    case Suppressed(broker: BrokerId, reason: SkipReason)
    case Failed(broker: BrokerId, failure: Throwable)
  }

  def apply[F[_]: Async](
      pool: AdminClientPool[F],
      log: Option[Logger[F]] = None
  ): ClusterAdmin[F] = new Impl[F](pool, log)

  final private class Impl[F[_]: Async](pool: AdminClientPool[F], log: Option[Logger[F]])
      extends ClusterAdmin[F] {

    // ---------------------------------------------------------------- describeCluster

    def describeCluster(
        connection: ClusterConnection
    ): F[Either[KuiError, ClusterDescription]] =
      describeClusterWith(connection, includeAuthorizedOperations = true)
        .recoverWith {
          // A broker older than 2.3 does not know the option. This is the one retry in the whole
          // module, and it is a capability downgrade rather than a failure retry: the second call
          // asks a smaller question, not the same question again.
          case failure if isUnsupported(failure) =>
            logged(_.debug(s"cluster ${connection.id.value} does not support authorized operations")) >>
              describeClusterWith(connection, includeAuthorizedOperations = false)
        }
        .attemptMapped("describeCluster", connection)

    private def describeClusterWith(
        connection: ClusterConnection,
        includeAuthorizedOperations: Boolean
    ): F[ClusterDescription] =
      pool.run(connection, "describeCluster") { admin =>
        val result = admin.describeCluster(
          new DescribeClusterOptions().includeAuthorizedOperations(includeAuthorizedOperations)
        )

        for {
          nodes <- KafkaFutures.fromFuture[F, java.util.Collection[org.apache.kafka.common.Node]](
            Async[F].delay(result.nodes)
          )
          controller <- KafkaFutures.fromNullableFuture(Async[F].delay(result.controller))
          clusterId <- KafkaFutures.fromNullableFuture(Async[F].delay(result.clusterId))
          operations <-
            if includeAuthorizedOperations then
              KafkaFutures.fromNullableFuture(Async[F].delay(result.authorizedOperations))
            else Async[F].pure(None)
        } yield AdminConversions.clusterDescription(
          clusterId.orNull,
          controller.orNull,
          nodes,
          operations.orNull
        )
      }

    // ---------------------------------------------------------------- version

    def version(connection: ClusterConnection): F[Either[KuiError, BrokerVersion]] =
      fromFeatures(connection).flatMap {
        case Left(failure) if isReconnect(failure) =>
          Async[F].pure(Left(KafkaErrorMapper.map("describeFeatures", failure, apiTimeout(connection))))
        case Left(_) => fromBrokerConfig(connection)
        case Right(detected) =>
          announceDetected(connection, detected).fold(fromBrokerConfig(connection))(_.map(Right(_)))
      }

    /** Announces a version that `describeFeatures` settled, or `None` when the broker config has to be asked.
      *
      * A level newer than KUI's table still yields a version — the highest release the table knows, as a
      * lower bound. The WARN says so, and the broker-config fallback is not taken: since Kafka 4.0 removed
      * `inter.broker.protocol.version` it would answer nothing on exactly the clusters that reach this case.
      * No finalized `metadata.version` at all is a pre-3.0 cluster, where the broker config is the only
      * source there has ever been. Shared by `version` and `capabilities` so the two cannot drift.
      */
    private def announceDetected(
        connection: ClusterConnection,
        detected: BrokerVersion
    ): Option[F[BrokerVersion]] =
      if detected.source == VersionSource.FeaturesAtLeast then
        Some(announceNewerMetadataLevel(connection, detected))
      else if detected.version.isDefined then Some(announce(connection, detected))
      else None

    /** The broker whose configuration speaks for the cluster: the controller, or the lowest-numbered node
      * when the cluster has no controller right now.
      */
    private def primaryNode(description: ClusterDescription): Option[KafkaNode] =
      description.controller.orElse(description.nodes.minByOption(_.id.value))

    private def fromFeatures(connection: ClusterConnection): F[Either[Throwable, BrokerVersion]] =
      pool
        .run(connection, "describeFeatures") { admin =>
          KafkaFutures
            .fromFuture(Async[F].delay(admin.describeFeatures().featureMetadata()))
            .map { metadata =>
              Option(metadata.finalizedFeatures.get(MetadataVersionFeature)) match {
                case Some(range) =>
                  val level = range.maxVersionLevel

                  MetadataVersions.resolve(level) match {
                    case Some((release, true)) =>
                      BrokerVersion(Some(release), Some(s"level $level"), VersionSource.Features)
                    // A level above everything this build knows. The highest release the table holds is a
                    // true lower bound, and saying "at least 4.4" beats an empty cell; the raw string keeps
                    // the level itself so an operator can look it up.
                    case Some((floor, false)) =>
                      BrokerVersion(Some(floor), Some(s"level $level"), VersionSource.FeaturesAtLeast)
                    case None => BrokerVersion(None, Some(s"level $level"), VersionSource.Unknown)
                  }
                case None => BrokerVersion(None, None, VersionSource.Unknown)
              }
            }
        }
        .attempt

    /** The fallback: read `inter.broker.protocol.version` from the controller, or from the lowest-numbered
      * node when the cluster has no controller right now.
      */
    private def fromBrokerConfig(
        connection: ClusterConnection
    ): F[Either[KuiError, BrokerVersion]] =
      describeCluster(connection).flatMap {
        case Left(error) => Async[F].pure(Left(error))
        case Right(description) =>
          primaryNode(description) match {
            case None => Async[F].pure(Right(BrokerVersion(None, None, VersionSource.Unknown)))
            case Some(node) =>
              brokerConfigs(connection, node.id, includeDocs = false).flatMap {
                case Left(error) => Async[F].pure(Left(error))
                case Right(entries) =>
                  announce(connection, versionFromEntries(entries)).map(Right(_))
              }
          }
      }

    private def versionFromEntries(entries: List[ConfigEntry]): BrokerVersion =
      entries.find(_.name == InterBrokerProtocolVersion).flatMap(_.value) match {
        case Some(value) =>
          BrokerVersion(
            KafkaVersion.parse(value),
            Some(value),
            VersionSource.InterBrokerProtocol
          )
        // A managed service that reveals no version is not a broken cluster. This is a
        // success, and CL-009's cell renders an em dash.
        case None => BrokerVersion(None, None, VersionSource.Unknown)
      }

    private def announceNewerMetadataLevel(
        connection: ClusterConnection,
        detected: BrokerVersion
    ): F[BrokerVersion] =
      logged(
        _.warn(
          s"cluster ${connection.id.value} reports metadata.version " +
            s"${detected.raw.getOrElse("?")}, which is newer than this build of KUI knows about " +
            s"(highest known level ${MetadataVersions.highestKnownLevel}); reporting " +
            s"${detected.version.fold("?")(_.render)} as a lower bound"
        )
      ) >> announce(connection, detected)

    /** The line an operator quotes in a bug report, plus ADR-030's below-minimum warning. */
    private def announce(connection: ClusterConnection, detected: BrokerVersion): F[BrokerVersion] =
      logged(
        _.info(
          s"cluster ${connection.id.value} reports Kafka " +
            s"${detected.version.fold("an undetectable version")(_.render)} " +
            s"(source ${detected.source}, raw ${detected.raw.getOrElse("none")})"
        )
      ) >> {
        if detected.meetsMinimum.contains(false) then
          logged(
            _.warn(
              s"cluster ${connection.id.value} reports Kafka " +
                s"${detected.version.fold("?")(_.render)}, below the supported minimum " +
                s"${KafkaVersion.minimumSupported.render} (ADR-030); some features will be " +
                "unavailable"
            )
          )
        else Async[F].unit
      }.as(detected)

    // ---------------------------------------------------------------- brokerConfigs

    def brokerConfigs(
        connection: ClusterConnection,
        broker: BrokerId,
        includeDocs: Boolean
    ): F[Either[KuiError, List[ConfigEntry]]] = {
      val resource = new ConfigResource(ConfigResource.Type.BROKER, broker.value.toString)

      pool
        .run(connection, "describeConfigs") { admin =>
          val options = new DescribeConfigsOptions()
            .includeSynonyms(true)
            .includeDocumentation(includeDocs)

          KafkaFutures
            .fromFuture(Async[F].delay(admin.describeConfigs(List(resource).asJava, options).all()))
            .map(configs =>
              Option(configs.get(resource)).fold(List.empty[ConfigEntry])(AdminConversions.config)
            )
        }
        .attempt
        .flatMap {
          case Right(entries) => Async[F].pure(Right(entries))
          // The three managed-service downgrades. MSK Serverless answers `InvalidRequestException`,
          // Azure Event Hubs answers `UnknownTopicOrPartitionException`, and a cluster where KUI
          // lacks DESCRIBE_CONFIGS answers `ClusterAuthorizationException`. All three mean "this
          // cluster does not offer broker configuration to you", which is an empty list and a true
          // statement — not an error, and at DEBUG rather than WARN because on a managed service
          // this is the permanent steady state and a WARN every thirty seconds is not a signal.
          case Left(failure) if isConfigDowngrade(failure) =>
            logged(
              _.debug(
                s"cluster ${connection.id.value} does not expose broker configuration " +
                  s"(${KafkaFutures.unwrap(failure).getClass.getSimpleName})"
              )
            ).as(Right(Nil))
          case Left(failure) =>
            Async[F].pure(
              Left(KafkaErrorMapper.map("describeConfigs", failure, apiTimeout(connection)))
            )
        }
    }

    // ---------------------------------------------------------------- describeLogDirs

    def describeLogDirs(
        connection: ClusterConnection,
        brokers: Set[BrokerId]
    ): F[Either[KuiError, BatchResult[BrokerId, List[LogDir]]]] =
      if brokers.isEmpty then Async[F].pure(Right(BatchResult.empty[BrokerId, List[LogDir]]))
      else
        brokers.toList
          .sortBy(_.value)
          .parTraverseN(math.max(1, connection.admin.parallelism)) { broker =>
            logDirsOf(connection, broker).attempt.map {
              case Right(dirs) => BrokerLogDirOutcome.Succeeded(broker, dirs)
              case Left(failure) =>
                KafkaErrorMapper.suppressible(failure) match {
                  case Some(reason) => BrokerLogDirOutcome.Suppressed(broker, reason)
                  case None => BrokerLogDirOutcome.Failed(broker, failure)
                }
            }
          }
          .map { outcomes =>
            val values = outcomes.collect { case BrokerLogDirOutcome.Succeeded(broker, dirs) =>
              broker -> dirs
            }.toMap

            val firstNonSuppressible = outcomes.collectFirst { case BrokerLogDirOutcome.Failed(_, failure) =>
              failure
            }

            firstNonSuppressible match {
              // Only when no broker answered does a real failure become the whole call's failure.
              case Some(failure) if values.isEmpty =>
                Left(KafkaErrorMapper.map("describeLogDirs", failure, apiTimeout(connection)))
              case _ => Right(BatchResult(values, skippedLogDirs(connection, outcomes)))
            }
          }

    private def skippedLogDirs(
        connection: ClusterConnection,
        outcomes: List[BrokerLogDirOutcome]
    ): Map[BrokerId, SkipReason] =
      outcomes.collect {
        case BrokerLogDirOutcome.Suppressed(broker, reason) => broker -> reason
        case BrokerLogDirOutcome.Failed(broker, failure) =>
          val mapped = KafkaErrorMapper.map("describeLogDirs", failure, apiTimeout(connection))
          broker -> SkipReason.Failed(mapped.code, mapped.message)
      }.toMap

    /** One call per broker.
      *
      * A single call covering every broker is stalled by one slow disk, and the timeout then loses every
      * broker's data (`research/kafka/admin-capabilities.md` §1, "Log dirs"). `descriptions()` rather than
      * `allDescriptions()`, for the same reason one layer down.
      */
    private def logDirsOf(connection: ClusterConnection, broker: BrokerId): F[List[LogDir]] =
      pool.run(connection, "describeLogDirs") { admin =>
        val result =
          admin.describeLogDirs(List(Integer.valueOf(broker.value)).asJava, new DescribeLogDirsOptions())

        Option(result.descriptions.get(Integer.valueOf(broker.value))) match {
          case Some(future) =>
            KafkaFutures.fromFuture(Async[F].delay(future)).map(AdminConversions.logDirs)
          case None => Async[F].pure(List.empty[LogDir])
        }
      }

    // ---------------------------------------------------------------- describeQuorum

    def describeQuorum(connection: ClusterConnection): F[Either[KuiError, Option[QuorumInfo]]] =
      pool
        .run(connection, "describeMetadataQuorum") { admin =>
          // A future that completes with `null` means "no quorum to describe", which is `None` — not a
          // `NullPointerException` on the first field read.
          KafkaFutures
            .fromNullableFuture(Async[F].delay(admin.describeMetadataQuorum().quorumInfo()))
            .map(_.map { quorum =>
              QuorumInfo(
                leaderId = BrokerId.unsafe(quorum.leaderId),
                leaderEpoch = quorum.leaderEpoch,
                highWatermark = quorum.highWatermark,
                voters = quorum.voters.asScala.toList.map(voter),
                observers = quorum.observers.asScala.toList.map(voter)
              )
            })
        }
        .attempt
        .flatMap {
          case Right(quorum) => Async[F].pure(Right(quorum))
          // A ZooKeeper cluster, or a broker before 3.3: absence is the answer, not a failure.
          case Left(failure) if isUnsupported(failure) => Async[F].pure(Right(None))
          // KUI may not ask, so KUI does not know. Dimming a page for a missing ACL on an optional
          // panel is worse than an empty panel.
          case Left(failure) if isClusterAuthorization(failure) =>
            logged(
              _.debug(s"cluster ${connection.id.value} did not allow describeMetadataQuorum")
            ).as(Right(None))
          case Left(failure) =>
            Async[F].pure(
              Left(KafkaErrorMapper.map("describeMetadataQuorum", failure, apiTimeout(connection)))
            )
        }

    private def voter(raw: org.apache.kafka.clients.admin.QuorumInfo.ReplicaState): QuorumVoter =
      QuorumVoter(
        replicaId = BrokerId.unsafe(raw.replicaId),
        logEndOffset = raw.logEndOffset,
        // `-1` is the sentinel for "never fetched", and it renders as a date in 1970.
        lastFetchTimestamp = raw.lastFetchTimestamp.toScala.filter(_ >= 0L),
        lastCaughtUpTimestamp = raw.lastCaughtUpTimestamp.toScala.filter(_ >= 0L)
      )

    // ---------------------------------------------------------------- capabilities

    def capabilities(connection: ClusterConnection): F[ClusterFeatures] = {
      val budget = CapabilityProbe.probeTimeout(connection.admin)

      describeCluster(connection).timeout(budget).attempt.flatMap {
        case Left(_) | Right(Left(_: InfrastructureError)) =>
          unprobedNow(connection)
        case Right(described) =>
          val description = described.toOption

          for {
            featuresResult <- fromFeatures(connection).timeout(budget).attempt.map(_.flatten)
            configs <- primaryBrokerConfigs(connection, description, budget)
            detected <- resolveCapabilityVersion(connection, featuresResult, configs)
            deleteEnabled = configs.flatMap(deleteTopicEnabled)
            features <- CapabilityProbe.probe[F](
              pool,
              connection,
              detected,
              description,
              deleteEnabled
            )
            _ <- logCapabilities(connection, features)
          } yield features
      }
    }

    private def unprobedNow(connection: ClusterConnection): F[ClusterFeatures] =
      for {
        now <- Async[F].realTime.map(elapsed => Instant.ofEpochMilli(elapsed.toMillis))
        features = ClusterFeatures.unprobed(now)
        _ <- logCapabilities(connection, features)
      } yield features

    private def logCapabilities(connection: ClusterConnection, features: ClusterFeatures): F[Unit] =
      logged(
        _.info(
          s"cluster ${connection.id.value} supports [${render(features.present)}]; " +
            s"not supported [${render(features.absent)}]; undetermined [${render(features.unknown)}]"
        )
      )

    /** Reads the controller's (or lowest-id broker's) configuration at most once under `budget`, supplying
      * both `delete.topic.enable` and the `inter.broker.protocol.version` fallback.
      */
    private def primaryBrokerConfigs(
        connection: ClusterConnection,
        description: Option[ClusterDescription],
        budget: FiniteDuration
    ): F[Option[List[ConfigEntry]]] =
      description.flatMap(primaryNode) match {
        case None => Async[F].pure(None)
        case Some(node) =>
          brokerConfigs(connection, node.id, includeDocs = false)
            .timeout(budget)
            .attempt
            .map {
              case Right(Right(entries)) => Some(entries)
              case _ => None
            }
      }

    private def resolveCapabilityVersion(
        connection: ClusterConnection,
        featuresResult: Either[Throwable, BrokerVersion],
        configs: Option[List[ConfigEntry]]
    ): F[BrokerVersion] =
      featuresResult match {
        case Left(failure) if isReconnectOrTimeout(failure) =>
          Async[F].pure(BrokerVersion(None, None, VersionSource.Unknown))
        case Left(_) =>
          versionFromBrokerConfigs(connection, configs)
        case Right(detected) =>
          announceDetected(connection, detected).getOrElse(versionFromBrokerConfigs(connection, configs))
      }

    private def versionFromBrokerConfigs(
        connection: ClusterConnection,
        configs: Option[List[ConfigEntry]]
    ): F[BrokerVersion] =
      configs match {
        case None => Async[F].pure(BrokerVersion(None, None, VersionSource.Unknown))
        case Some(entries) => announce(connection, versionFromEntries(entries))
      }

    /** `delete.topic.enable`, read from the controller's configuration.
      *
      * `None` when the configuration could not be read at all, which is the managed-service downgrade and
      * means "we cannot tell" rather than "deletion is off".
      */
    private def deleteTopicEnabled(entries: List[ConfigEntry]): Option[Boolean] =
      entries.find(_.name == DeleteTopicEnable).flatMap(_.value).map(_ == "true")

    private def render(features: Set[ClusterFeature]): String =
      features.toList.map(_.toString).sorted.mkString(", ")

    // ---------------------------------------------------------------- helpers

    private def apiTimeout(connection: ClusterConnection): Long =
      connection.admin.apiTimeout.toMillis

    private def isUnsupported(failure: Throwable): Boolean =
      KafkaFutures.unwrap(failure) match {
        case _: UnsupportedVersionException => true
        case _ => false
      }

    private def isClusterAuthorization(failure: Throwable): Boolean =
      KafkaFutures.unwrap(failure) match {
        case _: ClusterAuthorizationException => true
        case _ => false
      }

    private def isConfigDowngrade(failure: Throwable): Boolean =
      KafkaFutures.unwrap(failure) match {
        case _: InvalidRequestException => true
        case _: UnknownTopicOrPartitionException => true
        case _: ClusterAuthorizationException => true
        case _ => false
      }

    private def isReconnect(failure: Throwable): Boolean =
      AdminInvalidation.isReconnectClass(failure)

    private def isReconnectOrTimeout(failure: Throwable): Boolean =
      isReconnect(failure) || KafkaFutures.unwrap(failure).isInstanceOf[JavaTimeoutException]

    private def logged(write: Logger[F] => F[Unit]): F[Unit] =
      log.fold(Async[F].unit)(write)

    extension [A](fa: F[A]) {

      /** The adapter boundary: a Kafka exception becomes a `KuiError`, once, here. */
      private def attemptMapped(
          operation: String,
          connection: ClusterConnection
      ): F[Either[KuiError, A]] =
        fa.attempt.map(_.leftMap(KafkaErrorMapper.map(operation, _, apiTimeout(connection))))
    }
  }
}
