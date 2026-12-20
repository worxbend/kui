package kui.config.store

import javax.net.ssl.SSLException
import javax.security.sasl.SaslException

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.kafka.KafkaAdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.{
  AuthenticationException,
  ClusterAuthorizationException,
  DisconnectException,
  SaslAuthenticationException,
  SslAuthenticationException,
  TimeoutException as KafkaTimeoutException,
  TopicAuthorizationException,
  TopicExistsException,
  UnknownTopicOrPartitionException
}
import org.typelevel.log4cats.LoggerFactory

import kui.config.StoreConfig

/** Creates the store's topics on first start, validates them on every start, and never touches them again.
  *
  * The second half is the part that matters. KUI does not call `incrementalAlterConfigs` on a topic it did
  * not just create: an operator's retention setting is the operator's decision, and a management tool that
  * silently rewrites it is one nobody trusts with a production cluster again. So a topic that exists with
  * settings KUI cannot work with is a start-up failure that names the topic, the setting, the value KUI
  * expected and the value it found — which is a named exit criterion of this milestone.
  */
object StoreBootstrap {

  /** How long to keep asking for a topic this process has just created, before giving up on it.
    *
    * `createTopics` returns when the controller has accepted the request, not when every broker will answer
    * for the topic — the metadata propagates afterwards. So the describe that follows a create can
    * legitimately report the topic as absent, and on a loaded cluster it routinely does.
    *
    * Five seconds is chosen so that a cluster which genuinely will not serve these topics still fails fast
    * enough for the reason to be read in a container log, rather than looking like a hang.
    */
  private val VisibilityAttempts = 20
  private val VisibilityDelay = 250.millis

  /** What `describeTopics` says about a topic that exists. */
  final private[store] case class TopicShape(partitions: Int, replicationFactor: Int)

  private[store] object TopicShape {

    /** The replication factor is the replica count of the first partition. Kafka has no topic-level
      * replication factor after creation — it is a property of each partition's assignment — and the store's
      * topics have exactly one partition, so there is nothing to reconcile.
      */
    def of(description: org.apache.kafka.clients.admin.TopicDescription): TopicShape =
      TopicShape(
        partitions = description.partitions.size,
        replicationFactor = description.partitions.asScala.headOption.map(_.replicas.size).getOrElse(0)
      )
  }

  /** The subset of Kafka admin operations topic bootstrap uses.
    *
    * Mirrors `KafkaConfigStore.StoreLog[F]` so visibility retries, topic creation races, missing required
    * settings, and error classification can be tested deterministically with `TestControl` without Docker.
    */
  private[store] trait BootstrapAdmin[F[_]] {
    def describeTopic(name: String): F[Option[TopicShape]]
    def createTopic(topic: StoreTopic, replicationFactor: Short): F[Unit]
    def describeConfigs(names: List[String]): F[Map[String, Map[String, String]]]
  }

  private def kafkaAdmin[F[_]: Async](admin: KafkaAdminClient[F]): BootstrapAdmin[F] =
    new BootstrapAdmin[F] {

      def describeTopic(name: String): F[Option[TopicShape]] =
        admin
          .describeTopics(List(name))
          .map(_.get(name).map(TopicShape.of))
          .recover {
            // A topic that is not there is the normal first-start case, not a failure.
            case error if hasCause[UnknownTopicOrPartitionException](error) => None
          }

      def createTopic(topic: StoreTopic, replicationFactor: Short): F[Unit] =
        admin.createTopic(
          new NewTopic(topic.name, topic.partitions, replicationFactor)
            .configs(topic.creationConfig.asJava)
        )

      def describeConfigs(names: List[String]): F[Map[String, Map[String, String]]] = {
        val resources = names.map(name => new ConfigResource(ConfigResource.Type.TOPIC, name))
        admin
          .describeConfigs(resources)
          .map(
            _.map((resource, entries) =>
              resource.name -> entries.flatMap(entry => Option(entry.value).map(entry.name -> _)).toMap
            )
          )
      }
    }

  def ensureTopics[F[_]: {Async, LoggerFactory}](
      admin: KafkaAdminClient[F],
      topics: StoreTopics,
      replicationFactor: Short,
      bootstrapServers: String
  ): F[Either[StoreError, Unit]] =
    ensureTopics(admin, topics, replicationFactor, bootstrapServers, StoreConfig.DefaultReplayTimeout)

  def ensureTopics[F[_]: {Async, LoggerFactory}](
      admin: KafkaAdminClient[F],
      topics: StoreTopics,
      replicationFactor: Short,
      bootstrapServers: String,
      timeout: FiniteDuration
  ): F[Either[StoreError, Unit]] =
    ensureTopicsWith(kafkaAdmin(admin), topics, replicationFactor, bootstrapServers, timeout)

  private[store] def ensureTopicsWith[F[_]: {Async, LoggerFactory}](
      admin: BootstrapAdmin[F],
      topics: StoreTopics,
      replicationFactor: Short,
      bootstrapServers: String,
      timeout: FiniteDuration = StoreConfig.DefaultReplayTimeout
  ): F[Either[StoreError, Unit]] = {
    val logger = LoggerFactory[F].getLogger
    val wanted = topics.managedNow

    def describe(names: List[String]): F[Either[StoreError, Map[String, TopicShape]]] =
      names
        .traverse(name =>
          admin
            .describeTopic(name)
            .recover {
              // A topic that is not there is the normal first-start case, not a failure.
              case error if hasCause[UnknownTopicOrPartitionException](error) => None
            }
            .attempt
            .map {
              case Right(Some(shape)) => Right(List(name -> shape))
              case Right(None) => Right(Nil)
              case Left(error) => Left(classify(error, bootstrapServers))
            }
        )
        .map(_.sequence.map(_.flatten.toMap))

    /* Waits for topics this process has just created to become describable.
     *
     * Before this existed the symptom was a start-up failure that blamed the broker. The describe after a
     * create found nothing, `validate` then asked `describeConfigs` about a topic no broker would admit to,
     * and `classify`'s catch-all rendered the resulting `UnknownTopicOrPartitionException` as
     * `Unreachable(bootstrapServers, ...)` — so KUI refused to start against a healthy cluster, citing a
     * connection problem, over a topic it had itself created microseconds earlier.
     *
     * It is entered only after a create. A *first* describe that finds nothing is the ordinary first-start
     * case and must not pay five seconds for it.
     */
    def awaitVisible(remaining: Int): F[Either[StoreError, Map[String, TopicShape]]] =
      describe(wanted.map(_.name)).flatMap {
        case Right(shapes) if wanted.exists(topic => !shapes.contains(topic.name)) =>
          if remaining > 0 then Async[F].sleep(VisibilityDelay) *> awaitVisible(remaining - 1)
          else Async[F].pure(Left(topicsNotSettled(bootstrapServers)))
        case settled => Async[F].pure(settled)
      }

    val run: F[Either[StoreError, Unit]] =
      for {
        existing <- describe(wanted.map(_.name))
        result <- existing match {
          case Left(error) =>
            logger.error(s"${error.code.wire}: ${error.message}").as(Left(error))
          case Right(found) =>
            for {
              created <- wanted.filterNot(topic => found.contains(topic.name)).traverse { topic =>
                create(admin, topic, replicationFactor, bootstrapServers).flatTap {
                  case Right(()) =>
                    logger.info(
                      s"store topic created: topic=${topic.name} partitions=${topic.partitions} " +
                        s"replicationFactor=$replicationFactor"
                    )
                  case Left(_) => Async[F].unit
                }
              }
              // Re-describe after creating. A concurrent replica may have won the race, and the topic that
              // now exists is not necessarily the one this replica asked for. `awaitVisible` rather than a
              // bare `describe`, because a create is not a promise that the next describe will answer.
              afterCreate <-
                if created.exists(_.isLeft) then
                  Async[F].pure(
                    created
                      .collectFirst { case Left(error) =>
                        Left(error)
                      }
                      .getOrElse(Right(Map.empty[String, TopicShape]))
                  )
                else if created.isEmpty then Async[F].pure(Right(found))
                else awaitVisible(VisibilityAttempts)
              validated <- afterCreate match {
                case Left(error) => Async[F].pure(Left(error))
                case Right(shapes) => validate(admin, wanted, shapes, replicationFactor, bootstrapServers)
              }
              _ <- validated match {
                case Right(_) => logger.info(s"store topics validated: ${wanted.map(_.name).mkString(", ")}")
                case Left(error) => logger.error(s"${error.code.wire}: ${error.message}")
              }
            } yield validated
        }
      } yield result

    run.timeoutTo(
      timeout, {
        val error = StoreError.Unreachable(bootstrapServers, "connection timed out")
        logger.error(s"${error.code.wire}: ${error.message}").as(Left(error))
      }
    )
  }

  /** Creates one topic. A concurrent `TopicExistsException` is a success: two KUI replicas starting together
    * is the normal case, not a race anybody has to lose.
    */
  private def create[F[_]: Async](
      admin: BootstrapAdmin[F],
      topic: StoreTopic,
      replicationFactor: Short,
      bootstrapServers: String
  ): F[Either[StoreError, Unit]] =
    admin
      .createTopic(topic, replicationFactor)
      .attempt
      .map {
        case Right(_) => Right(())
        case Left(error) if hasCause[TopicExistsException](error) => Right(())
        case Left(error) => Left(classify(error, bootstrapServers))
      }

  /** Checks every required setting of every wanted topic, and logs the advisory differences.
    *
    * The first difference found is returned, not all of them. This is a deliberate departure from the
    * accumulate-everything rule that governs configuration loading, and it is stated here so a reviewer does
    * not read it as an oversight: an operator fixes one topic setting at a time anyway, and accumulating
    * would mean building a second accumulation mechanism next to the configuration loader's for a case with
    * at most a handful of entries.
    */
  private def validate[F[_]: {Async, LoggerFactory}](
      admin: BootstrapAdmin[F],
      wanted: List[StoreTopic],
      shapes: Map[String, TopicShape],
      replicationFactor: Short,
      bootstrapServers: String
  ): F[Either[StoreError, Unit]] = {
    val logger = LoggerFactory[F].getLogger
    admin
      .describeConfigs(wanted.map(_.name))
      .attempt
      .flatMap {
        case Left(error) => Async[F].pure(Left(classify(error, bootstrapServers)))
        case Right(byTopic) =>
          wanted
            .traverse(topic =>
              checkOne(topic, shapes, byTopic.getOrElse(topic.name, Map.empty), replicationFactor, logger)
            )
            .map(_.sequence.void)
      }
  }

  private def checkOne[F[_]: Async](
      topic: StoreTopic,
      shapes: Map[String, TopicShape],
      settings: Map[String, String],
      replicationFactor: Short,
      logger: org.typelevel.log4cats.Logger[F]
  ): F[Either[StoreError, Unit]] = {
    val shape = shapes.get(topic.name)

    val partitionProblem = shape match {
      case None =>
        Some(
          StoreError.TopicIncompatible(
            topic.name,
            StoreTopics.PartitionsSetting,
            topic.partitions.toString,
            "<unset>"
          )
        )
      case Some(found) =>
        Option.when(found.partitions != topic.partitions)(
          StoreError.TopicIncompatible(
            topic.name,
            StoreTopics.PartitionsSetting,
            topic.partitions.toString,
            found.partitions.toString
          )
        )
    }

    // The replication factor of an *existing* topic is not validated, only reported. An operator who ran
    // KUI on one broker and later grew the cluster has a perfectly valid RF-1 topic and an RF-3 setting,
    // and refusing to start would punish them for the upgrade.
    val replicationWarning = shape.filter(_.replicationFactor != replicationFactor.toInt).map { found =>
      s"store topic ${topic.name} has replicationFactor=${found.replicationFactor}, " +
        s"kui.store.replicationFactor is $replicationFactor; KUI does not change an existing topic"
    }

    // Ordered, so that the reported difference is stable across runs rather than depending on a map's
    // iteration order — an operator comparing two start-up logs should see the same line.
    val settingProblem = topic.required.toList.sortBy(_._1).collectFirst {
      case (setting, expected)
          if !settings.get(setting).exists(StoreTopics.satisfies(setting, expected, _)) =>
        StoreError.TopicIncompatible(topic.name, setting, expected, settings.getOrElse(setting, "<unset>"))
    }

    val advisoryDifferences = topic.advisory.toList.sortBy(_._1).collect {
      case (setting, expected) if settings.get(setting).exists(_ != expected) =>
        s"store topic ${topic.name} has $setting=${settings(setting)}, KUI would have set $expected; leaving it alone"
    }

    replicationWarning.traverse_(logger.warn(_)) *>
      advisoryDifferences.traverse_(logger.info(_)) *>
      Async[F].pure(partitionProblem.orElse(settingProblem).toLeft(()))
  }

  private def topicsNotSettled(bootstrapServers: String): StoreError =
    StoreError.Unreachable(
      bootstrapServers,
      "the store's topics were accepted by the controller but the brokers are still not serving " +
        "metadata for them; the cluster is reachable but has not settled"
    )

  private def hasCause[T <: Throwable](error: Throwable)(using ct: scala.reflect.ClassTag[T]): Boolean =
    StoreHealthRef.causeChain(error).exists(ct.runtimeClass.isInstance)

  /** Turns an admin-client failure into a store error that says which layer to look at.
    *
    * The distinction that earns its keep is authorization. A topic KUI cannot create because its principal
    * lacks `Create` looks exactly like an unreachable cluster to anyone reading "the store could not be
    * used", and an operator debugging the network for an hour when the answer is an ACL is a real cost. The
    * two are trivially distinguishable here, so they are distinguished.
    */
  private[store] def classify(error: Throwable, bootstrapServers: String): StoreError =
    StoreHealthRef
      .causeChain(error)
      .collectFirst {
        case _: UnknownTopicOrPartitionException =>
          // Reached only when `awaitVisible` has already given up, so this is no longer the ordinary
          // just-created race. Naming it is the point: the catch-all below would render it as a connection
          // failure, and an operator sent to check the network over a metadata-propagation problem is an
          // operator who stops believing the diagnosis.
          topicsNotSettled(bootstrapServers)
        case _: TopicAuthorizationException =>
          StoreError.Unreachable(
            bootstrapServers,
            "KUI's principal is not authorized on the __kui_* topics; grant Describe, DescribeConfigs, " +
              "Create, Read and Write as described in docs/operations/metadata-store.md §4.1"
          )
        case _: ClusterAuthorizationException =>
          StoreError.Unreachable(
            bootstrapServers,
            "KUI's principal is not authorized on the store cluster; grant Create and Describe on the " +
              "__kui_* topics as described in docs/operations/metadata-store.md §4.1"
          )
        case _: SaslAuthenticationException | _: SslAuthenticationException | _: AuthenticationException |
            _: SaslException | _: SSLException =>
          StoreError.Unreachable(bootstrapServers, "authentication failed")
        case _: KafkaTimeoutException | _: java.util.concurrent.TimeoutException =>
          StoreError.Unreachable(bootstrapServers, "connection timed out")
        case _: DisconnectException | _: java.net.ConnectException =>
          StoreError.Unreachable(bootstrapServers, "connection refused")
      }
      .getOrElse(
        // The class name, not the message: a client's exception message routinely carries hosts, ports
        // and occasionally a rendered property map.
        //
        // There is no `NonFatal` guard and no rethrow, because there is nothing left to guard against:
        // every caller reaches this through cats-effect's `attempt`, which does not hand over a fatal
        // error — those go to the runtime's uncaught-error handler and never become a value here.
        StoreError.Unreachable(
          bootstrapServers,
          s"the admin client failed with ${error.getClass.getSimpleName}"
        )
      )
}
