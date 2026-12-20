package kui.topic.infrastructure

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicReference

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import org.apache.kafka.clients.admin.{
  Admin,
  AlterConfigOp,
  Config,
  ConfigEntry,
  CreateTopicsResult,
  KuiTopicAdminResults,
  NewPartitions,
  NewTopic
}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.{
  InvalidPartitionsException,
  TimeoutException,
  TopicAuthorizationException
}
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node}

import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.{ClusterId, TopicName}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}
import kui.topic.domain.{NewTopicSpec, TopicConfigChange, TopicError}

/** What `KafkaTopicWriter` actually asks the broker for, rather than what it does with the answer.
  *
  * `KafkaTopicWriterSuite` beside this one asserts `writeError`, which is pure. The rest of the adapter is a
  * translation from the domain's vocabulary into an admin call, and that translation was reachable from no
  * suite at all: the module had no Kafka `Admin` stub when the class shipped, and `KafkaTopicWriterSuite`'s
  * own scaladoc records the consequence — a configuration `DELETE` turned into a `SET` "needs an admin client
  * this module has no stub for and is reported rather than pretended". `StubAdmin` and `RecordingAdminPool`
  * have since arrived for the read adapter, so it can be driven now.
  *
  * Both rules below are ones where the *wrong* call succeeds. The broker accepts it, the operation reports
  * success, and the cluster is left in a state the operator did not ask for — which is why neither could ever
  * have been caught by asserting on a `TopicError`.
  *
  * The arguments are captured into an `AtomicReference` rather than a `Ref`, because `StubAdmin`'s answers
  * are a plain synchronous partial function: the adapter calls it from inside its own `delay`, so there is no
  * effect to run there and nothing to interleave with.
  */
final class KafkaTopicWriteCallSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val orders: TopicName = TopicName.unsafe("orders.v1")

  private val connection: ClusterConnection = ClusterConnection(
    id = cluster,
    bootstrapServers = BootstrapServers.unsafe("broker-1:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private def writerOver(admin: Admin): IO[KafkaTopicWriter[IO]] =
    writerAndLoggerOver(admin).map(_._1)

  private def writerAndLoggerOver(
      admin: Admin
  ): IO[(KafkaTopicWriter[IO], RecordingAdminPool, FakeStructuredLogger[IO])] =
    for {
      pool <- RecordingAdminPool(admin)
      logger <- FakeStructuredLogger[IO]
    } yield (
      new KafkaTopicWriter[IO](pool, id => Option.when(id == cluster)(connection), logger),
      pool,
      logger
    )

  test("confirmed deletion sends the approved UUID, never the reusable topic name") {
    val id = org.apache.kafka.common.Uuid.fromString("AAAAAAAAAAAAAAAAAAAAAQ")
    val seen = new AtomicReference[List[org.apache.kafka.common.Uuid]](Nil)
    val admin = StubAdmin {
      case ("deleteTopics", (asked: org.apache.kafka.common.TopicCollection.TopicIdCollection) :: _) =>
        val _ = seen.set(asked.topicIds.asScala.toList)
        KuiTopicAdminResults.deleteTopicIds(Map(id -> KuiTopicAdminResults.completedVoid).asJava)
    }
    for {
      writer <- writerOver(admin)
      result <- writer.deleteById(cluster, orders, id.toString)
    } yield {
      assertEquals(result, Right(()))
      assertEquals(seen.get, List(id))
    }
  }

  // --------------------------------------------------------------------------------- alterConfig

  /** An admin that accepts every `incrementalAlterConfigs` and remembers what it was handed. */
  private def recordingAlterConfigs(seen: AtomicReference[List[(String, AlterConfigOp)]]): Admin =
    StubAdmin { case ("incrementalAlterConfigs", (asked: java.util.Map[?, ?]) :: _) =>
      val operations = asked.asScala.toList.flatMap {
        case (resource: ConfigResource, ops: java.util.Collection[?]) =>
          ops.asScala.toList.collect { case op: AlterConfigOp => (resource.name, op) }
        case _ => Nil
      }

      val _ = seen.updateAndGet(_ ++ operations)

      KuiTopicAdminResults.alterConfigs(
        asked.keySet.asScala.toList
          .collect { case resource: ConfigResource => resource -> KuiTopicAdminResults.completedVoid }
          .toMap
          .asJava
      )
    }

  test("a removed configuration entry is deleted, never set to what the default happens to be today") {
    /*
     * Ungated until now: `AlterConfigOp.OpType.DELETE` -> `SET` in `alterConfig` left
     * `./mill services.topic.__.test` green, because nothing anywhere drove the adapter with an `Admin`.
     *
     * The two are not the same operation and the difference only shows up later. `DELETE` removes the
     * topic's override, so the key follows the broker's default from then on -- which is what "not
     * overridden" means and what the operator asked for by clearing the field. `SET` with today's default
     * value pins the topic to that number for good: an operator who raises the broker's `retention.ms`
     * next year finds this one topic did not move, and nothing on any screen says why.
     */
    val seen = new AtomicReference[List[(String, AlterConfigOp)]](Nil)

    for {
      writer <- writerOver(recordingAlterConfigs(seen))
      change = TopicConfigChange
        .of(set = Map("retention.ms" -> "604800000"), remove = Set("segment.bytes"))
        .getOrElse(fail("the change under test is not a legal configuration change"))
      result <- writer.alterConfig(cluster, orders, change)
    } yield {
      assertEquals(result, Right(()))

      val operations = seen.get
      val byKey = operations.map((_, op) => op.configEntry.name -> op.opType).toMap

      assertEquals(byKey.get("retention.ms").map(_.name), Some("SET"))
      assertEquals(
        byKey.get("segment.bytes").map(_.name),
        Some("DELETE"),
        clue = "a removed key was written as SET, which pins the topic to today's broker default for good"
      )
      // And it addressed the topic rather than a broker: the same call shape can do both.
      assertEquals(operations.map(_._1).distinct, List(orders.value))
    }
  }

  // -------------------------------------------------------------------------------------- create

  /** An admin that accepts every `createTopics` and remembers the `NewTopic`s it was handed. */
  private def recordingCreateTopics(seen: AtomicReference[List[NewTopic]]): Admin =
    StubAdmin { case ("createTopics", (asked: java.util.Collection[?]) :: _) =>
      val topics = asked.asScala.toList.collect { case topic: NewTopic => topic }

      val _ = seen.updateAndGet(_ ++ topics)

      KuiTopicAdminResults.createTopics(
        topics
          .map(topic => topic.name -> KafkaFuture.completedFuture(KuiTopicAdminResults.created(1, 1)))
          .toMap
          .asJava: java.util.Map[String, KafkaFuture[CreateTopicsResult.TopicMetadataAndConfig]]
      )
    }

  test("a create that names no partition count lets the broker apply its own") {
    /*
     * Ungated until now: replacing `Optional.empty()` with a `1` KUI invented left
     * `./mill services.topic.__.test` green for the same reason — the `NewTopic` the adapter builds
     * reached no assertion anywhere.
     *
     * The class comment states the rule and `NewTopicSpec` repeats it: an absent count is what makes the
     * broker apply `num.partitions` and `default.replication.factor`. A one-partition default invented
     * here is the difference between a topic sized for the cluster it is on and one that cannot be
     * consumed in parallel at all — created silently, from a form the operator left blank.
     */
    val seen = new AtomicReference[List[NewTopic]](Nil)

    for {
      writer <- writerOver(recordingCreateTopics(seen))
      spec = NewTopicSpec
        .of(orders, partitions = None, replicationFactor = None, config = Map.empty)
        .getOrElse(fail("the spec under test is not a legal topic specification"))
      result <- writer.create(cluster, spec)
    } yield {
      assertEquals(result, Right(()))

      val created = seen.get
      assertEquals(created.map(_.name), List(orders.value))
      // Kafka reports an unset `Optional` as -1 from both accessors, which is the wire's way of saying
      // "the broker decides".
      assertEquals(created.head.numPartitions, -1, clue = "KUI invented a partition count")
      assertEquals(created.head.replicationFactor.toInt, -1, clue = "KUI invented a replication factor")
    }
  }

  test("a create that names both sends both, so the case above cannot pass by ignoring the spec") {
    val seen = new AtomicReference[List[NewTopic]](Nil)

    for {
      writer <- writerOver(recordingCreateTopics(seen))
      spec = NewTopicSpec
        .of(orders, partitions = Some(6), replicationFactor = Some(3), config = Map("retention.ms" -> "1"))
        .getOrElse(fail("the spec under test is not a legal topic specification"))
      _ <- writer.create(cluster, spec)
    } yield {
      val created = seen.get
      assertEquals(created.head.numPartitions, 6)
      assertEquals(created.head.replicationFactor.toInt, 3)
      assertEquals(created.head.configs.asScala.toMap, Map("retention.ms" -> "1"))
    }
  }

  test("deleteById rejects malformed or zero UUIDs as Rejected and logs at debug without calling Kafka") {
    val admin = StubAdmin(PartialFunction.empty)

    for {
      (writer, pool, logger) <- writerAndLoggerOver(admin)
      malformed <- writer.deleteById(cluster, orders, "not-a-valid-uuid")
      zero <- writer.deleteById(cluster, orders, org.apache.kafka.common.Uuid.ZERO_UUID.toString)
      runs <- pool.runs.get
      entries <- logger.entries
    } yield {
      assert(malformed.left.exists(_.isInstanceOf[TopicError.Rejected]), s"got $malformed")
      assert(zero.left.exists(_.isInstanceOf[TopicError.Rejected]), s"got $zero")
      assertEquals(runs, Nil)
      assertEquals(entries.map(_.level), List("debug", "debug"))
      assert(entries.forall(_.throwable.exists(_.isInstanceOf[IllegalArgumentException])))
    }
  }

  test("withConnection logs infrastructure failures at warn and authorization refusals at debug") {
    val timeout = new TimeoutException("timed out deleting")
    val forbidden = new TopicAuthorizationException("no delete acl")
    val admin = StubAdmin {
      case ("deleteTopics", (asked: org.apache.kafka.common.TopicCollection.TopicNameCollection) :: _) =>
        val name = asked.topicNames.asScala.head
        val err = if name == "forbidden.v1" then forbidden else timeout
        KuiTopicAdminResults.deleteTopicNames(Map(name -> KuiTopicAdminResults.failed[Void](err)).asJava)
    }

    for {
      (writer, _, logger) <- writerAndLoggerOver(admin)
      timedOut <- writer.delete(cluster, orders)
      refused <- writer.delete(cluster, TopicName.unsafe("forbidden.v1"))
      entries <- logger.entries
    } yield {
      assert(timedOut.left.exists(_.isInstanceOf[TopicError.Unreachable]), s"got $timedOut")
      assertEquals(refused, Left(TopicError.Forbidden("TopicAuthorization")))
      assert(entries.exists(e => e.level == "warn" && e.throwable.contains(timeout)))
      assert(entries.exists(e => e.level == "debug" && e.throwable.contains(forbidden)))
    }
  }

  // --------------------------------------------------------------------------- increasePartitions

  test("increasePartitions submits NewPartitions.increaseTo for the topic and returns Right") {
    val seen = new AtomicReference[Map[String, Int]](Map.empty)
    val admin = StubAdmin { case ("createPartitions", (asked: java.util.Map[?, ?]) :: _) =>
      val captured: Map[String, Int] = asked.asScala.toList.collect {
        case (name: String, spec: NewPartitions) =>
          (name: String) -> spec.totalCount
      }.toMap
      val _ = seen.set(captured)
      KuiTopicAdminResults.createPartitions(
        captured.keys.map(name => name -> KuiTopicAdminResults.completedVoid).toMap.asJava
      )
    }

    for {
      (writer, pool, _) <- writerAndLoggerOver(admin)
      result <- writer.increasePartitions(cluster, orders, 12)
      ops <- pool.runs.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(seen.get, Map(orders.value -> 12))
      assertEquals(ops, List("createPartitions"))
    }
  }

  test("increasePartitions returns ClusterNotFound for an unknown cluster without calling Kafka") {
    val unknown = ClusterId.unsafe("no-such-cluster")

    for {
      (writer, pool, _) <- writerAndLoggerOver(StubAdmin(PartialFunction.empty))
      result <- writer.increasePartitions(unknown, orders, 12)
      ops <- pool.runs.get
    } yield {
      assertEquals(result, Left(TopicError.ClusterNotFound(unknown)))
      assertEquals(ops, Nil)
    }
  }

  test("increasePartitions maps broker refusals through writeError") {
    val admin = StubAdmin { case ("createPartitions", _) =>
      KuiTopicAdminResults.createPartitions(
        Map(
          orders.value -> KuiTopicAdminResults.failed[java.lang.Void](
            new InvalidPartitionsException("target <= current on broker-1:9092")
          )
        ).asJava
      )
    }

    for {
      writer <- writerOver(admin)
      result <- writer.increasePartitions(cluster, orders, 2)
    } yield assertEquals(
      result,
      Left(
        TopicError.Rejected(
          "the broker refused the partition count; a topic's partitions can only ever be increased"
        )
      )
    )
  }

  // ---------------------------------------------------------------------------- autoCreateEnabled

  private def brokerConfig(entries: List[ConfigEntry]): Config =
    new Config(entries.asJava)

  private def brokerEntry(name: String, value: String): ConfigEntry =
    new ConfigEntry(
      name,
      value,
      ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG,
      false,
      false,
      List.empty[ConfigEntry.ConfigSynonym].asJava,
      ConfigEntry.ConfigType.BOOLEAN,
      null
    )

  test("autoCreateEnabled returns None for an unknown cluster without calling Kafka") {
    val unknown = ClusterId.unsafe("no-such-cluster")

    for {
      (writer, pool, _) <- writerAndLoggerOver(StubAdmin(PartialFunction.empty))
      answer <- writer.autoCreateEnabled(unknown)
      ops <- pool.runs.get
    } yield {
      assertEquals(answer, None)
      assertEquals(ops, Nil)
    }
  }

  test("autoCreateEnabled returns None when describeCluster reports no brokers") {
    val admin = StubAdmin { case ("describeCluster", _) =>
      KuiTopicAdminResults.describeCluster(
        KafkaFuture.completedFuture(List.empty[Node].asJava: java.util.Collection[Node])
      )
    }

    for {
      writer <- writerOver(admin)
      answer <- writer.autoCreateEnabled(cluster)
    } yield assertEquals(answer, None)
  }

  test("autoCreateEnabled reads true and false off the first broker's ConfigResource") {
    val node = new Node(7, "broker-7.example", 9092)

    def adminWith(settingValue: String, seenResource: AtomicReference[Option[ConfigResource]]): Admin =
      StubAdmin {
        case ("describeCluster", _) =>
          KuiTopicAdminResults.describeCluster(
            KafkaFuture.completedFuture(List(node).asJava: java.util.Collection[Node])
          )
        case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
          val resources = asked.asScala.toList.collect { case resource: ConfigResource => resource }
          val _ = seenResource.set(resources.headOption)
          KuiTopicAdminResults.describeConfigs(
            resources
              .map(resource =>
                resource -> KafkaFuture.completedFuture(
                  brokerConfig(List(brokerEntry("auto.create.topics.enable", settingValue)))
                )
              )
              .toMap
              .asJava
          )
      }

    val seenTrue = new AtomicReference[Option[ConfigResource]](None)
    val seenFalse = new AtomicReference[Option[ConfigResource]](None)

    for {
      writerTrue <- writerOver(adminWith("true", seenTrue))
      enabled <- writerTrue.autoCreateEnabled(cluster)
      writerFalse <- writerOver(adminWith("false", seenFalse))
      disabled <- writerFalse.autoCreateEnabled(cluster)
    } yield {
      assertEquals(enabled, Some(true))
      assertEquals(disabled, Some(false))
      assertEquals(seenTrue.get, Some(new ConfigResource(ConfigResource.Type.BROKER, "7")))
      assertEquals(seenFalse.get, Some(new ConfigResource(ConfigResource.Type.BROKER, "7")))
    }
  }

  test("autoCreateEnabled returns None when the key is missing, null, or non-boolean") {
    val node = new Node(1, "broker-1.example", 9092)

    def adminWith(config: Config): Admin = StubAdmin {
      case ("describeCluster", _) =>
        KuiTopicAdminResults.describeCluster(
          KafkaFuture.completedFuture(List(node).asJava: java.util.Collection[Node])
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        val resources = asked.asScala.toList.collect { case resource: ConfigResource => resource }
        KuiTopicAdminResults.describeConfigs(
          resources.map(r => r -> KafkaFuture.completedFuture(config)).toMap.asJava
        )
    }

    for {
      missingWriter <- writerOver(adminWith(brokerConfig(Nil)))
      missing <- missingWriter.autoCreateEnabled(cluster)
      nullValueWriter <- writerOver(
        adminWith(brokerConfig(List(brokerEntry("auto.create.topics.enable", null))))
      )
      nullValue <- nullValueWriter.autoCreateEnabled(cluster)
      malformedWriter <- writerOver(
        adminWith(brokerConfig(List(brokerEntry("auto.create.topics.enable", "maybe"))))
      )
      malformed <- malformedWriter.autoCreateEnabled(cluster)
    } yield {
      assertEquals(missing, None)
      assertEquals(nullValue, None)
      assertEquals(malformed, None)
    }
  }

  test("autoCreateEnabled returns None and logs at debug when describeCluster or describeConfigs fails") {
    val node = new Node(1, "broker-1.example", 9092)
    val clusterFailure = new TimeoutException("describeCluster timed out")
    val configFailure = new TopicAuthorizationException("no broker describeConfigs acl")

    val failingClusterAdmin = StubAdmin { case ("describeCluster", _) =>
      KuiTopicAdminResults.describeCluster(
        KuiTopicAdminResults.failed[java.util.Collection[Node]](clusterFailure)
      )
    }
    val failingConfigAdmin = StubAdmin {
      case ("describeCluster", _) =>
        KuiTopicAdminResults.describeCluster(
          KafkaFuture.completedFuture(List(node).asJava: java.util.Collection[Node])
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        val resources = asked.asScala.toList.collect { case resource: ConfigResource => resource }
        KuiTopicAdminResults.describeConfigs(
          resources.map(r => r -> KuiTopicAdminResults.failed[Config](configFailure)).toMap.asJava
        )
    }

    for {
      (clusterWriter, _, clusterLogger) <- writerAndLoggerOver(failingClusterAdmin)
      clusterResult <- clusterWriter.autoCreateEnabled(cluster)
      clusterEntries <- clusterLogger.entries
      (configWriter, _, configLogger) <- writerAndLoggerOver(failingConfigAdmin)
      configResult <- configWriter.autoCreateEnabled(cluster)
      configEntries <- configLogger.entries
    } yield {
      assertEquals(clusterResult, None)
      assertEquals(configResult, None)
      assert(clusterEntries.exists(e => e.level == "debug" && e.throwable.isDefined), clusterEntries.toString)
      assert(configEntries.exists(e => e.level == "debug" && e.throwable.isDefined), configEntries.toString)
    }
  }

  // ------------------------------------------------------------------ cancellation & failing logger

  test("cancelling write operations cancels underlying per-resource AdminClient KafkaFutures") {
    val topicId = org.apache.kafka.common.Uuid.fromString("AAAAAAAAAAAAAAAAAAAAAQ")
    val change = TopicConfigChange
      .of(set = Map("retention.ms" -> "60000"), remove = Set.empty)
      .getOrElse(fail("valid config change"))
    val brokerNode = new Node(1, "broker-1.example", 9092)

    def assertCancels(
        adminFor: (CompletableFuture[Unit], KafkaFutureImpl[?]) => Admin,
        invoke: KafkaTopicWriter[IO] => IO[Any],
        label: String
    ): IO[Unit] = {
      val pending = new KafkaFutureImpl[java.lang.Void]()
      val called = new CompletableFuture[Unit]()
      for {
        writer <- writerOver(adminFor(called, pending))
        fiber <- invoke(writer).start
        _ <- IO.fromCompletableFuture(IO.pure(called))
        _ <- fiber.cancel
      } yield assert(pending.isCancelled, s"$label left its underlying KafkaFuture pending on cancel")
    }

    val createCheck = {
      val spec = NewTopicSpec
        .of(orders, partitions = Some(3), replicationFactor = Some(1), config = Map.empty)
        .getOrElse(fail("valid new topic spec"))
      val pendingAll = new KafkaFutureImpl[java.lang.Void]()
      val pendingValue = new KafkaFutureImpl[java.lang.Void]()
      val called = new CompletableFuture[Unit]()
      val admin = StubAdmin { case ("createTopics", _) =>
        val _ = called.complete(())
        KuiTopicAdminResults.createTopicsPending(
          pendingAll,
          Map(orders.value -> (pendingValue: KafkaFuture[java.lang.Void])).asJava
        )
      }
      for {
        writer <- writerOver(admin)
        fiber <- writer.create(cluster, spec).start
        _ <- IO.fromCompletableFuture(IO.pure(called))
        _ <- fiber.cancel
      } yield {
        assert(pendingAll.isCancelled, "create left result.all() future pending on cancel")
        assert(pendingValue.isCancelled, "create left result.values() future pending on cancel")
      }
    }

    val alterCheck = assertCancels(
      (called, pending) =>
        StubAdmin { case ("incrementalAlterConfigs", _) =>
          val _ = called.complete(())
          KuiTopicAdminResults.alterConfigs(
            Map(
              new ConfigResource(ConfigResource.Type.TOPIC, orders.value) ->
                pending.asInstanceOf[KafkaFuture[java.lang.Void]]
            ).asJava
          )
        },
      _.alterConfig(cluster, orders, change),
      "alterConfig"
    )

    val partitionsCheck = assertCancels(
      (called, pending) =>
        StubAdmin { case ("createPartitions", _) =>
          val _ = called.complete(())
          KuiTopicAdminResults.createPartitions(
            Map(orders.value -> pending.asInstanceOf[KafkaFuture[java.lang.Void]]).asJava
          )
        },
      _.increasePartitions(cluster, orders, 12),
      "increasePartitions"
    )

    val deleteCheck = assertCancels(
      (called, pending) =>
        StubAdmin { case ("deleteTopics", _) =>
          val _ = called.complete(())
          KuiTopicAdminResults.deleteTopicNames(
            Map(orders.value -> pending.asInstanceOf[KafkaFuture[java.lang.Void]]).asJava
          )
        },
      _.delete(cluster, orders),
      "delete"
    )

    val deleteByIdCheck = assertCancels(
      (called, pending) =>
        StubAdmin { case ("deleteTopics", _) =>
          val _ = called.complete(())
          KuiTopicAdminResults.deleteTopicIds(
            Map(topicId -> pending.asInstanceOf[KafkaFuture[java.lang.Void]]).asJava
          )
        },
      _.deleteById(cluster, orders, topicId.toString),
      "deleteById"
    )

    val autoCreateNodesCheck = {
      val pendingNodes = new KafkaFutureImpl[java.util.Collection[Node]]()
      val called = new CompletableFuture[Unit]()
      val admin = StubAdmin { case ("describeCluster", _) =>
        val _ = called.complete(())
        KuiTopicAdminResults.describeCluster(pendingNodes)
      }
      for {
        writer <- writerOver(admin)
        fiber <- writer.autoCreateEnabled(cluster).start
        _ <- IO.fromCompletableFuture(IO.pure(called))
        _ <- fiber.cancel
      } yield assert(
        pendingNodes.isCancelled,
        "autoCreateEnabled left describeCluster().nodes() future pending on cancel"
      )
    }

    val autoCreateConfigsCheck = {
      val pendingConfig = new KafkaFutureImpl[Config]()
      val called = new CompletableFuture[Unit]()
      val brokerResource = new ConfigResource(ConfigResource.Type.BROKER, "1")
      val admin = StubAdmin {
        case ("describeCluster", _) =>
          KuiTopicAdminResults.describeCluster(
            KafkaFuture.completedFuture(List(brokerNode).asJava: java.util.Collection[Node])
          )
        case ("describeConfigs", _) =>
          val _ = called.complete(())
          KuiTopicAdminResults.describeConfigs(
            Map(brokerResource -> (pendingConfig: KafkaFuture[Config])).asJava
          )
      }
      for {
        writer <- writerOver(admin)
        fiber <- writer.autoCreateEnabled(cluster).start
        _ <- IO.fromCompletableFuture(IO.pure(called))
        _ <- fiber.cancel
      } yield assert(
        pendingConfig.isCancelled,
        "autoCreateEnabled left describeConfigs resource future pending on cancel"
      )
    }

    createCheck >> alterCheck >> partitionsCheck >> deleteCheck >> deleteByIdCheck >>
      autoCreateNodesCheck >> autoCreateConfigsCheck
  }

  test("every TopicWriter method is total across unknown clusters and unexpected Admin failures") {
    val unknown = ClusterId.unsafe("no-such-cluster")
    val spec = NewTopicSpec
      .of(orders, partitions = Some(3), replicationFactor = Some(1), config = Map.empty)
      .getOrElse(fail("valid new topic spec"))
    val change = TopicConfigChange
      .of(set = Map("retention.ms" -> "60000"), remove = Set.empty)
      .getOrElse(fail("valid config change"))
    val topicId = org.apache.kafka.common.Uuid.fromString("AAAAAAAAAAAAAAAAAAAAAQ").toString
    val explodingAdmin = StubAdmin { case _ =>
      throw new RuntimeException("unexpected admin client failure")
    }

    def runAll(
        steps: List[IO[Either[Throwable, Either[TopicError, Unit]]]]
    ): IO[List[Either[Throwable, Either[TopicError, Unit]]]] =
      steps.foldLeft(IO.pure(List.empty[Either[Throwable, Either[TopicError, Unit]]])) { (acc, step) =>
        for {
          soFar <- acc
          next <- step
        } yield soFar :+ next
      }

    for {
      writer <- writerOver(explodingAdmin)
      unknownWrites <- runAll(
        List(
          writer.create(unknown, spec).attempt,
          writer.alterConfig(unknown, orders, change).attempt,
          writer.increasePartitions(unknown, orders, 12).attempt,
          writer.delete(unknown, orders).attempt,
          writer.deleteById(unknown, orders, topicId).attempt
        )
      )
      unknownAutoCreate <- writer.autoCreateEnabled(unknown).attempt
      failingWrites <- runAll(
        List(
          writer.create(cluster, spec).attempt,
          writer.alterConfig(cluster, orders, change).attempt,
          writer.increasePartitions(cluster, orders, 12).attempt,
          writer.delete(cluster, orders).attempt,
          writer.deleteById(cluster, orders, topicId).attempt
        )
      )
      failingAutoCreate <- writer.autoCreateEnabled(cluster).attempt
    } yield {
      unknownWrites.foreach {
        case Right(Left(TopicError.ClusterNotFound(id))) => assertEquals(id, unknown)
        case other => fail(s"expected Right(Left(ClusterNotFound)), got $other")
      }
      assertEquals(unknownAutoCreate, Right(None))

      failingWrites.foreach {
        case Right(Left(_: TopicError)) => ()
        case other => fail(s"expected Right(Left(TopicError)), got $other")
      }
      assertEquals(failingAutoCreate, Right(None))
    }
  }

  test("failing logger does not replace primary TopicError or autoCreateEnabled None") {
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("log appender full"))
    val admin = StubAdmin {
      case ("deleteTopics", _) =>
        KuiTopicAdminResults.deleteTopicNames(
          Map(
            orders.value -> KuiTopicAdminResults.failed[java.lang.Void](
              new TopicAuthorizationException("no delete acl")
            )
          ).asJava
        )
      case ("describeCluster", _) =>
        KuiTopicAdminResults.describeCluster(
          KuiTopicAdminResults.failed[java.util.Collection[Node]](new TimeoutException("cluster down"))
        )
    }

    for {
      pool <- RecordingAdminPool(admin)
      writer = new KafkaTopicWriter[IO](pool, id => Option.when(id == cluster)(connection), failingLogger)
      deleted <- writer.delete(cluster, orders)
      autoCreate <- writer.autoCreateEnabled(cluster)
    } yield {
      assertEquals(deleted, Left(TopicError.Forbidden("TopicAuthorization")))
      assertEquals(autoCreate, None)
    }
  }

  test("credential-bearing Kafka exceptions never leak raw messages into write or autoCreateEnabled logs") {
    val sentinel = "SENTINEL-writer-secret-773"
    val spec = NewTopicSpec
      .of(
        orders,
        partitions = Some(3),
        replicationFactor = Some(1),
        config = Map("ssl.key.password" -> sentinel)
      )
      .getOrElse(fail("valid new topic spec"))

    val cases: List[(String, Throwable)] = List(
      "ConfigException" -> new org.apache.kafka.common.config.ConfigException(
        s"Invalid value $sentinel for configuration ssl.key.password"
      ),
      "InvalidConfigurationException" -> new org.apache.kafka.common.errors.InvalidConfigurationException(
        s"Rejected value $sentinel for ssl.key.password"
      ),
      "SaslAuthenticationException" -> new org.apache.kafka.common.errors.SaslAuthenticationException(
        s"SASL failed with password $sentinel"
      ),
      "KafkaClientConfigurationFailure" -> kui.kafka.KafkaClientConfigurationFailure(
        kui.kernel.error.InfrastructureError.Unreachable("kafka", s"bad config $sentinel")
      )
    )

    cases.foldLeft(IO.unit) { case (acc, (label, failure)) =>
      acc *> {
        val admin = StubAdmin { case _ => throw failure }
        for {
          tuple <- writerAndLoggerOver(admin)
          (writer, _, logger) = tuple
          writeResult <- writer.create(cluster, spec)
          autoCreate <- writer.autoCreateEnabled(cluster)
          entries <- logger.entries
        } yield {
          assert(writeResult.isLeft, s"$label: expected write failure, got $writeResult")
          assertEquals(autoCreate, None, s"$label: expected autoCreateEnabled None")
          assert(entries.size >= 2, s"$label: expected logs from write and autoCreateEnabled, got $entries")
          entries.foreach { entry =>
            assertEquals(entry.throwable, None, s"$label: raw credential-bearing throwable was logged")
            assert(entry.context.contains("error.type"), s"$label: missing error.type in ${entry.context}")
            assert(!entry.message.contains(sentinel), s"$label: message leaked sentinel: ${entry.message}")
            assert(
              !entry.context.values.exists(_.contains(sentinel)),
              s"$label: context leaked sentinel: ${entry.context}"
            )
          }
        }
      }
    }
  }
}
