package kui.config.store

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import org.apache.kafka.common.errors.{
  ClusterAuthorizationException,
  DisconnectException,
  SaslAuthenticationException,
  SslAuthenticationException,
  TimeoutException as KafkaTimeoutException,
  TopicAuthorizationException,
  TopicExistsException
}
import org.typelevel.log4cats.LoggerFactory

import kui.config.StoreConfig
import kui.kernel.PositiveInt
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Deterministic unit tests for [[StoreBootstrap]] over its `BootstrapAdmin` seam, running in virtual time
  * without Docker.
  */
final class StoreBootstrapSuite extends KuiIOSuite {

  private val bootstrapServers: String = "kafka-1:9092"
  private val replicationFactor: Short = 3.toShort

  private val topics: StoreTopics = StoreTopics.of(
    StoreConfig.Default.copy(
      replicationFactor = replicationFactor,
      minInSyncReplicas = PositiveInt.unsafe(2)
    )
  )

  private val validShape: StoreBootstrap.TopicShape =
    StoreBootstrap.TopicShape(partitions = 1, replicationFactor = 3)

  private val validConfigs: Map[String, Map[String, String]] =
    topics.managedNow.map(topic => topic.name -> topic.creationConfig).toMap

  private def loggerFactory(logger: FakeStructuredLogger[IO]): LoggerFactory[IO] =
    StoreFixtures.loggerFactory(logger)

  private def staticAdmin(
      shapes: Map[String, StoreBootstrap.TopicShape],
      configs: Map[String, Map[String, String]],
      describeCalls: Ref[IO, List[String]],
      createOutcome: StoreTopic => IO[Unit] = _ => IO.unit
  ): StoreBootstrap.BootstrapAdmin[IO] =
    new StoreBootstrap.BootstrapAdmin[IO] {
      def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] =
        describeCalls.update(_ :+ name).as(shapes.get(name))

      def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] =
        createOutcome(topic)

      def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] =
        IO.pure(configs.view.filterKeys(names.contains).toMap)
    }

  test("unset required topic setting fails with TopicIncompatible instead of silently passing") {
    val missingCleanupPolicy = validConfigs.updated(
      topics.config.name,
      validConfigs(topics.config.name) - "cleanup.policy"
    )
    val shapes = topics.managedNow.map(_.name -> validShape).toMap

    for {
      logger <- FakeStructuredLogger[IO]
      describeCalls <- Ref.of[IO, List[String]](Nil)
      given LoggerFactory[IO] = loggerFactory(logger)
      result <- StoreBootstrap.ensureTopicsWith[IO](
        staticAdmin(shapes, missingCleanupPolicy, describeCalls),
        topics,
        replicationFactor,
        bootstrapServers
      )
    } yield assertEquals(
      result,
      Left(StoreError.TopicIncompatible(topics.config.name, "cleanup.policy", "compact", "<unset>"))
    )
  }

  test("unset max.message.bytes on files topic fails with TopicIncompatible(<unset>)") {
    val missingMaxBytes = validConfigs.updated(
      topics.files.name,
      validConfigs(topics.files.name) - "max.message.bytes"
    )
    val shapes = topics.managedNow.map(_.name -> validShape).toMap

    for {
      logger <- FakeStructuredLogger[IO]
      describeCalls <- Ref.of[IO, List[String]](Nil)
      given LoggerFactory[IO] = loggerFactory(logger)
      result <- StoreBootstrap.ensureTopicsWith[IO](
        staticAdmin(shapes, missingMaxBytes, describeCalls),
        topics,
        replicationFactor,
        bootstrapServers
      )
    } yield assertEquals(
      result,
      Left(
        StoreError.TopicIncompatible(
          topics.files.name,
          "max.message.bytes",
          topics.files.required("max.message.bytes"),
          "<unset>"
        )
      )
    )
  }

  test("existing valid topics skip redundant second describe and succeed") {
    val shapes = topics.managedNow.map(_.name -> validShape).toMap

    for {
      logger <- FakeStructuredLogger[IO]
      describeCalls <- Ref.of[IO, List[String]](Nil)
      given LoggerFactory[IO] = loggerFactory(logger)
      result <- StoreBootstrap.ensureTopicsWith[IO](
        staticAdmin(shapes, validConfigs, describeCalls),
        topics,
        replicationFactor,
        bootstrapServers
      )
      calls <- describeCalls.get
      entries <- logger.entries
    } yield {
      assertEquals(result, Right(()))
      // Described once per wanted topic — no redundant describe when created.isEmpty.
      assertEquals(calls, topics.managedNow.map(_.name))
      assert(!entries.exists(_.message.contains("store topic created")), entries.map(_.message).toString)
      assert(entries.exists(_.message.contains("store topics validated")), entries.map(_.message).toString)
    }
  }

  test("failed topic creation does not log store topic created") {
    for {
      logger <- FakeStructuredLogger[IO]
      describeCalls <- Ref.of[IO, List[String]](Nil)
      given LoggerFactory[IO] = loggerFactory(logger)
      result <- StoreBootstrap.ensureTopicsWith[IO](
        staticAdmin(
          shapes = Map.empty,
          configs = validConfigs,
          describeCalls = describeCalls,
          createOutcome = _ => IO.raiseError(new TopicAuthorizationException("denied"))
        ),
        topics,
        replicationFactor,
        bootstrapServers
      )
      entries <- logger.entries
    } yield {
      assert(result.isLeft, result.toString)
      assert(
        result.swap.exists(_.message.contains("not authorized")),
        result.toString
      )
      assert(
        !entries.exists(_.message.contains("store topic created")),
        s"failed create logged creation success: ${entries.map(_.message)}"
      )
      assert(entries.exists(_.level == "error"), entries.toString)
    }
  }

  test("create retries visibility in virtual time and accepts concurrent TopicExistsException") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      attempts <- Ref.of[IO, Int](0)
      created <- Ref.of[IO, List[String]](Nil)
      given LoggerFactory[IO] = loggerFactory(logger)
      admin = new StoreBootstrap.BootstrapAdmin[IO] {
        def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] =
          attempts.modify { count =>
            val next = count + 1
            // Initial describe (calls 1..2): absent. First two visibility polls (calls 3..6): still absent.
            // Third visibility poll (calls 7..8): both topics visible.
            val visible = next >= 7
            (next, Option.when(visible)(validShape))
          }

        def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] =
          created.update(_ :+ topic.name) >> {
            if topic.name == topics.files.name then IO.raiseError(new TopicExistsException("race"))
            else IO.unit
          }

        def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] =
          IO.pure(validConfigs.view.filterKeys(names.contains).toMap)
      }
      timed <- StoreBootstrap
        .ensureTopicsWith[IO](admin, topics, replicationFactor, bootstrapServers)
        .timed
      createdNames <- created.get
      entries <- logger.entries
    } yield (timed, createdNames, entries)

    TestControl.executeEmbed(program).map { case ((elapsed, result), createdNames, entries) =>
      assertEquals(result, Right(()))
      assertEquals(createdNames, topics.managedNow.map(_.name))
      assertEquals(elapsed, 500.millis)
      assertEquals(entries.count(_.message.contains("store topic created")), 2)
      assert(entries.exists(_.message.contains("store topics validated")), entries.map(_.message).toString)
    }
  }

  test("exhausting visibility retries fails explicitly instead of silently skipping partition validation") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      describeConfigsCalls <- Ref.of[IO, Int](0)
      given LoggerFactory[IO] = loggerFactory(logger)
      admin = new StoreBootstrap.BootstrapAdmin[IO] {
        def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] =
          // Only config topic ever becomes visible; files topic stays absent across every retry.
          IO.pure(Option.when(name == topics.config.name)(validShape))

        def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] = IO.unit

        def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] =
          describeConfigsCalls.update(_ + 1).as(validConfigs)
      }
      timed <- StoreBootstrap
        .ensureTopicsWith[IO](admin, topics, replicationFactor, bootstrapServers)
        .timed
      configChecks <- describeConfigsCalls.get
    } yield (timed, configChecks)

    TestControl.executeEmbed(program).map { case ((elapsed, result), configChecks) =>
      assertEquals(elapsed, 5.seconds)
      assertEquals(configChecks, 0)
      result match {
        case Left(StoreError.Unreachable(servers, why)) =>
          assertEquals(servers, bootstrapServers)
          assert(why.contains("has not settled"), why)
        case other => fail(s"expected Unreachable after visibility retries exhausted, got $other")
      }
    }
  }

  test("wrong partition count fails with TopicIncompatible while replication factor mismatch only warns") {
    val wrongPartitions = Map(
      topics.config.name -> StoreBootstrap.TopicShape(partitions = 3, replicationFactor = 1),
      topics.files.name -> validShape
    )
    val validPartitionsDifferentRf = Map(
      topics.config.name -> StoreBootstrap.TopicShape(partitions = 1, replicationFactor = 1),
      topics.files.name -> validShape
    )

    for {
      logger1 <- FakeStructuredLogger[IO]
      calls1 <- Ref.of[IO, List[String]](Nil)
      badPartitions <- StoreBootstrap.ensureTopicsWith[IO](
        staticAdmin(wrongPartitions, validConfigs, calls1),
        topics,
        replicationFactor,
        bootstrapServers
      )(using IO.asyncForIO, loggerFactory(logger1))
      logger2 <- FakeStructuredLogger[IO]
      calls2 <- Ref.of[IO, List[String]](Nil)
      warnOnly <- StoreBootstrap.ensureTopicsWith[IO](
        staticAdmin(validPartitionsDifferentRf, validConfigs, calls2),
        topics,
        replicationFactor,
        bootstrapServers
      )(using IO.asyncForIO, loggerFactory(logger2))
      warnEntries <- logger2.entries
    } yield {
      assertEquals(
        badPartitions,
        Left(StoreError.TopicIncompatible(topics.config.name, StoreTopics.PartitionsSetting, "1", "3"))
      )
      assertEquals(warnOnly, Right(()))
      assert(
        warnEntries.exists(e => e.level == "warn" && e.message.contains("replicationFactor=1")),
        warnEntries.toString
      )
    }
  }

  test("ensureTopicsWithTimesOutWhenDescribeHangs") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      given LoggerFactory[IO] = loggerFactory(logger)
      hangingAdmin = new StoreBootstrap.BootstrapAdmin[IO] {
        def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] = IO.never
        def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] = IO.unit
        def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] = IO.pure(validConfigs)
      }
      timed <- StoreBootstrap
        .ensureTopicsWith[IO](hangingAdmin, topics, replicationFactor, bootstrapServers, timeout = 5.seconds)
        .timed
      entries <- logger.entries
    } yield (timed, entries)

    TestControl.executeEmbed(program).map { case ((elapsed, result), entries) =>
      assertEquals(elapsed, 5.seconds)
      assertEquals(result, Left(StoreError.Unreachable(bootstrapServers, "connection timed out")))
      assert(entries.exists(_.level == "error"), entries.toString)
    }
  }

  test("ensureTopicsWithTimesOutWhenVisibilityLoopExceedsBudget") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      given LoggerFactory[IO] = loggerFactory(logger)
      unsettledAdmin = new StoreBootstrap.BootstrapAdmin[IO] {
        def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] = IO.pure(None)
        def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] = IO.unit
        def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] = IO.pure(validConfigs)
      }
      timed <- StoreBootstrap
        .ensureTopicsWith[IO](unsettledAdmin, topics, replicationFactor, bootstrapServers, timeout = 1.second)
        .timed
    } yield timed

    TestControl.executeEmbed(program).map { case (elapsed, result) =>
      assertEquals(elapsed, 1.second)
      assertEquals(result, Left(StoreError.Unreachable(bootstrapServers, "connection timed out")))
    }
  }

  test("ensureTopicsWithTimesOutWhenDescribeConfigsHangs") {
    val shapes = topics.managedNow.map(_.name -> validShape).toMap
    val program = for {
      logger <- FakeStructuredLogger[IO]
      given LoggerFactory[IO] = loggerFactory(logger)
      hangingValidateAdmin = new StoreBootstrap.BootstrapAdmin[IO] {
        def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] = IO.pure(shapes.get(name))
        def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] = IO.unit
        def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] = IO.never
      }
      timed <- StoreBootstrap
        .ensureTopicsWith[IO](
          hangingValidateAdmin,
          topics,
          replicationFactor,
          bootstrapServers,
          timeout = 3.seconds
        )
        .timed
    } yield timed

    TestControl.executeEmbed(program).map { case (elapsed, result) =>
      assertEquals(elapsed, 3.seconds)
      assertEquals(result, Left(StoreError.Unreachable(bootstrapServers, "connection timed out")))
    }
  }

  test("classifyUnwrapsCauseChainsForAuthTimeoutAndDisconnectErrors") {
    val wrappedTopicAuth =
      new java.util.concurrent.ExecutionException(new TopicAuthorizationException("denied"))
    val wrappedClusterAuth =
      new RuntimeException("outer", new ClusterAuthorizationException("cluster denied"))
    val wrappedSasl =
      new RuntimeException("outer", new SaslAuthenticationException("bad creds"))
    val wrappedSsl =
      new RuntimeException("outer", new SslAuthenticationException("bad cert"))
    val wrappedKafkaTimeout =
      new RuntimeException("outer", new KafkaTimeoutException("broker timed out"))
    val wrappedJavaTimeout =
      new RuntimeException("outer", new java.util.concurrent.TimeoutException("effect timed out"))
    val wrappedDisconnect =
      new RuntimeException("outer", new DisconnectException("refused"))
    val wrappedSslException =
      new RuntimeException("outer", new javax.net.ssl.SSLHandshakeException("bad handshake"))
    val wrappedSaslException =
      new RuntimeException("outer", new javax.security.sasl.SaslException("bad sasl"))

    val cycleA = new IllegalStateException("a")
    val cycleB = new IllegalStateException("b", cycleA)
    val _ = cycleA.initCause(cycleB)

    assert(StoreBootstrap.classify(wrappedTopicAuth, bootstrapServers).message.contains("not authorized"))
    assert(StoreBootstrap.classify(wrappedClusterAuth, bootstrapServers).message.contains("not authorized"))
    assertEquals(
      StoreBootstrap.classify(wrappedSasl, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "authentication failed")
    )
    assertEquals(
      StoreBootstrap.classify(wrappedSsl, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "authentication failed")
    )
    assertEquals(
      StoreBootstrap.classify(wrappedSslException, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "authentication failed")
    )
    assertEquals(
      StoreBootstrap.classify(wrappedSaslException, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "authentication failed")
    )
    assertEquals(
      StoreBootstrap.classify(wrappedKafkaTimeout, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "connection timed out")
    )
    assertEquals(
      StoreBootstrap.classify(wrappedJavaTimeout, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "connection timed out")
    )
    assertEquals(
      StoreBootstrap.classify(wrappedDisconnect, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "connection refused")
    )
    assertEquals(
      StoreBootstrap.classify(cycleA, bootstrapServers),
      StoreError.Unreachable(bootstrapServers, "the admin client failed with IllegalStateException")
    )
  }

  test("failingOrThrowingLoggerNeverMasksStoreErrorsOrAbortsBootstrap") {
    val factories: List[(String, LoggerFactory[IO])] = List(
      "raised" -> StoreFixtures.failingLoggerFactory(IO.raiseError(new RuntimeException("logger raised"))),
      "sync-throw" -> StoreFixtures.failingLoggerFactory(
        throw new IllegalStateException("logger sync throw")
      )
    )

    val rfDiffShapes = Map(
      topics.config.name -> StoreBootstrap.TopicShape(partitions = 1, replicationFactor = 1),
      topics.files.name -> validShape
    )
    val advisoryConfigs = validConfigs.updated(
      topics.config.name,
      validConfigs(topics.config.name).updated("min.cleanable.dirty.ratio", "0.5")
    )
    val incompatibleConfigs = validConfigs.updated(
      topics.config.name,
      validConfigs(topics.config.name) - "cleanup.policy"
    )

    factories.traverse_ { case (label, factory) =>
      given LoggerFactory[IO] = factory
      val program = for {
        // 1. Creation + advisory warnings + validation success.
        created <- Ref.of[IO, Set[String]](Set.empty)
        creatingAdmin = new StoreBootstrap.BootstrapAdmin[IO] {
          def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] =
            created.get.map(done => Option.when(done.contains(name))(rfDiffShapes(name)))
          def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] =
            created.update(_ + topic.name)
          def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] =
            IO.pure(advisoryConfigs.view.filterKeys(names.contains).toMap)
        }
        createResult <- StoreBootstrap.ensureTopicsWith[IO](
          creatingAdmin,
          topics,
          replicationFactor,
          bootstrapServers
        )

        // 2. Incompatible topic returns typed StoreError instead of logger failure.
        describeCalls <- Ref.of[IO, List[String]](Nil)
        incompatibleResult <- StoreBootstrap.ensureTopicsWith[IO](
          staticAdmin(rfDiffShapes, incompatibleConfigs, describeCalls),
          topics,
          replicationFactor,
          bootstrapServers
        )

        // 3. Timeout returns typed StoreError.Unreachable instead of logger failure.
        hangingAdmin = new StoreBootstrap.BootstrapAdmin[IO] {
          def describeTopic(name: String): IO[Option[StoreBootstrap.TopicShape]] = IO.never
          def createTopic(topic: StoreTopic, replicationFactor: Short): IO[Unit] = IO.unit
          def describeConfigs(names: List[String]): IO[Map[String, Map[String, String]]] =
            IO.pure(validConfigs)
        }
        timeoutResult <- StoreBootstrap.ensureTopicsWith[IO](
          hangingAdmin,
          topics,
          replicationFactor,
          bootstrapServers,
          timeout = 1.second
        )
      } yield (createResult, incompatibleResult, timeoutResult)

      TestControl.executeEmbed(program).map { case (createResult, incompatibleResult, timeoutResult) =>
        assertEquals(createResult, Right(()), clue = label)
        assertEquals(
          incompatibleResult,
          Left(StoreError.TopicIncompatible(topics.config.name, "cleanup.policy", "compact", "<unset>")),
          clue = label
        )
        assertEquals(
          timeoutResult,
          Left(StoreError.Unreachable(bootstrapServers, "connection timed out")),
          clue = label
        )
      }
    }
  }
}
