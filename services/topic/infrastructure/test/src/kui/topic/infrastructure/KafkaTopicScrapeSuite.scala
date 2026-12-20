package kui.topic.infrastructure

import java.util.concurrent.CompletableFuture

import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{
  Admin,
  Config,
  ConfigEntry,
  KuiTopicAdminResults,
  ListOffsetsResult,
  LogDirDescription,
  ReplicaInfo,
  TopicDescription,
  TopicListing
}
import org.apache.kafka.common.config.{ConfigException, ConfigResource}
import org.apache.kafka.common.errors.{
  ClusterAuthorizationException,
  IllegalSaslStateException,
  KafkaStorageException,
  SaslAuthenticationException,
  TimeoutException,
  TopicAuthorizationException,
  UnknownTopicOrPartitionException,
  UnsupportedSaslMechanismException,
  UnsupportedVersionException
}
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node, TopicCollection, TopicPartition, Uuid}

import kui.kafka.{AdminClientPool, AdminMetrics, KafkaClientConfigurationFailure}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.InfrastructureError
import kui.kernel.{ClusterId, TopicName}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}
import kui.topic.domain.TopicError

/** The batched cleanup-policy read, driven through the adapter rather than around it.
  *
  * `KafkaTopicAdminSuite` beside this one asserts the pure conversions, and W2-08's acceptance case for "a
  * `describeConfigs` failure costs the column, not the page" was met there by a hand-built snapshot whose
  * `policy` was already `None` — an arrangement that satisfies the rule by construction and could never have
  * failed. The three claims `KafkaTopicAdmin.cleanupPolicies`'s twelve-line scaladoc makes are about what
  * happens when a *call* fails, and this is where a call fails.
  */
final class KafkaTopicScrapeSuite extends KuiIOSuite {

  private val cluster = ClusterId.unsafe("local")

  private val connection = ClusterConnection(
    id = cluster,
    bootstrapServers = BootstrapServers.unsafe("broker-1:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private val broker = new Node(1, "broker-1.example", 9092)

  private def description(name: String, id: Uuid): TopicDescription =
    new TopicDescription(
      name,
      false,
      List(
        new org.apache.kafka.common.TopicPartitionInfo(
          0,
          broker,
          List(broker).asJava,
          List(broker).asJava
        )
      ).asJava,
      java.util.Set.of[org.apache.kafka.common.acl.AclOperation](),
      id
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

  /** A cluster of `names`, every topic describable, whose configuration answers as `policy` says.
    *
    * `policy` returning `Left` is Kafka's per-resource failure — `describeConfigs` hands back one future per
    * resource — and `batchFails` is the other one: the whole call refused, which is what an admin client that
    * lost its connection mid-scrape does.
    */
  private def cluster(
      names: List[String],
      policy: String => Either[Throwable, String],
      batchFails: Boolean = false,
      topicId: Uuid = Uuid.ZERO_UUID
  ): Admin =
    StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )

      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KafkaFuture.completedFuture(description(name, topicId)))
            .toMap
            .asJava
        )

      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )

      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id =>
              id -> KafkaFuture.completedFuture(
                Map(
                  "/var/lib/kafka/data" -> new LogDirDescription(
                    null,
                    Map.empty[TopicPartition, ReplicaInfo].asJava,
                    1000L,
                    900L
                  )
                ).asJava
              )
            )
            .toMap
            .asJava
        )

      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        if batchFails then throw new TopicAuthorizationException("this cluster refuses describeConfigs")
        else
          KuiTopicAdminResults.describeConfigs(
            asked.asScala.toList
              .collect { case resource: ConfigResource => resource }
              .map(resource =>
                resource -> (policy(resource.name) match {
                  case Left(refusal) => KuiTopicAdminResults.failed[Config](refusal)
                  case Right(value) => KafkaFuture.completedFuture(policyConfig(value))
                })
              )
              .toMap
              .asJava
          )
    }

  private def adminOver(client: Admin): IO[(KafkaTopicAdmin[IO], RecordingAdminPool)] =
    adminAndLoggerOver(client).map { case (admin, pool, _) => (admin, pool) }

  private def adminAndLoggerOver(
      client: Admin
  ): IO[(KafkaTopicAdmin[IO], RecordingAdminPool, FakeStructuredLogger[IO])] =
    for {
      pool <- RecordingAdminPool(client)
      logger <- FakeStructuredLogger[IO]
    } yield (new KafkaTopicAdmin[IO](pool, _ => Some(connection), "__", logger), pool, logger)

  private def pooledAdmin(
      client: Admin
  ): Resource[IO, (KafkaTopicAdmin[IO], Ref[IO, Int], FakeStructuredLogger[IO])] =
    for {
      created <- Resource.eval(Ref.of[IO, Int](0))
      logger <- Resource.eval(FakeStructuredLogger[IO])
      factory: AdminClientPool.Factory[IO] = (_, _, _) => Resource.eval(created.update(_ + 1).as(client))
      pool <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory, Some(logger))
    } yield (new KafkaTopicAdmin[IO](pool, _ => Some(connection), "__", logger), created, logger)

  test("topic detail retains Kafka identity but never treats the zero UUID as known") {
    val id = Uuid.fromString("AAAAAAAAAAAAAAAAAAAAAQ")
    for {
      (known, _) <- adminOver(cluster(List("orders"), _ => Right("delete"), topicId = id))
      detail <- known.detail(cluster, TopicName.unsafe("orders"))
      (unknown, _) <- adminOver(cluster(List("orders"), _ => Right("delete")))
      absent <- unknown.detail(cluster, TopicName.unsafe("orders"))
    } yield {
      assertEquals(detail.map(_.topicId), Right(Some(id.toString)))
      assertEquals(absent.map(_.topicId), Right(None))
    }
  }

  test("aDescribeConfigsThatFailedForOneTopicLeavesThatRowsPolicyAbsentAndFillsTheOthers") {
    // `delete` is Kafka's own default, so the failure mode this guards is not a blank cell: it is a row
    // confidently labelled `delete` for a topic that might be `compact`.
    val client = cluster(
      List("orders", "audit"),
      {
        case "audit" => Left(new TopicAuthorizationException("audit"))
        case _ => Right("compact")
      }
    )

    for {
      (admin, _) <- adminOver(client)
      scraped <- admin.scrape(cluster)
    } yield {
      val rows = scraped.toOption.map(_.topics.map(row => row.name.value -> row.cleanupPolicy).toMap)

      assertEquals(rows, Some(Map("orders" -> Some("compact"), "audit" -> None)))
    }
  }

  test("aWholeBatchFailureLeavesEveryPolicyAbsentAndTheScrapeStillAnswers") {
    // The `handleErrorWith` around the batch. Without it the scrape fails, and a topics screen that went
    // blank because one cosmetic column could not be read would be a worse answer than the em dash.
    val client = cluster(List("orders", "audit"), _ => Right("compact"), batchFails = true)

    for {
      (admin, _) <- adminOver(client)
      scraped <- admin.scrape(cluster)
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"the scrape failed over a cleanup policy: $scraped"))

      assertEquals(result.topics.map(_.name), List(TopicName.unsafe("audit"), TopicName.unsafe("orders")))
      assertEquals(result.topics.flatMap(_.cleanupPolicy), Nil)
      // The rows are rows, not a partial page: an unreadable configuration is not an unreadable topic.
      assertEquals(result.incomplete, Map.empty[TopicName, String])
    }
  }

  test("aTopicKuiMaySeeAndMayNotDescribeCostsItsSettingsTabAndNotTheWholePage") {
    // The one place in this adapter where a typed failure is deliberately turned back into a value. A 403
    // here would take the topic page down and the partitions the user *is* entitled to see would vanish
    // with the tab they are not; the port's own scaladoc requires the conversion. Removing it left
    // `./mill libs.__.test + services.*` at 2633/2633.
    val client = cluster(List("orders"), _ => Right("compact"), batchFails = true)

    for {
      (admin, _) <- adminOver(client)
      view <- admin.config(cluster, TopicName.unsafe("orders"))
    } yield view match {
      case Right(kui.topic.domain.TopicConfigView.NotPermitted(detail)) =>
        assert(detail.nonEmpty, "a refusal the operator is shown must say something")
      case other =>
        fail(s"a refused describeConfigs must be a NotPermitted view rather than an error: $other")
    }
  }

  test("aTopicWhoseSettingsCanBeReadStillAnswersWithThem") {
    // The positive half, so the case above is not satisfied by an adapter that always answers NotPermitted.
    val client = cluster(List("orders"), _ => Right("compact"))

    for {
      (admin, _) <- adminOver(client)
      view <- admin.config(cluster, TopicName.unsafe("orders"))
    } yield view match {
      case Right(kui.topic.domain.TopicConfigView.Entries(entries)) =>
        assertEquals(entries.map(_.name), List("cleanup.policy"))
      case other => fail(s"a readable configuration must be settings: $other")
    }
  }

  test("tenThousandTopicsCostFiftyConfigCallsAndNotTenThousand") {
    // The number the adapter's own scaladoc publishes. It was arithmetic nobody had run: a `grouped` that
    // lost its argument, or a fold that asked per row, returns exactly the same policies.
    val names = (1 to 10000).toList.map(index => f"topic-$index%05d")
    val client = cluster(names, _ => Right("delete"))

    for {
      (admin, pool) <- adminOver(client)
      scraped <- admin.scrape(cluster)
      configCalls <- pool.runsOf("describeConfigs.batch")
    } yield {
      assertEquals(scraped.toOption.map(_.topics.size), Some(10000))
      assertEquals(configCalls, 50)
    }
  }

  test("describeTopics propagates reconnect failures, invalidates the client, and aborts remaining batches") {
    val names = (1 to 1200).toList.map(index => f"topic-$index%04d")
    val timeout = new TimeoutException("timed out talking to broker")
    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KuiTopicAdminResults.failed[TopicDescription](timeout))
            .toMap
            .asJava
        )
    }

    for {
      (admin, pool, logger) <- adminAndLoggerOver(client)
      scraped <- admin.scrape(cluster)
      describeCalls <- pool.runsOf("describeTopics")
      entries <- logger.entries
      rebuilt <- pooledAdmin(client).use { case (pooled, created, _) =>
        for {
          first <- pooled.scrape(cluster)
          second <- pooled.scrape(cluster)
          count <- created.get
        } yield (first, second, count)
      }
    } yield {
      assertEquals(scraped, Left(TopicError.Unreachable("Timeout", retryable = true)))
      // 1200 topics with default topicChunkSize=200 => 6 batches; aborting on batch 1 avoids timeout amplification.
      assertEquals(describeCalls, 1)
      assert(
        entries.exists(e => e.level == "warn" && e.throwable.contains(timeout)),
        s"expected warn log with unwrapped timeout, got $entries"
      )
      // Real AdminClientPool saw the escaped TimeoutException and invalidated the client between scrapes.
      assertEquals(rebuilt._1, Left(TopicError.Unreachable("Timeout", retryable = true)))
      assertEquals(rebuilt._2, Left(TopicError.Unreachable("Timeout", retryable = true)))
      assertEquals(rebuilt._3, 2)
    }
  }

  test("describeTopics suppresses per-topic authorization failures into incomplete without invalidating") {
    val names = List("orders", "secret")
    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map {
              case "secret" =>
                "secret" -> KuiTopicAdminResults.failed[TopicDescription](
                  new TopicAuthorizationException("no acl")
                )
              case name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID))
            }
            .toMap
            .asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
            .toMap
            .asJava
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("delete")))
            .toMap
            .asJava
        )
    }

    pooledAdmin(client).use { case (pooled, created, _) =>
      for {
        first <- pooled.scrape(cluster)
        second <- pooled.scrape(cluster)
        count <- created.get
      } yield {
        val result = first.toOption.getOrElse(fail(s"expected partial scrape success, got $first"))
        assertEquals(result.topics.map(_.name), List(TopicName.unsafe("orders")))
        assertEquals(result.incomplete.keySet, Set(TopicName.unsafe("secret")))
        assertEquals(second, first)
        // Client was NOT invalidated because TopicAuthorizationException is suppressible.
        assertEquals(count, 1)
      }
    }
  }

  test("cleanupPolicies lets reconnect failures invalidate the client and short-circuits remaining batches") {
    val names = (1 to 600).toList.map(index => f"topic-$index%04d")
    val timeout = new TimeoutException("describeConfigs timed out")
    val client = cluster(names, _ => Left(timeout))

    for {
      (admin, pool, logger) <- adminAndLoggerOver(client)
      scraped <- admin.scrape(cluster)
      configCalls <- pool.runsOf("describeConfigs.batch")
      entries <- logger.entries
      rebuilt <- pooledAdmin(client).use { case (pooled, created, _) =>
        for {
          _ <- pooled.scrape(cluster)
          _ <- pooled.scrape(cluster)
          count <- created.get
        } yield count
      }
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"cleanupPolicies failure must not drop rows: $scraped"))
      assertEquals(result.topics.size, 600)
      assertEquals(result.topics.flatMap(_.cleanupPolicy), Nil)
      // 600 topics = 3 batches of 200; short-circuiting stops after batch 1.
      assertEquals(configCalls, 1)
      assert(entries.exists(e => e.level == "warn" && e.throwable.contains(timeout)))
      // Real pool invalidated the client on the escaped TimeoutException and rebuilt it for the second scrape.
      assertEquals(rebuilt, 2)
    }
  }

  test("listOffsets short-circuits remaining batches and latest bound on reconnect timeout") {
    val names = (1 to 2500).toList.map(index => f"topic-$index%04d")
    val timeout = new TimeoutException("listOffsets timed out")
    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID)))
            .toMap
            .asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KuiTopicAdminResults.failed[ListOffsetsResult.ListOffsetsResultInfo](timeout)
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
            .toMap
            .asJava
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("delete")))
            .toMap
            .asJava
        )
    }

    for {
      (admin, pool, logger) <- adminAndLoggerOver(client)
      scraped <- admin.scrape(cluster)
      earliestCalls <- pool.runsOf("listOffsets.earliest")
      latestCalls <- pool.runsOf("listOffsets.latest")
      entries <- logger.entries
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"listOffsets failure must not drop rows: $scraped"))
      assertEquals(result.topics.size, 2500)
      assertEquals(earliestCalls, 1)
      assertEquals(latestCalls, 0)
      assert(entries.exists(e => e.level == "warn" && e.throwable.contains(timeout)))
    }
  }

  test("withConnection logs infra failures at warn and domain refusals at debug without leaking text") {
    val authErr = new SaslAuthenticationException("bad secret for User:CN=svc-kui")
    val notFoundErr = new UnknownTopicOrPartitionException("missing topic")
    val client = StubAdmin { case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
      val name = asked.topicNames.asScala.head
      val err = if name == "missing" then notFoundErr else authErr
      KuiTopicAdminResults.describeTopics(
        Map(name -> KuiTopicAdminResults.failed[TopicDescription](err)).asJava
      )
    }

    for {
      (admin, _, logger) <- adminAndLoggerOver(client)
      missing <- admin.detail(cluster, TopicName.unsafe("missing"))
      authFailed <- admin.detail(cluster, TopicName.unsafe("orders"))
      entries <- logger.entries
    } yield {
      assertEquals(missing, Left(TopicError.NotFound(TopicName.unsafe("missing"))))
      assertEquals(authFailed, Left(TopicError.Unreachable("SaslAuthentication", retryable = false)))
      assert(entries.exists(e => e.level == "debug" && e.throwable.contains(notFoundErr)))
      assert(
        entries.exists(e =>
          e.level == "warn" &&
            e.throwable.isEmpty &&
            e.context.get("error.type").contains(classOf[SaslAuthenticationException].getName) &&
            e.context.get("error.detail").contains("SaslAuthentication") &&
            !e.message.contains("bad secret") &&
            !e.context.values.exists(_.contains("bad secret"))
        ),
        s"expected sanitized warn log for SaslAuthenticationException, got $entries"
      )
    }
  }

  test("detail logs cleanupPolicy config read failures at debug rather than swallowing silently") {
    val refusal = new TopicAuthorizationException("no describeConfigs acl")
    val client = cluster(List("orders"), _ => Left(refusal))

    for {
      (admin, _, logger) <- adminAndLoggerOver(client)
      detail <- admin.detail(cluster, TopicName.unsafe("orders"))
      entries <- logger.entries
    } yield {
      assertEquals(detail.map(_.cleanupPolicy), Right(None))
      assert(
        entries.exists(e => e.level == "debug" && e.throwable.contains(refusal)),
        s"expected debug log with unwrapped cleanupPolicy failure, got $entries"
      )
    }
  }

  test("scrape and detail log a warning when dropping malformed partition metadata") {
    val broker2 = new Node(2, "broker-2.example", 9092)
    val malformedDescription = new TopicDescription(
      "orders",
      false,
      List(
        // Valid partition 0
        new org.apache.kafka.common.TopicPartitionInfo(0, broker, List(broker).asJava, List(broker).asJava),
        // Impossible partition 1: ISR contains broker2 which is not in replicas
        new org.apache.kafka.common.TopicPartitionInfo(
          1,
          broker,
          List(broker).asJava,
          List(broker, broker2).asJava
        )
      ).asJava,
      java.util.Set.of[org.apache.kafka.common.acl.AclOperation](),
      Uuid.ZERO_UUID
    )

    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          Map("orders" -> new TopicListing("orders", Uuid.randomUuid(), false)).asJava
        )
      case ("describeTopics", _) =>
        KuiTopicAdminResults.describeTopics(
          Map("orders" -> KafkaFuture.completedFuture(malformedDescription)).asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
            .toMap
            .asJava
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("delete")))
            .toMap
            .asJava
        )
    }

    for {
      (admin, _, logger) <- adminAndLoggerOver(client)
      scraped <- admin.scrape(cluster)
      detailed <- admin.detail(cluster, TopicName.unsafe("orders"))
      entries <- logger.entries
    } yield {
      assertEquals(scraped.map(_.topics.map(_.partitionCount)), Right(List(1)))
      assertEquals(detailed.map(_.partitions.map(_.partition.value)), Right(List(0)))
      val warns = entries.filter(_.level == "warn")
      assertEquals(warns.size, 2)
      warns.foreach { entry =>
        assertEquals(entry.context.get("cluster.id"), Some(cluster.value))
        assertEquals(entry.context.get("topic"), Some("orders"))
        assertEquals(entry.context.get("partition"), Some("1"))
        assert(entry.message.contains("in-sync replica"), entry.message)
      }
    }
  }

  test("logDirsOf suspends describeLogDirs so a synchronous TimeoutException invalidates the admin pool") {
    val syncTimeout = new TimeoutException("synchronous describeLogDirs timeout")
    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          Map("orders" -> new TopicListing("orders", Uuid.randomUuid(), false)).asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID)))
            .toMap
            .asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", _) =>
        throw syncTimeout
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("delete")))
            .toMap
            .asJava
        )
    }

    pooledAdmin(client).use { case (pooled, created, _) =>
      for {
        first <- pooled.scrape(cluster)
        afterFirst <- created.get
        second <- pooled.scrape(cluster)
        afterSecond <- created.get
      } yield {
        val result = first.toOption.getOrElse(fail(s"scrape must survive logDirs failure: $first"))
        assertEquals(result.topics.map(_.sizeBytes), List(None))
        assertEquals(second.map(_.topics.map(_.sizeBytes)), Right(List(None)))
        // Pool observed the suspended TimeoutException inside `logDirsOf`, invalidated generation 1,
        // and rebuilt generation 2 for `cleanupPolicies` in scrape 1 (then generation 3 in scrape 2).
        assertEquals(afterFirst, 2)
        assertEquals(afterSecond, 3)
      }
    }
  }

  test("cancelling a multi-topic describeTopics batch cancels every pending KafkaFuture in the batch") {
    val names = List("orders", "payments", "shipments")
    val futures = new java.util.LinkedHashMap[String, KafkaFuture[TopicDescription]]()
    val pending = names.map { name =>
      val future = new KafkaFutureImpl[TopicDescription]()
      futures.put(name, future)
      future
    }

    val called = new CompletableFuture[Unit]()
    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", _) =>
        val _ = called.complete(())
        KuiTopicAdminResults.describeTopics(futures)
    }

    for {
      (admin, _) <- adminOver(client)
      fiber <- admin.scrape(cluster).start
      _ <- IO.fromCompletableFuture(IO.pure(called))
      _ <- fiber.cancel
    } yield assert(pending.forall(_.isCancelled), s"expected all pending futures cancelled: $pending")
  }

  test("early reconnect failure in describeTopics cancels every remaining pending KafkaFuture in the batch") {
    val names = List("orders", "payments", "shipments")
    val futures = new java.util.LinkedHashMap[String, KafkaFuture[TopicDescription]]()
    futures.put("orders", KuiTopicAdminResults.failed[TopicDescription](new TimeoutException("boom")))
    val remaining = List("payments", "shipments").map { name =>
      val future = new KafkaFutureImpl[TopicDescription]()
      futures.put(name, future)
      future
    }

    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", _) =>
        KuiTopicAdminResults.describeTopics(futures)
    }

    for {
      (admin, _) <- adminOver(client)
      scraped <- admin.scrape(cluster)
    } yield {
      assertEquals(scraped, Left(TopicError.Unreachable("Timeout", retryable = true)))
      assert(remaining.forall(_.isCancelled), s"expected remaining futures cancelled: $remaining")
    }
  }

  test("cancelling a multi-topic cleanupPolicies batch cancels every pending KafkaFuture in the batch") {
    val names = List("orders", "payments", "shipments")
    val futures = new java.util.LinkedHashMap[ConfigResource, KafkaFuture[Config]]()
    val pending = names.map { name =>
      val future = new KafkaFutureImpl[Config]()
      futures.put(new ConfigResource(ConfigResource.Type.TOPIC, name), future)
      future
    }

    val called = new CompletableFuture[Unit]()
    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID)))
            .toMap
            .asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
            .toMap
            .asJava
        )
      case ("describeConfigs", _) =>
        val _ = called.complete(())
        KuiTopicAdminResults.describeConfigs(futures)
    }

    for {
      (admin, _) <- adminOver(client)
      fiber <- admin.scrape(cluster).start
      _ <- IO.fromCompletableFuture(IO.pure(called))
      _ <- fiber.cancel
    } yield assert(pending.forall(_.isCancelled), s"expected all pending config futures cancelled: $pending")
  }

  test("early reconnect failure in cleanupPolicies cancels remaining pending KafkaFutures in the batch") {
    val names = List("orders", "payments", "shipments")
    val futures = new java.util.LinkedHashMap[ConfigResource, KafkaFuture[Config]]()
    futures.put(
      new ConfigResource(ConfigResource.Type.TOPIC, "orders"),
      KuiTopicAdminResults.failed[Config](new TimeoutException("describeConfigs timeout"))
    )
    val remaining = List("payments", "shipments").map { name =>
      val future = new KafkaFutureImpl[Config]()
      futures.put(new ConfigResource(ConfigResource.Type.TOPIC, name), future)
      future
    }

    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID)))
            .toMap
            .asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
            .toMap
            .asJava
        )
      case ("describeConfigs", _) =>
        KuiTopicAdminResults.describeConfigs(futures)
    }

    for {
      (admin, _) <- adminOver(client)
      scraped <- admin.scrape(cluster)
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape must survive cleanupPolicies timeout: $scraped"))
      assertEquals(result.topics.size, 3)
      assertEquals(result.topics.flatMap(_.cleanupPolicy), Nil)
      assert(remaining.forall(_.isCancelled), s"expected remaining config futures cancelled: $remaining")
    }
  }

  test(
    "scrape sums non-future replica sizes across brokers and log dirs and withholds unreadable broker topics"
  ) {
    val broker2 = new Node(2, "broker-2.example", 9092)
    val broker3 = new Node(3, "broker-3.example", 9092)
    val ordersTp0 = new TopicPartition("orders", 0)
    val ordersTp1 = new TopicPartition("orders", 1)
    val paymentsTp0 = new TopicPartition("payments", 0)

    val ordersDesc = new TopicDescription(
      "orders",
      false,
      List(
        new org.apache.kafka.common.TopicPartitionInfo(
          0,
          broker,
          List(broker, broker2).asJava,
          List(broker, broker2).asJava
        ),
        new org.apache.kafka.common.TopicPartitionInfo(
          1,
          broker2,
          List(broker2).asJava,
          List(broker2).asJava
        )
      ).asJava
    )
    val paymentsDesc = new TopicDescription(
      "payments",
      false,
      List(
        new org.apache.kafka.common.TopicPartitionInfo(
          0,
          broker,
          List(broker, broker3).asJava,
          List(broker, broker3).asJava
        )
      ).asJava
    )

    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          Map(
            "orders" -> new TopicListing("orders", Uuid.randomUuid(), false),
            "payments" -> new TopicListing("payments", Uuid.randomUuid(), false)
          ).asJava
        )
      case ("describeTopics", _) =>
        KuiTopicAdminResults.describeTopics(
          Map(
            "orders" -> KafkaFuture.completedFuture(ordersDesc),
            "payments" -> KafkaFuture.completedFuture(paymentsDesc)
          ).asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map { id =>
              val future = id.intValue match {
                case 1 =>
                  KafkaFuture.completedFuture(
                    Map(
                      "/data/1a" -> new LogDirDescription(
                        null,
                        Map(
                          ordersTp0 -> new ReplicaInfo(1000L, 0L, false),
                          paymentsTp0 -> new ReplicaInfo(500L, 0L, false)
                        ).asJava,
                        10_000L,
                        9_000L
                      ),
                      "/data/1b" -> new LogDirDescription(
                        null,
                        Map(
                          ordersTp0 -> new ReplicaInfo(9999L, 0L, true)
                        ).asJava,
                        10_000L,
                        9_000L
                      )
                    ).asJava
                  )
                case 2 =>
                  KafkaFuture.completedFuture(
                    Map(
                      "/data/2" -> new LogDirDescription(
                        null,
                        Map(
                          ordersTp0 -> new ReplicaInfo(1200L, 0L, false),
                          ordersTp1 -> new ReplicaInfo(300L, 0L, false)
                        ).asJava,
                        10_000L,
                        9_000L
                      )
                    ).asJava
                  )
                case _ =>
                  KuiTopicAdminResults.failed[java.util.Map[String, LogDirDescription]](
                    new TimeoutException("broker 3 disk stalled")
                  )
              }
              id -> future
            }
            .toMap
            .asJava
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("delete")))
            .toMap
            .asJava
        )
    }

    for {
      (admin, _) <- adminOver(client)
      scraped <- admin.scrape(cluster)
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape failed: $scraped"))
      val sizesByName = result.topics.map(row => row.name.value -> row.sizeBytes).toMap
      // orders: tp0 = 1000 (broker1, future 9999 excluded) + 1200 (broker2) = 2200; tp1 = 300 (broker2); total = 2500
      assertEquals(sizesByName.get("orders"), Some(Some(2500L)))
      // payments: replica on broker 3 timed out, so size must be withheld as None
      assertEquals(sizesByName.get("payments"), Some(None))
    }
  }

  test("scrape drops null, reserved, and illegal topic names from broker metadata with sanitized warnings") {
    val listings = new java.util.LinkedHashMap[String, TopicListing]()
    listings.put("orders", new TopicListing("orders", Uuid.randomUuid(), false))
    listings.put("null-key", new TopicListing(null, Uuid.randomUuid(), false))
    listings.put(".", new TopicListing(".", Uuid.randomUuid(), false))
    listings.put("..", new TopicListing("..", Uuid.randomUuid(), false))
    listings.put("bad/name\nforged", new TopicListing("bad/name\nforged", Uuid.randomUuid(), false))

    val describeMap = new java.util.LinkedHashMap[String, KafkaFuture[TopicDescription]]()
    describeMap.put("orders", KafkaFuture.completedFuture(description("orders", Uuid.ZERO_UUID)))
    describeMap.put("bad name", KafkaFuture.completedFuture(description("bad name", Uuid.ZERO_UUID)))

    val configMap = new java.util.LinkedHashMap[ConfigResource, KafkaFuture[Config]]()
    configMap.put(
      new ConfigResource(ConfigResource.Type.TOPIC, "orders"),
      KafkaFuture.completedFuture(policyConfig("compact"))
    )
    configMap.put(
      new ConfigResource(ConfigResource.Type.TOPIC, ".."),
      KafkaFuture.completedFuture(policyConfig("delete"))
    )

    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(listings)
      case ("describeTopics", _) =>
        KuiTopicAdminResults.describeTopics(describeMap)
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
            .toMap
            .asJava
        )
      case ("describeConfigs", _) =>
        KuiTopicAdminResults.describeConfigs(configMap)
    }

    for {
      (admin, _, logger) <- adminAndLoggerOver(client)
      scraped <- admin.scrape(cluster)
      entries <- logger.entries
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape must drop malformed names, not fail: $scraped"))
      assertEquals(result.topics.map(_.name), List(TopicName.unsafe("orders")))
      assertEquals(result.topics.map(_.cleanupPolicy), List(Some("compact")))
      assertEquals(result.incomplete, Map.empty[TopicName, String])

      val malformedWarns =
        entries.filter(e => e.level == "warn" && e.message.contains("dropping malformed topic name"))
      // 4 in listTopics (null, ".", "..", "bad/name\nforged") + 1 in describeTopics + 1 in describeConfigs.batch
      assertEquals(malformedWarns.size, 6)
      assert(malformedWarns.forall(_.context.get("cluster.id").contains(cluster.value)))
      assert(malformedWarns.exists(_.context.get("topic.raw").contains("<null>")))
      assert(malformedWarns.exists(_.context.get("topic.raw").contains("bad/name?forged")))
      assert(
        malformedWarns.forall(entry => !entry.context.getOrElse("topic.raw", "").contains("\n")),
        s"control characters must be sanitized from structured log context: $malformedWarns"
      )
    }
  }

  // ---------------------------------------------------------------------- Item 2: cluster-wide abort

  test("KafkaAdminSupport classifies cluster-wide permanent failures as aborting and clamps batchSize") {
    val permanentFailures: List[Throwable] = List(
      new UnsupportedSaslMechanismException("bad mechanism"),
      new IllegalSaslStateException("illegal state"),
      new ConfigException("invalid config"),
      KafkaClientConfigurationFailure(InfrastructureError.AuthFailed("kafka")),
      new UnsupportedVersionException("too old"),
      new ClusterAuthorizationException("no cluster acl")
    )

    permanentFailures.foreach { failure =>
      assert(KafkaAdminSupport.isClusterWidePermanent(failure), s"expected permanent: $failure")
      assert(KafkaAdminSupport.isClusterWideAbort(failure), s"expected abort: $failure")
    }

    val topicAuth = new TopicAuthorizationException("topic acl missing")
    assert(!KafkaAdminSupport.isClusterWidePermanent(topicAuth))
    assert(!KafkaAdminSupport.isClusterWideAbort(topicAuth))

    for {
      batchSizes <- Ref.of[IO, List[Int]](Nil)
      result <- KafkaAdminSupport.runBatched[IO, Int, Int, Int](List(1, 2, 3), batchSize = 0)(
        runBatch = batch => batchSizes.update(_ :+ batch.size).as(batch.map(i => i -> (i * 10))),
        onAbort = (_, _) => IO.unit,
        onBatchFailure = (_, _) => IO.unit
      )
      observed <- batchSizes.get
    } yield {
      assertEquals(observed, List(1, 1, 1))
      assertEquals(result, (Map(1 -> 10, 2 -> 20, 3 -> 30), false))
    }
  }

  List(
    "UnsupportedVersionException" -> new UnsupportedVersionException("broker too old"),
    "ClusterAuthorizationException" -> new ClusterAuthorizationException("cluster describe denied")
  ).foreach { case (label, clusterError) =>
    test(s"listOffsets and cleanupPolicies abort after batch 1 on $label") {
      // 2500 topics with default chunk sizes (200) => 13 offset batches and 13 config batches
      val names = (1 to 2500).toList.map(index => f"topic-$index%04d")
      val client = StubAdmin {
        case ("listTopics", _) =>
          KuiTopicAdminResults.listTopics(
            names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
          )
        case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
          KuiTopicAdminResults.describeTopics(
            asked.topicNames.asScala.toList
              .map(name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID)))
              .toMap
              .asJava
          )
        case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
          new ListOffsetsResult(
            asked.keySet.asScala.toList
              .collect { case partition: TopicPartition => partition }
              .map(partition =>
                partition ->
                  KuiTopicAdminResults.failed[ListOffsetsResult.ListOffsetsResultInfo](clusterError)
              )
              .toMap
              .asJava
          )
        case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
          KuiTopicAdminResults.describeLogDirs(
            asked.asScala.toList
              .collect { case id: Integer => id }
              .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
              .toMap
              .asJava
          )
        case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
          KuiTopicAdminResults.describeConfigs(
            asked.asScala.toList
              .collect { case resource: ConfigResource => resource }
              .map(resource => resource -> KuiTopicAdminResults.failed[Config](clusterError))
              .toMap
              .asJava
          )
      }

      for {
        (admin, pool) <- adminOver(client)
        scraped <- admin.scrape(cluster)
        earliestCalls <- pool.runsOf("listOffsets.earliest")
        latestCalls <- pool.runsOf("listOffsets.latest")
        configCalls <- pool.runsOf("describeConfigs.batch")
      } yield {
        val result = scraped.toOption.getOrElse(fail(s"scrape must survive $label: $scraped"))
        assertEquals(result.topics.size, 2500)
        assertEquals(earliestCalls, 1)
        assertEquals(latestCalls, 0)
        assertEquals(configCalls, 1)
      }
    }
  }

  test("listOffsets and cleanupPolicies still continue across batches on TopicAuthorizationException") {
    // 600 topics => 3 config batches of 200; batch 1 fails with TopicAuthorizationException while batch 2 & 3 succeed
    val names = (1 to 600).toList.map(index => f"topic-$index%04d")
    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID)))
            .toMap
            .asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> KafkaFuture.completedFuture(Map.empty[String, LogDirDescription].asJava))
            .toMap
            .asJava
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        val resources = asked.asScala.toList.collect { case resource: ConfigResource => resource }
        if resources.exists(_.name == "topic-0001") then
          throw new TopicAuthorizationException("batch 1 denied")
        else
          KuiTopicAdminResults.describeConfigs(
            resources
              .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("compact")))
              .toMap
              .asJava
          )
    }

    for {
      (admin, pool) <- adminOver(client)
      scraped <- admin.scrape(cluster)
      configCalls <- pool.runsOf("describeConfigs.batch")
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape failed: $scraped"))
      assertEquals(configCalls, 3)
      assertEquals(result.topics.count(_.cleanupPolicy.contains("compact")), 400)
      assertEquals(result.topics.count(_.cleanupPolicy.isEmpty), 200)
    }
  }

  // ---------------------------------------------------------------------- Item 3: describeOne null safety

  test("detail maps null topicNameValues, omitted topic key, and null TopicDescription to NotFound") {
    val missing = TopicName.unsafe("ghost")
    // `DescribeTopicsResult.ofTopicIds(...)` produces a real Kafka result whose `topicNameValues()` is null.
    val nullMapClient = StubAdmin { case ("describeTopics", _) =>
      KuiTopicAdminResults.describeTopicIds(Map.empty[Uuid, KafkaFuture[TopicDescription]].asJava)
    }
    val omittedKeyClient = StubAdmin { case ("describeTopics", _) =>
      KuiTopicAdminResults.describeTopics(Map.empty[String, KafkaFuture[TopicDescription]].asJava)
    }
    val nullDescFuture = new KafkaFutureImpl[TopicDescription]()
    val _ = nullDescFuture.complete(null)
    val nullDescClient = StubAdmin { case ("describeTopics", _) =>
      KuiTopicAdminResults.describeTopics(
        Map(missing.value -> (nullDescFuture: KafkaFuture[TopicDescription])).asJava
      )
    }

    List(
      "null topicNameValues" -> nullMapClient,
      "omitted topic key" -> omittedKeyClient,
      "completedFuture(null)" -> nullDescClient
    ).traverse_ { case (label, client) =>
      pooledAdmin(client).use { case (pooled, created, _) =>
        for {
          first <- pooled.detail(cluster, missing)
          second <- pooled.detail(cluster, missing)
          count <- created.get
        } yield {
          assertEquals(first, Left(TopicError.NotFound(missing)), label)
          assertEquals(second, Left(TopicError.NotFound(missing)), label)
          assertEquals(count, 1, s"$label must not invalidate AdminClientPool")
        }
      }
    }
  }

  // ---------------------------------------------------------------------- Item 4: logDirs readability

  test(
    "logDirsOf marks brokers unreadable on offline log dir errors, omitted keys, and negative replica sizes"
  ) {
    val broker2 = new Node(2, "broker-2.example", 9092)
    val broker3 = new Node(3, "broker-3.example", 9092)
    val broker4 = new Node(4, "broker-4.example", 9092)
    val broker5 = new Node(5, "broker-5.example", 9092)

    def multiReplicaDesc(name: String, primary: Node, secondary: Node): TopicDescription =
      new TopicDescription(
        name,
        false,
        List(
          new org.apache.kafka.common.TopicPartitionInfo(
            0,
            primary,
            List(primary, secondary).asJava,
            List(primary, secondary).asJava
          )
        ).asJava
      )

    val descriptions = Map(
      "healthy" -> multiReplicaDesc("healthy", broker, broker2),
      "offline-dir" -> multiReplicaDesc("offline-dir", broker, broker3),
      "omitted-broker" -> multiReplicaDesc("omitted-broker", broker, broker4),
      "negative-size" -> multiReplicaDesc("negative-size", broker, broker5)
    )

    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          descriptions.keys.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", _) =>
        KuiTopicAdminResults.describeTopics(
          descriptions.view.mapValues(KafkaFuture.completedFuture).toMap.asJava
        )
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        val ids = asked.asScala.toList.collect { case id: Integer => id }
        val entries = ids.flatMap { id =>
          id.intValue match {
            case 1 =>
              Some(
                id -> KafkaFuture.completedFuture(
                  Map(
                    "/data/1" -> new LogDirDescription(
                      null,
                      Map(
                        new TopicPartition("healthy", 0) -> new ReplicaInfo(1000L, 0L, false),
                        new TopicPartition("offline-dir", 0) -> new ReplicaInfo(500L, 0L, false),
                        new TopicPartition("omitted-broker", 0) -> new ReplicaInfo(500L, 0L, false),
                        new TopicPartition("negative-size", 0) -> new ReplicaInfo(500L, 0L, false)
                      ).asJava,
                      10_000L,
                      9_000L
                    )
                  ).asJava
                )
              )
            case 2 =>
              Some(
                id -> KafkaFuture.completedFuture(
                  Map(
                    "/data/2" -> new LogDirDescription(
                      null,
                      Map(new TopicPartition("healthy", 0) -> new ReplicaInfo(1500L, 0L, false)).asJava,
                      10_000L,
                      9_000L
                    )
                  ).asJava
                )
              )
            case 3 =>
              Some(
                id -> KafkaFuture.completedFuture(
                  Map(
                    "/data/3-offline" -> new LogDirDescription(
                      new KafkaStorageException("disk offline"),
                      Map.empty[TopicPartition, ReplicaInfo].asJava,
                      -1L,
                      -1L
                    )
                  ).asJava
                )
              )
            case 4 =>
              // Broker 4 omitted from descriptions() map entirely.
              None
            case 5 =>
              Some(
                id -> KafkaFuture.completedFuture(
                  Map(
                    "/data/5" -> new LogDirDescription(
                      null,
                      Map(new TopicPartition("negative-size", 0) -> new ReplicaInfo(-1L, 0L, false)).asJava,
                      10_000L,
                      9_000L
                    )
                  ).asJava
                )
              )
            case _ => None
          }
        }
        KuiTopicAdminResults.describeLogDirs(entries.toMap.asJava)
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("delete")))
            .toMap
            .asJava
        )
    }

    pooledAdmin(client).use { case (pooled, created, _) =>
      for {
        scraped <- pooled.scrape(cluster)
        poolCreations <- created.get
      } yield {
        val result = scraped.toOption.getOrElse(fail(s"scrape failed: $scraped"))
        val sizes = result.topics.map(row => row.name.value -> row.sizeBytes).toMap
        assertEquals(sizes.get("healthy"), Some(Some(2500L)))
        assertEquals(sizes.get("offline-dir"), Some(None))
        assertEquals(sizes.get("omitted-broker"), Some(None))
        assertEquals(sizes.get("negative-size"), Some(None))
        // None of these broker-local unreadable responses should invalidate the AdminClient.
        assertEquals(poolCreations, 1)
      }
    }
  }

  // ---------------------------------------------------------------------- Item 5: multi-wave replicaSizes

  private def multiBrokerConnection(parallelism: Int): ClusterConnection =
    connection.copy(admin = connection.admin.copy(parallelism = parallelism))

  private def eightBrokerTopics: Map[String, TopicDescription] =
    (1 to 8).map { id =>
      val node = new Node(id, s"broker-$id.example", 9092)
      val name = f"topic-b$id%02d"
      val desc = new TopicDescription(
        name,
        false,
        List(
          new org.apache.kafka.common.TopicPartitionInfo(0, node, List(node).asJava, List(node).asJava)
        ).asJava
      )
      name -> desc
    }.toMap

  private def multiBrokerClient(
      topics: Map[String, TopicDescription],
      onLogDirs: Int => KafkaFuture[java.util.Map[String, LogDirDescription]]
  ): Admin =
    StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          topics.keys.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", _) =>
        KuiTopicAdminResults.describeTopics(topics.view.mapValues(KafkaFuture.completedFuture).toMap.asJava)
      case ("listOffsets", (asked: java.util.Map[?, ?]) :: _) =>
        new ListOffsetsResult(
          asked.keySet.asScala.toList
            .collect { case partition: TopicPartition => partition }
            .map(partition =>
              partition -> KafkaFuture.completedFuture(
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty[Integer])
              )
            )
            .toMap
            .asJava
        )
      case ("describeLogDirs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeLogDirs(
          asked.asScala.toList
            .collect { case id: Integer => id }
            .map(id => id -> onLogDirs(id.intValue))
            .toMap
            .asJava
        )
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(resource => resource -> KafkaFuture.completedFuture(policyConfig("delete")))
            .toMap
            .asJava
        )
    }

  private def singleBrokerLogDir(
      brokerId: Int,
      bytes: Long
  ): KafkaFuture[java.util.Map[String, LogDirDescription]] =
    KafkaFuture.completedFuture(
      Map(
        s"/data/$brokerId" -> new LogDirDescription(
          null,
          Map(new TopicPartition(f"topic-b$brokerId%02d", 0) -> new ReplicaInfo(bytes, 0L, false)).asJava,
          10_000L,
          9_000L
        )
      ).asJava
    )

  test(
    "replicaSizes aborts remaining waves after wave 1 on cluster-wide timeout with a single pool rebuild"
  ) {
    val topics = eightBrokerTopics
    val timeout = new TimeoutException("cluster timed out")
    val client = multiBrokerClient(
      topics,
      _ => KuiTopicAdminResults.failed[java.util.Map[String, LogDirDescription]](timeout)
    )
    val conn = multiBrokerConnection(parallelism = 2)

    val wave1Futures =
      new java.util.concurrent.ConcurrentLinkedQueue[
        KafkaFutureImpl[java.util.Map[String, LogDirDescription]]
      ]()
    val entered = new java.util.concurrent.atomic.AtomicInteger(0)
    // Hold wave 1's two concurrent describeLogDirs futures until both fibers have borrowed generation 1
    // from the pool, preventing a fiber scheduling race where broker 1 invalidates generation 1 before
    // broker 2 even enters pool.run.
    val pooledClient = multiBrokerClient(
      topics,
      _ => {
        val future = new KafkaFutureImpl[java.util.Map[String, LogDirDescription]]()
        val _ = wave1Futures.add(future)
        if entered.incrementAndGet() >= 2 then {
          Iterator
            .continually(Option(wave1Futures.poll()))
            .takeWhile(_.isDefined)
            .flatten
            .foreach { pending =>
              val _ = pending.completeExceptionally(timeout)
            }
        }
        future
      }
    )

    for {
      pool <- RecordingAdminPool(client)
      logger <- FakeStructuredLogger[IO]
      admin = new KafkaTopicAdmin[IO](pool, _ => Some(conn), "__", logger)
      scraped <- admin.scrape(cluster)
      logDirCalls <- pool.runsOf("describeLogDirs")
      entries <- logger.entries
      rebuilt <- Resource
        .eval(Ref.of[IO, Int](0))
        .flatMap { created =>
          val factory: AdminClientPool.Factory[IO] =
            (_, _, _) => Resource.eval(created.update(_ + 1).as(pooledClient))
          AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory, Some(logger)).map((_, created))
        }
        .use { case (realPool, created) =>
          val pooled = new KafkaTopicAdmin[IO](realPool, _ => Some(conn), "__", logger)
          pooled.scrape(cluster) >> created.get
        }
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape must survive logDirs timeout: $scraped"))
      assertEquals(result.topics.size, 8)
      assert(result.topics.forall(_.sizeBytes.isEmpty), result.topics.map(t => t.name -> t.sizeBytes))
      // 8 brokers with parallelism=2 => 4 waves; aborting after wave 1 makes only 2 describeLogDirs calls.
      assertEquals(logDirCalls, 2)
      assertEquals(entries.count(_.level == "warn"), 1)
      // Pool created generation 1 for listTopics/describeTopics/listOffsets/wave1, invalidated it once on
      // wave 1 timeout, and rebuilt generation 2 once for cleanupPolicies (not 4 times across 4 waves).
      assertEquals(rebuilt, 2)
    }
  }

  test("replicaSizes aborts remaining waves on UnsupportedVersionException without invalidating pool") {
    val topics = eightBrokerTopics
    val unsupported = new UnsupportedVersionException("describeLogDirs unsupported")
    val client = multiBrokerClient(
      topics,
      id =>
        if id == 1 then KuiTopicAdminResults.failed[java.util.Map[String, LogDirDescription]](unsupported)
        else singleBrokerLogDir(id, id.toLong * 100L)
    )
    val conn = multiBrokerConnection(parallelism = 2)

    for {
      pool <- RecordingAdminPool(client)
      logger <- FakeStructuredLogger[IO]
      admin = new KafkaTopicAdmin[IO](pool, _ => Some(conn), "__", logger)
      scraped <- admin.scrape(cluster)
      logDirCalls <- pool.runsOf("describeLogDirs")
      poolCreations <- Resource
        .eval(Ref.of[IO, Int](0))
        .flatMap { created =>
          val factory: AdminClientPool.Factory[IO] =
            (_, _, _) => Resource.eval(created.update(_ + 1).as(client))
          AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory, Some(logger)).map((_, created))
        }
        .use { case (realPool, created) =>
          val pooled = new KafkaTopicAdmin[IO](realPool, _ => Some(conn), "__", logger)
          pooled.scrape(cluster) >> created.get
        }
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape failed: $scraped"))
      val sizes = result.topics.map(row => row.name.value -> row.sizeBytes).toMap
      assertEquals(logDirCalls, 2)
      // Broker 2 answered in wave 1, broker 1 failed and brokers 3..8 were skipped as unreadable.
      assertEquals(sizes.get("topic-b02"), Some(Some(200L)))
      assertEquals(sizes.get("topic-b01"), Some(None))
      (3 to 8).foreach(id => assertEquals(sizes.get(f"topic-b$id%02d"), Some(None)))
      assertEquals(poolCreations, 1)
    }
  }

  test("replicaSizes preserves single-broker fault isolation across waves when one broker stalls") {
    val topics = eightBrokerTopics
    val client = multiBrokerClient(
      topics,
      id =>
        if id == 1 then
          KuiTopicAdminResults.failed[java.util.Map[String, LogDirDescription]](
            new TimeoutException("broker 1 disk stalled")
          )
        else singleBrokerLogDir(id, id.toLong * 100L)
    )
    val conn = multiBrokerConnection(parallelism = 2)

    for {
      pool <- RecordingAdminPool(client)
      logger <- FakeStructuredLogger[IO]
      admin = new KafkaTopicAdmin[IO](pool, _ => Some(conn), "__", logger)
      scraped <- admin.scrape(cluster)
      logDirCalls <- pool.runsOf("describeLogDirs")
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape failed: $scraped"))
      val sizes = result.topics.map(row => row.name.value -> row.sizeBytes).toMap
      // Wave 1 had broker 2 succeed, so waves 2..4 all ran.
      assertEquals(logDirCalls, 8)
      assertEquals(sizes.get("topic-b01"), Some(None))
      (2 to 8).foreach(id => assertEquals(sizes.get(f"topic-b$id%02d"), Some(Some(id.toLong * 100L))))
    }
  }

  test("KafkaAdminSupport.awaitOptionalFuture handles absent, completed, and cancelled futures") {
    val pending = new KafkaFutureImpl[String]()
    val acquired = new CompletableFuture[Unit]()

    for {
      missing <- KafkaAdminSupport.awaitOptionalFuture[IO, String](None)
      present <- KafkaAdminSupport.awaitOptionalFuture[IO, String](Some(KafkaFuture.completedFuture("ok")))
      fiber <- KafkaAdminSupport
        .awaitOptionalFuture[IO, String] {
          val _ = acquired.complete(())
          Some(pending)
        }
        .start
      _ <- IO.fromCompletableFuture(IO.pure(acquired))
      _ <- fiber.cancel
    } yield {
      assertEquals(missing, None)
      assertEquals(present, Some("ok"))
      assert(pending.isCancelled, "cancelling awaitOptionalFuture must cancel the underlying KafkaFuture")
    }
  }

  test("cancelling scrape during listTopics cancels the underlying namesToListings KafkaFuture") {
    val pendingListings = new KafkaFutureImpl[java.util.Map[String, TopicListing]]()
    val called = new CompletableFuture[Unit]()
    val client = StubAdmin { case ("listTopics", _) =>
      val _ = called.complete(())
      KuiTopicAdminResults.listTopicsFuture(pendingListings)
    }

    for {
      (admin, _) <- adminOver(client)
      fiber <- admin.scrape(cluster).start
      _ <- IO.fromCompletableFuture(IO.pure(called))
      _ <- fiber.cancel
    } yield assert(
      pendingListings.isCancelled,
      "cancelling scrape during listTopics left the underlying namesToListings future pending"
    )
  }

  test("cancelling scrape during listOffsets cancels every underlying per-partition KafkaFuture") {
    val names = List("orders", "payments", "shipments")
    val pendingOffsets = names.map { name =>
      new TopicPartition(name, 0) -> new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]()
    }.toMap
    val called = new CompletableFuture[Unit]()

    val client = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map(name => name -> KafkaFuture.completedFuture(description(name, Uuid.ZERO_UUID)))
            .toMap
            .asJava
        )
      case ("listOffsets", _) =>
        val _ = called.complete(())
        new ListOffsetsResult(
          pendingOffsets.map { case (tp, fut) =>
            tp -> (fut: KafkaFuture[ListOffsetsResult.ListOffsetsResultInfo])
          }.asJava
        )
    }

    for {
      (admin, _) <- adminOver(client)
      fiber <- admin.scrape(cluster).start
      _ <- IO.fromCompletableFuture(IO.pure(called))
      _ <- fiber.cancel
    } yield assert(
      pendingOffsets.values.forall(_.isCancelled),
      s"cancelling scrape during listOffsets left per-partition futures pending: $pendingOffsets"
    )
  }

  test("cancelling config cancels the underlying describeConfigs per-resource KafkaFuture") {
    val pendingConfig = new KafkaFutureImpl[Config]()
    val called = new CompletableFuture[Unit]()
    val resource = new ConfigResource(ConfigResource.Type.TOPIC, "orders")

    val client = StubAdmin { case ("describeConfigs", _) =>
      val _ = called.complete(())
      KuiTopicAdminResults.describeConfigs(
        Map(resource -> (pendingConfig: KafkaFuture[Config])).asJava
      )
    }

    for {
      (admin, _) <- adminOver(client)
      fiber <- admin.config(cluster, TopicName.unsafe("orders")).start
      _ <- IO.fromCompletableFuture(IO.pure(called))
      _ <- fiber.cancel
    } yield assert(
      pendingConfig.isCancelled,
      "cancelling config left the underlying describeConfigs resource future pending"
    )
  }

  test("failing logger does not break KafkaTopicAdmin totality or diagnostic/fallback paths") {
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
    val broker2 = new Node(2, "broker-2.example", 9092)
    val malformedOrders = new TopicDescription(
      "orders",
      false,
      List(
        new org.apache.kafka.common.TopicPartitionInfo(0, broker, List(broker).asJava, List(broker).asJava),
        new org.apache.kafka.common.TopicPartitionInfo(
          1,
          broker,
          List(broker).asJava,
          List(broker, broker2).asJava
        )
      ).asJava,
      java.util.Set.of[org.apache.kafka.common.acl.AclOperation](),
      Uuid.ZERO_UUID
    )

    val scrapeClient = StubAdmin {
      case ("listTopics", _) =>
        KuiTopicAdminResults.listTopics(
          Map(
            "orders" -> new TopicListing("orders", Uuid.randomUuid(), false),
            "secret" -> new TopicListing("secret", Uuid.randomUuid(), false),
            "bad/topic" -> new TopicListing("bad/topic", Uuid.randomUuid(), false)
          ).asJava
        )
      case ("describeTopics", (asked: TopicCollection.TopicNameCollection) :: _) =>
        KuiTopicAdminResults.describeTopics(
          asked.topicNames.asScala.toList
            .map {
              case "secret" =>
                "secret" -> KuiTopicAdminResults.failed[TopicDescription](
                  new TopicAuthorizationException("no acl")
                )
              case _ => "orders" -> KafkaFuture.completedFuture(malformedOrders)
            }
            .toMap
            .asJava
        )
      case ("listOffsets", _) =>
        throw new TimeoutException("listOffsets unavailable")
      case ("describeLogDirs", _) =>
        throw new TimeoutException("logDirs unavailable")
      case ("describeConfigs", (asked: java.util.Collection[?]) :: _) =>
        KuiTopicAdminResults.describeConfigs(
          asked.asScala.toList
            .collect { case resource: ConfigResource => resource }
            .map(r => r -> KuiTopicAdminResults.failed[Config](new TopicAuthorizationException("no acl")))
            .toMap
            .asJava
        )
    }

    val failingClient = StubAdmin { case ("describeTopics", _) =>
      KuiTopicAdminResults.describeTopics(
        Map(
          "missing" -> KuiTopicAdminResults.failed[TopicDescription](
            new UnknownTopicOrPartitionException("x")
          )
        ).asJava
      )
    }

    for {
      scrapePool <- RecordingAdminPool(scrapeClient)
      scrapeAdmin = new KafkaTopicAdmin[IO](scrapePool, _ => Some(connection), "__", failingLogger)
      scraped <- scrapeAdmin.scrape(cluster)
      detailed <- scrapeAdmin.detail(cluster, TopicName.unsafe("orders"))
      failPool <- RecordingAdminPool(failingClient)
      failAdmin = new KafkaTopicAdmin[IO](failPool, _ => Some(connection), "__", failingLogger)
      missing <- failAdmin.detail(cluster, TopicName.unsafe("missing"))
    } yield {
      val result = scraped.toOption.getOrElse(fail(s"scrape failed under failing logger: $scraped"))
      assertEquals(result.topics.map(_.name), List(TopicName.unsafe("orders")))
      assertEquals(result.topics.head.cleanupPolicy, None)
      assertEquals(result.incomplete.keySet, Set(TopicName.unsafe("secret")))
      assertEquals(detailed.map(_.cleanupPolicy), Right(None))
      assertEquals(missing, Left(TopicError.NotFound(TopicName.unsafe("missing"))))
    }
  }

  test(
    "scrape honors per-cluster AdminTuning topicChunkSize and partitionChunkSize and clamps non-positive"
  ) {
    val names = (1 to 10).toList.map(index => f"topic-$index%02d")
    val client = cluster(names, _ => Right("delete"))
    val tuned = connection.copy(
      admin = connection.admin.copy(topicChunkSize = 3, partitionChunkSize = 4)
    )
    val zeroed = connection.copy(
      admin = connection.admin.copy(topicChunkSize = 0, partitionChunkSize = -2)
    )

    for {
      tunedPool <- RecordingAdminPool(client)
      logger <- FakeStructuredLogger[IO]
      tunedAdmin = new KafkaTopicAdmin[IO](tunedPool, _ => Some(tuned), "__", logger)
      tunedScraped <- tunedAdmin.scrape(cluster)
      tunedDescribe <- tunedPool.runsOf("describeTopics")
      tunedConfigs <- tunedPool.runsOf("describeConfigs.batch")
      tunedEarliest <- tunedPool.runsOf("listOffsets.earliest")
      tunedLatest <- tunedPool.runsOf("listOffsets.latest")

      clampedPool <- RecordingAdminPool(client)
      clampedAdmin = new KafkaTopicAdmin[IO](clampedPool, _ => Some(zeroed), "__", logger)
      clampedScraped <- clampedAdmin.scrape(cluster)
      clampedDescribe <- clampedPool.runsOf("describeTopics")
      clampedConfigs <- clampedPool.runsOf("describeConfigs.batch")
      clampedEarliest <- clampedPool.runsOf("listOffsets.earliest")
    } yield {
      assertEquals(tunedScraped.map(_.topics.size), Right(10))
      assertEquals(tunedDescribe, 4)
      assertEquals(tunedConfigs, 4)
      assertEquals(tunedEarliest, 3)
      assertEquals(tunedLatest, 3)

      assertEquals(clampedScraped.map(_.topics.size), Right(10))
      assertEquals(clampedDescribe, 10)
      assertEquals(clampedConfigs, 10)
      assertEquals(clampedEarliest, 10)
    }
  }

  test("KafkaAdminSupport.runBatchedInto is referentially transparent across repeated executions") {
    for {
      runCounter <- Ref.of[IO, Int](0)
      effect = KafkaAdminSupport.runBatchedInto[IO, Int, Int, Int](List(1, 2, 3, 4), batchSize = 2)(
        runBatch = (batch, acc) =>
          runCounter.get.map { multiplier =>
            batch.foreach { i =>
              val _ = acc.put(i, i * multiplier)
            }
          },
        onAbort = (_, _) => IO.unit,
        onBatchFailure = (_, _) => IO.unit
      )
      _ <- runCounter.set(10)
      first <- effect
      _ <- runCounter.set(100)
      second <- effect
    } yield {
      assertEquals(first, (Map(1 -> 10, 2 -> 20, 3 -> 30, 4 -> 40), false))
      assertEquals(second, (Map(1 -> 100, 2 -> 200, 3 -> 300, 4 -> 400), false))
    }
  }

  test("ConfiguredClusterProfiles.get resolves configured clusters in O(1) and returns None for unknown") {
    val c1 = ClusterId.unsafe("alpha")
    val c2 = ClusterId.unsafe("beta")
    val unknown = ClusterId.unsafe("gamma")
    val configs = List(
      kui.config.ClusterConfig(
        id = c2,
        name = "Beta",
        bootstrapServers = BootstrapServers.unsafe("broker-2:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        readOnly = true,
        admin = AdminTuning.default
      ),
      kui.config.ClusterConfig(
        id = c1,
        name = "Alpha",
        bootstrapServers = BootstrapServers.unsafe("broker-1:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        readOnly = false,
        admin = AdminTuning.default
      )
    )

    for {
      profiles <- ConfiguredClusterProfiles.of[IO](configs)
      all <- profiles.all
      got1 <- profiles.get(c1)
      got2 <- profiles.get(c2)
      gotMissing <- profiles.get(unknown)
    } yield {
      assertEquals(all.map(_.id), List(c1, c2))
      assertEquals(got1.map(_.readOnly), Some(false))
      assertEquals(got2.map(_.readOnly), Some(true))
      assertEquals(gotMissing, None)
    }
  }

  test("credential-bearing Kafka exceptions are never logged with raw messages or throwables during scrape") {
    val sentinel = "SENTINEL-kafka-secret-991"
    val cases: List[(String, Throwable)] = List(
      "ConfigException" -> new ConfigException(
        s"Invalid value $sentinel for configuration ssl.key.password: malformed"
      ),
      "InvalidConfigurationException" -> new org.apache.kafka.common.errors.InvalidConfigurationException(
        s"Invalid value $sentinel for configuration sasl.jaas.config"
      ),
      "SaslAuthenticationException" -> new SaslAuthenticationException(
        s"Authentication failed for bearer token $sentinel"
      ),
      "KafkaClientConfigurationFailure" -> KafkaClientConfigurationFailure(
        InfrastructureError.Unreachable("kafka", s"bad inline PEM $sentinel")
      ),
      "wrapped cause" -> new RuntimeException(
        s"outer wrapper with $sentinel",
        new ConfigException(s"Invalid value $sentinel for configuration ssl.truststore.password")
      )
    )

    cases.foldLeft(IO.unit) { case (acc, (label, failure)) =>
      acc *> {
        val failingClient = StubAdmin { case _ => throw failure }
        for {
          tuple <- adminAndLoggerOver(failingClient)
          (admin, _, logger) = tuple
          result <- admin.scrape(cluster)
          entries <- logger.entries
        } yield {
          assert(result.isLeft, s"$label: expected scrape failure, got $result")
          assert(entries.nonEmpty, s"$label: expected at least one log entry")
          entries.foreach { entry =>
            assertEquals(entry.throwable, None, s"$label: raw credential-bearing throwable was logged")
            assert(entry.context.contains("error.type"), s"$label: missing error.type in ${entry.context}")
            assert(!entry.message.contains(sentinel), s"$label: message leaked sentinel: ${entry.message}")
            assert(
              !entry.context.values.exists(_.contains(sentinel)),
              s"$label: context leaked sentinel: ${entry.context}"
            )
          }
          if label == "ConfigException" then
            assertEquals(
              entries.head.context.get("error.detail"),
              Some("invalid value for configuration ssl.key.password")
            )
        }
      }
    }
  }

  test("KafkaAdminSupport.isCredentialBearing detects cause chains, suppressed exceptions, and deep chains") {
    val configErr = new ConfigException("Invalid value secret for configuration ssl.key.password")
    val wrapped = new RuntimeException("outer", new IllegalStateException("middle", configErr))
    val withSuppressed = new RuntimeException("outer")
    withSuppressed.addSuppressed(new SaslAuthenticationException("bad secret"))
    val ordinary = new TimeoutException("timed out")
    val deepChain = (1 to 40).foldLeft[Throwable](new RuntimeException("leaf")) { (cause, i) =>
      new RuntimeException(s"level-$i", cause)
    }

    assert(KafkaAdminSupport.isCredentialBearing(configErr))
    assert(KafkaAdminSupport.isCredentialBearing(wrapped))
    assert(KafkaAdminSupport.isCredentialBearing(withSuppressed))
    assert(KafkaAdminSupport.isCredentialBearing(deepChain))
    assert(
      KafkaAdminSupport.isCredentialBearing(
        new org.apache.kafka.common.errors.InvalidConfigurationException("bad config value")
      )
    )
    assert(!KafkaAdminSupport.isCredentialBearing(new TopicAuthorizationException("no acl")))
    assert(!KafkaAdminSupport.isCredentialBearing(ordinary))
  }
}
