package kui.topic.infrastructure

import java.util.concurrent.CompletableFuture

import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref, Resource}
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
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.{
  SaslAuthenticationException,
  TimeoutException,
  TopicAuthorizationException,
  UnknownTopicOrPartitionException
}
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node, TopicCollection, TopicPartition, Uuid}

import kui.kafka.{AdminClientPool, AdminMetrics}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.{ClusterId, TopicName}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger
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
      // 1200 topics = 3 batches of 500; aborting on the first batch avoids 3x timeout amplification.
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
      assert(entries.exists(e => e.level == "warn" && e.throwable.contains(authErr)))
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
}
