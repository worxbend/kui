package kui.topic.api

import java.time.Instant

import cats.effect.IO
import cats.effect.kernel.Deferred
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import io.circe.Json
import io.circe.parser.parse
import munit.CatsEffectSuite
import sttp.client4.*
import sttp.model.StatusCode

import kui.cache.Snapshot
import kui.contracts.capability.ServiceCapabilities
import kui.kernel.error.InfrastructureError
import kui.kernel.{BrokerId, ClusterId, PartitionId, TopicName}
import kui.testkit.fakes.FailingStructuredLogger
import kui.topic.application.{Fresh, TopicCapability, TopicCapabilityUseCase}
import kui.topic.domain.*

/** The seven endpoints, through the real interceptor chain and the real routes.
  *
  * The suite is about two things and nothing else: what a caller sees, and what a caller sees when something
  * upstream is broken. Business rules — which topics match, how a page is cut — belong to
  * `services/topic/application` and are asserted there; a duplicate here would be a second opinion about a
  * rule with one owner.
  *
  * One assertion is deliberately made at two levels, here and in the application layer: that hiding internal
  * topics changes the *total* on the wire. That is the reference product's page-count defect, and the whole
  * value of catching it at the outermost layer as well is that the outermost layer is where a caller would
  * see it.
  */
final class TopicRoutesSuite extends CatsEffectSuite {

  private val at = Instant.parse("2026-09-03T10:11:12Z")
  private val since = Instant.parse("2026-09-03T10:10:00Z")

  private def summary(
      name: String,
      internal: Boolean,
      partitions: Int = 1,
      policy: Option[String] = None,
      size: Option[Long] = Some(1024L)
  ): TopicSummary =
    TopicSummary(
      name = TopicName.unsafe(name),
      isInternal = internal,
      partitionCount = partitions,
      replicationFactor = Some(3),
      outOfSyncReplicas = 0,
      offlinePartitions = 0,
      messageCount = Some(10L),
      sizeBytes = size,
      cleanupPolicy = policy
    )

  /** Three topics, one of which Kafka flags internal. */
  private val snapshot: TopicSnapshot =
    TopicSnapshot.of(
      Vector(
        summary("orders", internal = false),
        summary("payments", internal = false),
        summary("__consumer_offsets", internal = true)
      ),
      at
    )

  private def partitionOf(id: Int, leader: Option[Int]): PartitionView =
    PartitionView
      .from(
        PartitionId.unsafe(id),
        leader.map(BrokerId.unsafe),
        replicas = List(BrokerId.unsafe(1)),
        inSync = List(BrokerId.unsafe(1)),
        earliestOffset = leader.map(_ => 0L),
        latestOffset = leader.map(_ => 10L),
        sizeBytes = Some(1024L)
      )
      .fold(error => fail(s"the fixture partition should be valid: ${error.message}"), identity)

  private def detailOf(partitions: Int): TopicDetail =
    TopicDetail.of(
      TopicName.unsafe("orders"),
      isInternal = false,
      partitions = (0 until partitions).toList.map(id => partitionOf(id, Some(1))),
      cleanupPolicy = Some("delete"),
      segmentCount = Some(4)
    )

  private def get(server: TopicTestServer, path: String): IO[Response[Either[String, String]]] =
    TopicTestServer
      .token(path)
      .flatMap(token =>
        basicRequest
          .get(uri"${TopicTestServer.uri(path)}")
          .header(kui.contracts.KuiEndpoint.PrincipalHeader, token.value)
          .send(server.backend)
      )

  private def post(server: TopicTestServer, path: String): IO[Response[Either[String, String]]] =
    TopicTestServer
      .token(path, method = "POST")
      .flatMap(token =>
        basicRequest
          .post(uri"${TopicTestServer.uri(path)}")
          .header(kui.contracts.KuiEndpoint.PrincipalHeader, token.value)
          .send(server.backend)
      )

  private def body(response: Response[Either[String, String]]): Json =
    parse(response.body.fold(identity, identity))
      .fold(failure => fail(s"the response is not JSON: ${failure.message}"), identity)

  private def field(json: Json, path: String*): Option[Json] =
    path.foldLeft(Option(json))((current, key) => current.flatMap(_.hcursor.downField(key).focus))

  private def listPath(query: String = ""): String =
    s"/internal/v1/clusters/${TopicTestServer.Cluster.value}/topics$query"

  // -----------------------------------------------------------------------------------------------

  test("theListEndpointAnswersAPageWithATotal") {
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      get(server, listPath()).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        val json = body(response)

        assertEquals(field(json, "topics", "status"), Some(Json.fromString("ok")))
        assertEquals(field(json, "topics", "data", "page", "totalItems"), Some(Json.fromInt(2)))
        assertEquals(field(json, "topics", "data", "page", "pageCount"), Some(Json.fromInt(1)))
        assertEquals(field(json, "incompleteTopics"), Some(Json.fromInt(0)))
      }
    }
  }

  test("hidingInternalTopicsChangesTheTotalOnTheWire") {
    // The brief's named defect, asserted at the outermost layer as well as in the application layer. Two
    // assertions at two levels, deliberately: the reference product computes its page count before its
    // internal filter runs, so a user hides internal topics, is told "page 1 of 3", clicks page 2 and gets
    // an empty screen.
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      for {
        hidden <- get(server, listPath())
        shown <- get(server, listPath("?showInternal=true"))
      } yield {
        assertEquals(field(body(hidden), "topics", "data", "page", "totalItems"), Some(Json.fromInt(2)))
        assertEquals(field(body(shown), "topics", "data", "page", "totalItems"), Some(Json.fromInt(3)))
      }
    }
  }

  test("aStaleSnapshotIsSectionStaleWithItsScrapedAtAndTheRealReason") {
    val state = TopicTestServer.stale(snapshot, TopicTestServer.Timeout, since)

    TopicTestServer.resource(state).use { server =>
      get(server, listPath()).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        val json = body(response)

        assertEquals(field(json, "topics", "status"), Some(Json.fromString("stale")))
        assertEquals(field(json, "topics", "reason"), Some(Json.fromString("UPSTREAM_TIMEOUT")))
        assertEquals(field(json, "topics", "fetchedAt"), Some(Json.fromString("2026-09-03T10:11:12.000Z")))
        // Still a page, still with the rows: a screen greys them and says when they were taken.
        assertEquals(field(json, "topics", "data", "page", "totalItems"), Some(Json.fromInt(2)))
      }
    }
  }

  test("aNeverScrapedClusterIsSectionUnavailableNotAnEmptyPage") {
    val state: Snapshot[TopicSnapshot] =
      TopicTestServer.neverScraped(InfrastructureError.Unreachable("kafka", "connection refused"), since)

    TopicTestServer.resource(state).use { server =>
      get(server, listPath()).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        val json = body(response)

        assertEquals(field(json, "topics", "status"), Some(Json.fromString("unavailable")))
        assertEquals(field(json, "topics", "reason"), Some(Json.fromString("UPSTREAM_UNAVAILABLE")))
        // The thing that must not happen: no `data`, so nothing can render this as "no topics".
        assertEquals(field(json, "topics", "data"), None)
      }
    }
  }

  test("incompleteTopics is reported even when the section is stale") {
    val partial = TopicSnapshot.of(
      Vector(summary("orders", internal = false)),
      at,
      incomplete = Map(TopicName.unsafe("payments") -> "describeTopics timed out")
    )

    TopicTestServer.resource(TopicTestServer.stale(partial, TopicTestServer.Timeout, since)).use { server =>
      get(server, listPath())
        .map(response => assertEquals(field(body(response), "incompleteTopics"), Some(Json.fromInt(1))))
    }
  }

  test("anUnknownClusterIs404WithTheClusterCode") {
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      val path = s"/internal/v1/clusters/${TopicTestServer.Missing.value}/topics"

      get(server, path).map { response =>
        assertEquals(response.code, StatusCode.NotFound, response.body.toString)
        assertEquals(field(body(response), "code"), Some(Json.fromString("KUI-CLUSTER-NOT-FOUND")))
      }
    }
  }

  test("anUnknownTopicIs404WithTheTopicCode") {
    val missing = Left(TopicError.NotFound(TopicName.unsafe("nope")))

    TopicTestServer.resource(TopicTestServer.online(snapshot), detail = missing).use { server =>
      get(server, listPath("/nope")).map { response =>
        assertEquals(response.code, StatusCode.NotFound, response.body.toString)
        assertEquals(field(body(response), "code"), Some(Json.fromString("KUI-TOPIC-NOT-FOUND")))
      }
    }
  }

  test("aMalformedSortIs400NamingTheField, and the same for mode, page and pageSize") {
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      val cases = List(
        "?sort=nonsense:asc" -> "sort",
        "?sort=name" -> "sort",
        "?mode=whatever" -> "mode",
        "?page=0" -> "page",
        s"?pageSize=${kui.kernel.PageSize.Max.value + 1}" -> "pageSize",
        s"?q=${"a" * (kui.topic.contract.TopicQueryCodecs.MaxQueryLength + 1)}" -> "q"
      )

      cases.traverse { case (query, field0) =>
        get(server, listPath(query)).map { response =>
          assertEquals(response.code, StatusCode.BadRequest, s"$query -> ${response.body}")
          val text = response.body.fold(identity, identity)
          assert(text.contains("KUI-VALIDATION"), s"$query -> $text")
          assert(text.contains(field0), s"$query -> $text")
        }
      }.void
    }
  }

  test("a valid sort and mode are accepted") {
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      get(server, listPath("?sort=messageCount:desc&mode=fts&q=ord&page=1&pageSize=10"))
        .map(response => assertEquals(response.code, StatusCode.Ok, response.body.toString))
    }
  }

  test("listDefaults applies configured defaultSearchMode, defaultPageSize, and maxPageSize") {
    val ftsSnapshot = TopicSnapshot.of(
      Vector(
        summary("orders-created", internal = false),
        summary("payments-settled", internal = false),
        summary("shipments-ready", internal = false)
      ),
      at
    )
    val defaults = TopicListDefaults(
      defaultSearchMode = kui.kernel.search.SearchMode.Fts,
      defaultPageSize = kui.kernel.PageSize.unsafe(1),
      maxPageSize = kui.kernel.PageSize.unsafe(2)
    )

    TopicTestServer.resource(TopicTestServer.online(ftsSnapshot), listDefaults = defaults).use { server =>
      for {
        // Omitting pageSize uses configured defaultPageSize (1).
        defaultSized <- get(server, listPath())
        // Explicit pageSize within maxPageSize overrides defaultPageSize.
        explicitSized <- get(server, listPath("?pageSize=2"))
        // Explicit pageSize above configured maxPageSize is rejected with 400 KUI-VALIDATION naming pageSize.
        tooLarge <- get(server, listPath("?pageSize=3"))
        // Omitting mode uses configured defaultSearchMode (Fts), matching a typo ("ordrs") that Plain misses.
        defaultFts <- get(server, listPath("?q=ordrs"))
        // Explicit mode=plain overrides configured defaultSearchMode (Fts), returning 0 hits for "ordrs".
        explicitPlain <- get(server, listPath("?q=ordrs&mode=plain"))
      } yield {
        assertEquals(defaultSized.code, StatusCode.Ok, defaultSized.body.toString)
        assertEquals(field(body(defaultSized), "topics", "data", "page", "pageSize"), Some(Json.fromInt(1)))
        assertEquals(
          field(body(defaultSized), "topics", "data", "items").flatMap(_.asArray).map(_.size),
          Some(1)
        )

        assertEquals(explicitSized.code, StatusCode.Ok, explicitSized.body.toString)
        assertEquals(field(body(explicitSized), "topics", "data", "page", "pageSize"), Some(Json.fromInt(2)))
        assertEquals(
          field(body(explicitSized), "topics", "data", "items").flatMap(_.asArray).map(_.size),
          Some(2)
        )

        assertEquals(tooLarge.code, StatusCode.BadRequest, tooLarge.body.toString)
        val tooLargeJson = body(tooLarge)
        assertEquals(field(tooLargeJson, "code"), Some(Json.fromString("KUI-VALIDATION")))
        assert(tooLarge.body.fold(identity, identity).contains("pageSize"), tooLarge.body.toString)

        assertEquals(defaultFts.code, StatusCode.Ok, defaultFts.body.toString)
        assertEquals(field(body(defaultFts), "topics", "data", "page", "totalItems"), Some(Json.fromInt(1)))

        assertEquals(explicitPlain.code, StatusCode.Ok, explicitPlain.body.toString)
        assertEquals(
          field(body(explicitPlain), "topics", "data", "page", "totalItems"),
          Some(Json.fromInt(0))
        )
      }
    }
  }

  test(
    "omitted pageSize clamps defaultPageSize to maxPageSize while explicit oversized pageSize returns 400"
  ) {
    val defaults = TopicListDefaults(maxPageSize = kui.kernel.PageSize.unsafe(10))
    assertEquals(defaults.defaultPageSize, kui.kernel.PageSize.Default)
    assertEquals(defaults.effectiveDefaultPageSize, kui.kernel.PageSize.unsafe(10))

    TopicTestServer.resource(TopicTestServer.online(snapshot), listDefaults = defaults).use { server =>
      for {
        omitted <- get(server, listPath())
        atBound <- get(server, listPath("?pageSize=10"))
        aboveBound <- get(server, listPath("?pageSize=11"))
        atDefault <- get(server, listPath("?pageSize=25"))
      } yield {
        assertEquals(omitted.code, StatusCode.Ok, omitted.body.toString)
        assertEquals(field(body(omitted), "topics", "data", "page", "pageSize"), Some(Json.fromInt(10)))

        assertEquals(atBound.code, StatusCode.Ok, atBound.body.toString)
        assertEquals(field(body(atBound), "topics", "data", "page", "pageSize"), Some(Json.fromInt(10)))

        List(aboveBound, atDefault).foreach { resp =>
          assertEquals(resp.code, StatusCode.BadRequest, resp.body.toString)
          assertEquals(field(body(resp), "code"), Some(Json.fromString("KUI-VALIDATION")))
          assert(resp.body.fold(identity, identity).contains("pageSize"), resp.body.toString)
        }
      }
    }
  }

  test("refreshAnswers202Immediately") {
    // With a cell whose refresh never completes and a virtual clock. A regression that awaited the scrape
    // fails this suite rather than merely slowing it: `TestControl.executeEmbed` raises rather than
    // returning when the program cannot make progress.
    val program = Deferred[IO, Unit].flatMap { blocked =>
      TopicTestServer
        .resource(TopicTestServer.online(snapshot), refreshBlocks = Some(blocked))
        .use { server =>
          for {
            response <- post(server, listPath("/refresh"))
            asked <- server.refreshes.get
          } yield {
            assertEquals(response.code, StatusCode.Accepted, response.body.toString)
            assertEquals(field(body(response), "clusterId"), Some(Json.fromString("local")))
            assert(field(body(response), "requestedAt").isDefined, response.body.toString)
            assertEquals(asked, List(TopicTestServer.Cluster))
          }
        }
    }

    TestControl.executeEmbed(program)
  }

  test("a refresh for an unknown cluster is 404, not a silent 202") {
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      val path = s"/internal/v1/clusters/${TopicTestServer.Missing.value}/topics/refresh"

      post(server, path).map { response =>
        assertEquals(response.code, StatusCode.NotFound, response.body.toString)
        assertEquals(field(body(response), "code"), Some(Json.fromString("KUI-CLUSTER-NOT-FOUND")))
      }
    }
  }

  test("theDetailEndpointTruncatesAtFiveHundredPartitionsAndSaysSo") {
    val limit = kui.topic.contract.dto.TopicDetailResponse.EmbeddedPartitionLimit
    val big = Right(Fresh.Live(detailOf(limit + 1)))
    val exact = Right(Fresh.Live(detailOf(limit)))

    for {
      truncated <- TopicTestServer.resource(TopicTestServer.online(snapshot), detail = big).use { server =>
        get(server, listPath("/orders")).map(body)
      }
      whole <- TopicTestServer.resource(TopicTestServer.online(snapshot), detail = exact).use { server =>
        get(server, listPath("/orders")).map(body)
      }
    } yield {
      assertEquals(field(truncated, "partitionsTruncated"), Some(Json.fromBoolean(true)))
      assertEquals(
        field(truncated, "topic", "data", "partitions").flatMap(_.asArray).map(_.size),
        Some(limit)
      )
      // A topic with exactly the limit is not truncated. This is why the flag is sent rather than derived
      // from the length of the list.
      assertEquals(field(whole, "partitionsTruncated"), Some(Json.fromBoolean(false)))
    }
  }

  test("the partitions endpoint returns every partition, uncapped") {
    val limit = kui.topic.contract.dto.TopicDetailResponse.EmbeddedPartitionLimit
    val big = Right(Fresh.Live(detailOf(limit + 3)))

    TopicTestServer.resource(TopicTestServer.online(snapshot), detail = big).use { server =>
      get(server, listPath("/orders/partitions")).map { response =>
        assertEquals(
          field(body(response), "partitions", "data").flatMap(_.asArray).map(_.size),
          Some(limit + 3)
        )
      }
    }
  }

  test("a detail served from the snapshot is Stale, not Ok") {
    val fallback = Right(Fresh.FromSnapshot(detailOf(2), at, "the describe timed out"))

    TopicTestServer.resource(TopicTestServer.online(snapshot), detail = fallback).use { server =>
      get(server, listPath("/orders")).map { response =>
        assertEquals(field(body(response), "topic", "status"), Some(Json.fromString("stale")))
        assertEquals(field(body(response), "topic", "reason"), Some(Json.fromString("UPSTREAM_TIMEOUT")))
      }
    }
  }

  test("snapshot fallback with empty partitions for a non-empty topic reports Unavailable on partitions") {
    val summaryOnly = TopicDetail(
      summary = summary("orders", internal = false, partitions = 6),
      partitions = Nil,
      cleanupPolicy = Some("delete"),
      segmentCount = None
    )
    val disconnect: TopicError.Unreachable = TopicError.Unreachable("Disconnect", retryable = true)
    val fallback = Right(Fresh.FromSnapshot.of(summaryOnly, at, disconnect))

    TopicTestServer.resource(TopicTestServer.online(snapshot), detail = fallback).use { server =>
      for {
        detailResp <- get(server, listPath("/orders"))
        partsResp <- get(server, listPath("/orders/partitions"))
      } yield {
        // Detail page keeps Stale over the snapshot summary and preserves retryable UPSTREAM_TIMEOUT.
        assertEquals(detailResp.code, StatusCode.Ok, detailResp.body.toString)
        val detailJson = body(detailResp)
        assertEquals(field(detailJson, "topic", "status"), Some(Json.fromString("stale")))
        assertEquals(field(detailJson, "topic", "reason"), Some(Json.fromString("UPSTREAM_TIMEOUT")))

        // Partitions endpoint must never fabricate Stale([]) when the snapshot has no partition rows.
        assertEquals(partsResp.code, StatusCode.Ok, partsResp.body.toString)
        val partsJson = body(partsResp)
        assertEquals(field(partsJson, "partitions", "status"), Some(Json.fromString("unavailable")))
        assertEquals(field(partsJson, "partitions", "reason"), Some(Json.fromString("UPSTREAM_TIMEOUT")))
        assertEquals(field(partsJson, "partitions", "data"), None)
        assertEquals(field(partsJson, "partitions", "message"), Some(Json.fromString(disconnect.message)))
      }
    }
  }

  test("unreachable broker on detail, partitions, and config returns 200 Section.Unavailable, not 5xx") {
    val retryable = TopicError.Unreachable("Disconnect", retryable = true)
    val permanent = TopicError.Unreachable("connection refused", retryable = false)

    val retryableCheck = TopicTestServer
      .resource(TopicTestServer.online(snapshot), detail = Left(retryable), config = Left(retryable))
      .use { server =>
        for {
          detailResp <- get(server, listPath("/orders"))
          partsResp <- get(server, listPath("/orders/partitions"))
          cfgResp <- get(server, listPath("/orders/config"))
        } yield {
          assertEquals(detailResp.code, StatusCode.Ok, detailResp.body.toString)
          assertEquals(field(body(detailResp), "topic", "status"), Some(Json.fromString("unavailable")))
          assertEquals(field(body(detailResp), "topic", "reason"), Some(Json.fromString("UPSTREAM_TIMEOUT")))
          assertEquals(field(body(detailResp), "partitionsTruncated"), Some(Json.fromBoolean(false)))

          assertEquals(partsResp.code, StatusCode.Ok, partsResp.body.toString)
          assertEquals(field(body(partsResp), "partitions", "status"), Some(Json.fromString("unavailable")))
          assertEquals(
            field(body(partsResp), "partitions", "reason"),
            Some(Json.fromString("UPSTREAM_TIMEOUT"))
          )

          assertEquals(cfgResp.code, StatusCode.Ok, cfgResp.body.toString)
          assertEquals(field(body(cfgResp), "config", "status"), Some(Json.fromString("unavailable")))
          assertEquals(field(body(cfgResp), "config", "reason"), Some(Json.fromString("UPSTREAM_TIMEOUT")))
        }
      }

    val permanentCheck = TopicTestServer
      .resource(TopicTestServer.online(snapshot), detail = Left(permanent), config = Left(permanent))
      .use { server =>
        for {
          detailResp <- get(server, listPath("/orders"))
          partsResp <- get(server, listPath("/orders/partitions"))
          cfgResp <- get(server, listPath("/orders/config"))
        } yield {
          assertEquals(detailResp.code, StatusCode.Ok, detailResp.body.toString)
          assertEquals(
            field(body(detailResp), "topic", "reason"),
            Some(Json.fromString("UPSTREAM_UNAVAILABLE"))
          )
          assertEquals(partsResp.code, StatusCode.Ok, partsResp.body.toString)
          assertEquals(
            field(body(partsResp), "partitions", "reason"),
            Some(Json.fromString("UPSTREAM_UNAVAILABLE"))
          )
          assertEquals(cfgResp.code, StatusCode.Ok, cfgResp.body.toString)
          assertEquals(
            field(body(cfgResp), "config", "reason"),
            Some(Json.fromString("UPSTREAM_UNAVAILABLE"))
          )
        }
      }

    retryableCheck *> permanentCheck
  }

  test("a settings tab the caller may not read is a 200 with not_permitted, never a 403") {
    // A 403 would take the partitions the user *is* entitled to see down with the tab they are not.
    val refused = Right(TopicConfigView.NotPermitted("the cluster refused describeConfigs"))

    TopicTestServer.resource(TopicTestServer.online(snapshot), config = refused).use { server =>
      get(server, listPath("/orders/config")).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        assertEquals(
          field(body(response), "config", "data", "status"),
          Some(Json.fromString("not_permitted"))
        )
      }
    }
  }

  test("an empty settings tab and a refused one are different documents") {
    for {
      empty <- TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
        get(server, listPath("/orders/config")).map(body)
      }
      refused <- TopicTestServer
        .resource(
          TopicTestServer.online(snapshot),
          config = Right(TopicConfigView.NotPermitted("no DESCRIBE_CONFIGS"))
        )
        .use(server => get(server, listPath("/orders/config")).map(body))
    } yield {
      assertEquals(field(empty, "config", "data", "status"), Some(Json.fromString("entries")))
      assertEquals(field(refused, "config", "data", "status"), Some(Json.fromString("not_permitted")))
      assertNotEquals(empty, refused)
    }
  }

  test("a request with no principal header is 401, not 400") {
    // `KuiEndpoint.internal` declares the header as a security input whose codec refuses a blank value, so
    // a missing header fails while Tapir is still decoding and the shared handler would call it a
    // validation error. Two distinguishable refusals let a caller learn which half of a forged request to
    // fix; `PrincipalInterceptor` is what makes both look the same.
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      basicRequest
        .get(uri"${TopicTestServer.uri(listPath())}")
        .send(server.backend)
        .map { response =>
          assertEquals(response.code, StatusCode.Unauthorized, response.body.toString)
          assertEquals(field(body(response), "code"), Some(Json.fromString("KUI-UNAUTHENTICATED")))
        }
    }
  }

  test("a token minted for another path does not open this one") {
    // ADR-020 binds a token to one method and one path. Without that, an intercepted header from a list
    // request would work on every other endpoint of the service.
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      TopicTestServer
        .token(listPath("/orders"))
        .flatMap(token =>
          basicRequest
            .get(uri"${TopicTestServer.uri(listPath())}")
            .header(kui.contracts.KuiEndpoint.PrincipalHeader, token.value)
            .send(server.backend)
        )
        .map(response => assertEquals(response.code, StatusCode.Unauthorized, response.body.toString))
    }
  }

  test("a token for another service does not open this one") {
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      TopicTestServer
        .token(listPath(), audience = kui.kernel.ServiceId.unsafe("cluster"))
        .flatMap(token =>
          basicRequest
            .get(uri"${TopicTestServer.uri(listPath())}")
            .header(kui.contracts.KuiEndpoint.PrincipalHeader, token.value)
            .send(server.backend)
        )
        .map(response => assertEquals(response.code, StatusCode.Unauthorized, response.body.toString))
    }
  }

  test("the capability document names every configured cluster and this service") {
    val report = List(
      TopicTestServer.Cluster -> TopicCapability.Available(at),
      ClusterId.unsafe("prod-eu") -> TopicCapability.Degraded("the scrape timed out", since, Some(at))
    )

    TopicTestServer.resource(TopicTestServer.online(snapshot), capabilities = report).use { server =>
      basicRequest
        .get(uri"${TopicTestServer.uri("/capabilities")}")
        .send(server.backend)
        .map { response =>
          assertEquals(response.code, StatusCode.Ok, response.body.toString)
          val json = body(response)

          assertEquals(field(json, "service"), Some(Json.fromString("topic")))
          assertEquals(field(json, "clusters", "local", "status"), Some(Json.fromString("available")))
          assertEquals(field(json, "clusters", "prod-eu", "status"), Some(Json.fromString("degraded")))
          assertEquals(
            field(json, "clusters", "prod-eu", "reason"),
            Some(Json.fromString("the scrape timed out"))
          )
        }
    }
  }

  test("everyEndpointEmitsItsDurationMetric") {
    // Read back off the OpenTelemetry testkit rather than asserted against a fake, because a fake can
    // agree with a bug: the question is whether the real interceptor chain is wired in.
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      for {
        _ <- get(server, listPath())
        metrics <- server.telemetry.collectMetrics
      } yield assert(
        metrics.exists(_.getName == kui.observability.MetricNames.HttpServerDuration),
        metrics.map(_.getName).toString
      )
    }
  }

  test("every endpoint is reachable and none of them 404s on its own path") {
    val big = Right(Fresh.Live(detailOf(2)))

    TopicTestServer.resource(TopicTestServer.online(snapshot), detail = big).use { server =>
      for {
        list <- get(server, listPath())
        statistics <- get(server, listPath("/statistics"))
        names <- get(server, listPath("/names"))
        one <- get(server, listPath("/orders"))
        config <- get(server, listPath("/orders/config"))
        partitions <- get(server, listPath("/orders/partitions"))
        refresh <- post(server, listPath("/refresh"))
      } yield assertEquals(
        List(list, statistics, names, one, config, partitions, refresh).map(_.code),
        List(
          StatusCode.Ok,
          StatusCode.Ok,
          StatusCode.Ok,
          StatusCode.Ok,
          StatusCode.Ok,
          StatusCode.Ok,
          StatusCode.Accepted
        )
      )
    }
  }

  // -------------------------------------------------------------------------- M5: the four new figures

  /** Two topics whose policies were read and one whose was not, which is the shape a batched
    * `describeConfigs` produces when the batch could not cover every row.
    */
  private val mixedPolicies: TopicSnapshot =
    TopicSnapshot.of(
      Vector(
        summary("orders", internal = false, policy = Some("delete")),
        summary("sessions", internal = false, policy = Some("compact")),
        summary("payments", internal = false, policy = None)
      ),
      at
    )

  test("a list row carries the cleanup policy for the rows the batch covered, and none for the rest") {
    // The whole point of batching the scrape's `describeConfigs` is that a row the batch could not cover
    // still appears. Asserted on the wire because a caller has to be able to tell "delete" from "unknown",
    // and a page that dropped the third row would be the failure this column was avoided over.
    TopicTestServer.resource(TopicTestServer.online(mixedPolicies)).use { server =>
      get(server, listPath("?sort=name:asc")).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        val rows = field(body(response), "topics", "data", "items")
          .flatMap(_.asArray)
          .getOrElse(fail("the list section should carry rows"))

        assertEquals(rows.size, 3)
        assertEquals(
          rows.toList.map(row => field(row, "cleanupPolicy")),
          List(Some(Json.fromString("delete")), Some(Json.Null), Some(Json.fromString("compact")))
        )
      }
    }
  }

  test("the statistics are the whole cluster's, and the sums refuse when a topic could not be described") {
    // One topic listed and not described: the count still includes it, because `listTopics` answered, and
    // neither sum does, because nothing knows that topic's partitions or bytes. A partition total of 3 here
    // would be a number that looks measured and is too small.
    val incomplete = TopicSnapshot.of(
      Vector(summary("orders", internal = false, partitions = 2), summary("payments", internal = false)),
      at,
      Map(TopicName.unsafe("audit") -> "KUI may not describe this topic")
    )

    TopicTestServer.resource(TopicTestServer.online(incomplete)).use { server =>
      get(server, listPath("/statistics")).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        val json = body(response)

        assertEquals(field(json, "statistics", "status"), Some(Json.fromString("ok")))
        assertEquals(field(json, "statistics", "data", "topicCount"), Some(Json.fromInt(3)))
        assertEquals(field(json, "statistics", "data", "partitionCount"), Some(Json.Null))
        assertEquals(field(json, "statistics", "data", "sizeBytes"), Some(Json.Null))
        assertEquals(field(json, "statistics", "data", "incompleteTopics"), Some(Json.fromInt(1)))
      }
    }
  }

  test("a size nobody could read costs the size total and not the partition total") {
    // The two sums refuse independently, which is what lets a cluster that answers describeTopics and
    // refuses describeLogDirs show a partition figure beside an em dash instead of two em dashes.
    val noSizes = TopicSnapshot.of(
      Vector(
        summary("orders", internal = false, partitions = 2, size = Some(1024L)),
        summary("payments", internal = false, partitions = 3, size = None)
      ),
      at
    )

    TopicTestServer.resource(TopicTestServer.online(noSizes)).use { server =>
      get(server, listPath("/statistics")).map { response =>
        val json = body(response)

        assertEquals(field(json, "statistics", "data", "topicCount"), Some(Json.fromInt(2)))
        assertEquals(field(json, "statistics", "data", "partitionCount"), Some(Json.fromInt(5)))
        assertEquals(field(json, "statistics", "data", "sizeBytes"), Some(Json.Null))
      }
    }
  }

  test("the statistics do not move when the list is filtered") {
    // `SCREENS-V4.md` §4.6's load-bearing fact: TOTAL TOPICS reads the cluster while the table reads the
    // search box. The two documents are asked for separately, so this asserts they disagree on purpose.
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      for {
        filtered <- get(server, listPath("?q=orders"))
        statistics <- get(server, listPath("/statistics"))
      } yield {
        assertEquals(
          field(body(filtered), "topics", "data", "page", "totalItems"),
          Some(Json.fromInt(1))
        )
        // Three, not one and not two: the names index and the statistics both count the internal topic the
        // list hides by default, because it exists.
        assertEquals(field(body(statistics), "statistics", "data", "topicCount"), Some(Json.fromInt(3)))
      }
    }
  }

  test("the names index is every name, internal topics included and unpaged") {
    TopicTestServer.resource(TopicTestServer.online(snapshot)).use { server =>
      get(server, listPath("/names")).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        val json = body(response)

        assertEquals(field(json, "names", "status"), Some(Json.fromString("ok")))
        assertEquals(
          field(json, "names", "data").flatMap(_.asArray).map(_.toList),
          Some(List("__consumer_offsets", "orders", "payments").map(Json.fromString))
        )
      }
    }
  }

  test("a topic named 'statistics' does not take the statistics address, and is said so out loud") {
    // The cost of putting both new documents under `/topics/`, asserted rather than left to be discovered:
    // the fixed segment wins, so a cluster with a topic called `statistics` cannot open that topic's page.
    // The list still shows the topic, and the address that is shadowed is the detail one — which is why the
    // trade was taken. If this ever has to change, this test is the record of what changes with it.
    val shadowed = TopicSnapshot.of(Vector(summary("statistics", internal = false)), at)

    TopicTestServer.resource(TopicTestServer.online(shadowed)).use { server =>
      get(server, listPath("/statistics")).map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body.toString)
        val json = body(response)

        assert(field(json, "statistics").isDefined, json.noSpaces)
        assert(field(json, "topic").isEmpty, json.noSpaces)
      }
    }
  }

  test("capabilityDocument still returns empty ServiceCapabilities when both report and logger fail") {
    val failingUseCase = new TopicCapabilityUseCase[IO] {
      def report: IO[List[(ClusterId, TopicCapability)]] =
        IO.raiseError(new RuntimeException("capability probe failed"))
    }
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger disk full"))

    TopicApi.capabilityDocument[IO](failingUseCase, failingLogger).map { document =>
      assertEquals(document, ServiceCapabilities(TopicApi.Id, Map.empty))
    }
  }
}
