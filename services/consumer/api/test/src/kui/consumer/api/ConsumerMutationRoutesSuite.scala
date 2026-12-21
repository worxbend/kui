package kui.consumer.api

import java.nio.charset.StandardCharsets

import scala.concurrent.duration.DurationLong

import cats.effect.IO
import io.circe.Printer
import io.circe.syntax.*
import sttp.client4.*
import sttp.model.StatusCode

import kui.consumer.contract.dto.ResetPlanRequest
import kui.consumer.domain.ResetSpec
import kui.kernel.group.ResetTarget
import kui.kernel.{Offset, PartitionId, TopicPartition}
import kui.testkit.KuiIOSuite

/** Boundary validation on `ConsumerMutationRoutes.planReset` through the real Tapir interpreter.
  *
  * Ensures untrusted JSON values — negative partition ids, conflicting mode fields, non-positive durations,
  * and millisecond values that would overflow `FiniteDuration`'s nanosecond range — are refused as 400
  * `KUI-VALIDATION` before reaching the reset use case rather than throwing 500s or constructing invalid
  * kernel values.
  */
final class ConsumerMutationRoutesSuite extends KuiIOSuite {

  import ConsumerTestServer.*

  private val Csrf: String = "a-csrf-token"
  private val MaxDurationMs: Long = Long.MaxValue / 1_000_000L
  private val planPath: String = path(s"/consumer-groups/${Group.value}/offsets/plan")

  private def postRaw(server: ConsumerTestServer, rawJson: String): IO[Response[Either[String, String]]] = {
    val bytes = rawJson.getBytes(StandardCharsets.UTF_8)
    token(planPath, method = "POST", body = bytes).flatMap(principal =>
      basicRequest
        .post(uri"${uri(planPath)}")
        .header(kui.contracts.KuiEndpoint.PrincipalHeader, principal.value)
        .header(kui.contracts.HttpHeaders.Csrf, Csrf)
        .header("Content-Type", "application/json")
        .body(rawJson)
        .send(server.backend)
    )
  }

  private def postPlan(
      server: ConsumerTestServer,
      request: ResetPlanRequest
  ): IO[Response[Either[String, String]]] =
    postRaw(server, Printer.noSpaces.print(request.asJson))

  test("negativePartitionsInResetPlanRequestAreRefusedWithValidationError") {
    val request = ResetPlanRequest(
      topic = Topic,
      partitions = List(0, -1),
      target = ResetTarget.Earliest,
      timestamp = None,
      offsets = None,
      shiftBy = None,
      durationMs = None
    )

    resource().use { (server, stubs) =>
      for {
        response <- postPlan(server, request)
        planned <- stubs.reset.planned.get
      } yield {
        assertEquals(response.code, StatusCode.BadRequest)
        assert(
          response.body.swap.getOrElse("").contains("KUI-VALIDATION"),
          clue = s"expected KUI-VALIDATION envelope, got ${response.body}"
        )
        assertEquals(planned, Nil)
      }
    }
  }

  test("negativeAndZeroDurationMsAreRefusedWithValidationError") {
    List(-1000L, -1L, 0L).foldLeft(IO.unit) { (acc, badDuration) =>
      acc *> resource().use { (server, stubs) =>
        val request = ResetPlanRequest(
          topic = Topic,
          partitions = List(0),
          target = ResetTarget.Duration,
          timestamp = None,
          offsets = None,
          shiftBy = None,
          durationMs = Some(badDuration)
        )
        for {
          response <- postPlan(server, request)
          planned <- stubs.reset.planned.get
        } yield {
          assertEquals(response.code, StatusCode.BadRequest, clue = s"durationMs=$badDuration")
          assert(
            response.body.swap.getOrElse("").contains("KUI-VALIDATION"),
            clue = s"durationMs=$badDuration, got ${response.body}"
          )
          assertEquals(planned, Nil)
        }
      }
    }
  }

  test("overflowingDurationMsReturnsValidationErrorInsteadOfServerError") {
    List(MaxDurationMs + 1L, Long.MaxValue).foldLeft(IO.unit) { (acc, hugeDuration) =>
      acc *> resource().use { (server, stubs) =>
        val request = ResetPlanRequest(
          topic = Topic,
          partitions = List(0),
          target = ResetTarget.Duration,
          timestamp = None,
          offsets = None,
          shiftBy = None,
          durationMs = Some(hugeDuration)
        )
        for {
          response <- postPlan(server, request)
          planned <- stubs.reset.planned.get
        } yield {
          assertEquals(response.code, StatusCode.BadRequest, clue = s"durationMs=$hugeDuration")
          assert(
            response.body.swap.getOrElse("").contains("KUI-VALIDATION"),
            clue = s"durationMs=$hugeDuration, got ${response.body}"
          )
          assertEquals(planned, Nil)
        }
      }
    }
  }

  test("conflictingModeFieldsAreRefusedAtDecodeTime") {
    val conflicting =
      s"""{"topic":"${Topic.value}","partitions":[0],"target":"TIMESTAMP","timestamp":"2026-09-04T09:00:00Z","offsets":{"0":1}}"""

    resource().use { (server, stubs) =>
      for {
        response <- postRaw(server, conflicting)
        planned <- stubs.reset.planned.get
      } yield {
        assertEquals(response.code, StatusCode.BadRequest)
        assertEquals(planned, Nil)
      }
    }
  }

  test("validDurationAndExplicitPartitionsReachThePlanner") {
    val request = ResetPlanRequest(
      topic = Topic,
      partitions = List(0, 2),
      target = ResetTarget.Duration,
      timestamp = None,
      offsets = None,
      shiftBy = None,
      durationMs = Some(MaxDurationMs)
    )

    resource().use { (server, stubs) =>
      for {
        response <- postPlan(server, request)
        planned <- stubs.reset.planned.get
      } yield {
        assertEquals(response.code, StatusCode.Ok, clue = response.body.swap.getOrElse(""))
        assertEquals(planned, List(Group -> ResetSpec.ByDuration(MaxDurationMs.millis)))
      }
    }
  }

  test("emptyPartitionsAreForwardedDirectlyToPlannerWithoutReadingGroupSnapshots") {
    val request = ResetPlanRequest(
      topic = Topic,
      partitions = Nil,
      target = ResetTarget.Earliest,
      timestamp = None,
      offsets = None,
      shiftBy = None,
      durationMs = None
    )
    val explodingSnapshots = new kui.consumer.application.GroupSnapshots[IO] {
      def of(cluster: kui.kernel.ClusterId) =
        IO.raiseError(new AssertionError("ConsumerMutationRoutes.planReset must not read GroupSnapshots"))
      def all = IO.pure(Nil)
      def previousOf(cluster: kui.kernel.ClusterId) = IO.pure(None)
      def requestRefresh(cluster: kui.kernel.ClusterId) = IO.pure(false)
      def invalidate(cluster: kui.kernel.ClusterId, reason: String) = IO.unit
    }

    resource(snapshots = explodingSnapshots).use { (server, stubs) =>
      for {
        response <- postPlan(server, request)
        scopes <- stubs.reset.plannedScopes.get
      } yield {
        assertEquals(response.code, StatusCode.Ok, clue = response.body.swap.getOrElse(""))
        assertEquals(scopes, List(kui.consumer.domain.ResetScope(Topic, Set.empty)))
      }
    }
  }

  test("nonCanonicalOffsetPartitionKeysAreRefusedWithValidationError") {
    val badOffsets: List[(String, Map[String, Long])] = List(
      "colliding zero spellings" -> Map("0" -> 100L, "00" -> 999L),
      "colliding signed zero" -> Map("0" -> 100L, "+0" -> 999L),
      "plus-prefixed zero" -> Map("+0" -> 100L),
      "leading-zero partition" -> Map("01" -> 100L),
      "negative-zero partition" -> Map("-0" -> 100L)
    )

    badOffsets.foldLeft(IO.unit) { case (acc, (label, offsets)) =>
      val request = ResetPlanRequest(
        topic = Topic,
        partitions = Nil,
        target = ResetTarget.Offset,
        timestamp = None,
        offsets = Some(offsets),
        shiftBy = None,
        durationMs = None
      )
      acc *> resource().use { (server, stubs) =>
        for {
          response <- postPlan(server, request)
          planned <- stubs.reset.planned.get
        } yield {
          assertEquals(response.code, StatusCode.BadRequest, clue = label)
          assert(
            response.body.swap.getOrElse("").contains("KUI-VALIDATION"),
            clue = s"$label: expected KUI-VALIDATION envelope, got ${response.body}"
          )
          assertEquals(planned, Nil, clue = label)
        }
      }
    }
  }

  test("canonicalOffsetPartitionKeysReachThePlanner") {
    val request = ResetPlanRequest(
      topic = Topic,
      partitions = Nil,
      target = ResetTarget.Offset,
      timestamp = None,
      offsets = Some(Map("0" -> 100L, "2" -> 250L)),
      shiftBy = None,
      durationMs = None
    )

    resource().use { (server, stubs) =>
      for {
        response <- postPlan(server, request)
        planned <- stubs.reset.planned.get
      } yield {
        assertEquals(response.code, StatusCode.Ok, clue = response.body.swap.getOrElse(""))
        assertEquals(
          planned,
          List(
            Group -> ResetSpec.ToOffsets(
              Map(
                TopicPartition(Topic, PartitionId.unsafe(0)) -> Offset.unsafe(100L),
                TopicPartition(Topic, PartitionId.unsafe(2)) -> Offset.unsafe(250L)
              )
            )
          )
        )
      }
    }
  }

  test("preEpochAndOverflowingTimestampsAreRefusedWithValidationError") {
    val badTimestamps = List(
      "pre-epoch -1ms (LATEST sentinel)" -> "1969-12-31T23:59:59.999Z",
      "pre-epoch -2ms (EARLIEST sentinel)" -> "1969-12-31T23:59:59.998Z",
      "pre-epoch -3ms (MAX_TIMESTAMP sentinel)" -> "1969-12-31T23:59:59.997Z",
      "distant past overflow" -> "-1000000000-01-01T00:00:00Z",
      "Long.MaxValue + 1ms" -> "+292278994-08-17T07:12:55.808Z",
      "distant future overflow" -> "+1000000000-01-01T00:00:00Z"
    )

    badTimestamps.foldLeft(IO.unit) { case (acc, (label, iso)) =>
      val request = ResetPlanRequest(
        topic = Topic,
        partitions = List(0),
        target = ResetTarget.Timestamp,
        timestamp = Some(java.time.Instant.parse(iso)),
        offsets = None,
        shiftBy = None,
        durationMs = None
      )
      acc *> resource().use { (server, stubs) =>
        for {
          response <- postPlan(server, request)
          planned <- stubs.reset.planned.get
        } yield {
          assertEquals(response.code, StatusCode.BadRequest, clue = s"$label ($iso): ${response.body}")
          assert(
            response.body.swap.getOrElse("").contains("KUI-VALIDATION"),
            clue = s"$label: expected KUI-VALIDATION, got ${response.body}"
          )
          assertEquals(planned, Nil, clue = label)
        }
      }
    }
  }

  test("epochAndMaxEpochMilliTimestampsReachThePlanner") {
    val maxInstant = java.time.Instant.ofEpochMilli(Long.MaxValue)
    val validCases = List(
      java.time.Instant.EPOCH,
      maxInstant
    )

    validCases.foldLeft(IO.unit) { (acc, instant) =>
      val request = ResetPlanRequest(
        topic = Topic,
        partitions = List(0),
        target = ResetTarget.Timestamp,
        timestamp = Some(instant),
        offsets = None,
        shiftBy = None,
        durationMs = None
      )
      acc *> resource().use { (server, stubs) =>
        for {
          response <- postPlan(server, request)
          planned <- stubs.reset.planned.get
        } yield {
          assertEquals(response.code, StatusCode.Ok, clue = s"$instant: ${response.body}")
          assertEquals(planned, List(Group -> ResetSpec.ToTimestamp(instant)))
        }
      }
    }
  }

  private def detailFieldsOf(body: String): List[String] =
    io.circe.parser
      .parse(body)
      .toOption
      .flatMap(_.hcursor.downField("details").as[List[io.circe.Json]].toOption)
      .getOrElse(Nil)
      .flatMap(_.hcursor.get[String]("field").toOption)

  test("validation branches populate structured FieldError details and never echo raw offset map keys") {
    val oversizedKey = "attacker\r\n\u001b[31m" + ("K" * 512)
    val cases: List[(String, ResetPlanRequest, String, Option[String])] = List(
      (
        "negative partition",
        ResetPlanRequest(Topic, List(-2), ResetTarget.Earliest, None, None, None, None),
        "partitions",
        None
      ),
      (
        "non-positive durationMs",
        ResetPlanRequest(Topic, List(0), ResetTarget.Duration, None, None, None, Some(0L)),
        "durationMs",
        None
      ),
      (
        "overflowing durationMs",
        ResetPlanRequest(Topic, List(0), ResetTarget.Duration, None, None, None, Some(MaxDurationMs + 1L)),
        "durationMs",
        None
      ),
      (
        "oversized control-char offset key",
        ResetPlanRequest(Topic, Nil, ResetTarget.Offset, None, Some(Map(oversizedKey -> 10L)), None, None),
        "offsets",
        Some("attacker")
      ),
      (
        "negative offset value",
        ResetPlanRequest(Topic, Nil, ResetTarget.Offset, None, Some(Map("3" -> -5L)), None, None),
        "offsets.3",
        None
      )
    )

    cases.foldLeft(IO.unit) { case (acc, (label, request, expectedField, forbiddenEcho)) =>
      acc *> resource().use { (server, stubs) =>
        for {
          response <- postPlan(server, request)
          planned <- stubs.reset.planned.get
        } yield {
          val raw = response.body.swap.getOrElse(fail(s"$label: expected error body"))
          assertEquals(response.code, StatusCode.BadRequest, clue = label)
          assert(raw.contains("KUI-VALIDATION"), clue = s"$label: $raw")
          assertEquals(detailFieldsOf(raw), List(expectedField), clue = s"$label: $raw")
          forbiddenEcho.foreach { marker =>
            assert(!raw.contains(marker), clue = s"$label echoed raw key into 400 response: $raw")
            assert(!raw.contains("KKKK"), clue = s"$label echoed oversized key into 400 response: $raw")
          }
          assertEquals(planned, Nil, clue = label)
        }
      }
    }
  }

  test("deleteOffsets blames 'topic' when the topic query parameter is invalid") {
    val deletePath = path(s"/consumer-groups/${Group.value}/offsets")
    resource().use { (server, _) =>
      for {
        principal <- token(deletePath, method = "DELETE")
        response <- basicRequest
          .delete(uri"${uri(s"$deletePath?topic=..")}")
          .header(kui.contracts.KuiEndpoint.PrincipalHeader, principal.value)
          .header(kui.contracts.HttpHeaders.Csrf, Csrf)
          .send(server.backend)
      } yield {
        val raw = response.body.swap.getOrElse(fail(s"expected 400, got ${response.body}"))
        assertEquals(response.code, StatusCode.BadRequest)
        assert(raw.contains("KUI-VALIDATION"), clue = raw)
        assertEquals(detailFieldsOf(raw), List("topic"), clue = raw)
      }
    }
  }
}
