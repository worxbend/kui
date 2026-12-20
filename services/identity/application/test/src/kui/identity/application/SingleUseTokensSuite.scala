package kui.identity.application

import java.time.Instant

import scala.concurrent.duration.{DurationInt, DurationLong}

import cats.effect.IO
import cats.syntax.all.*
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import org.scalacheck.Test.Parameters

import kui.kernel.Secret
import kui.testkit.KuiIOSuite

/** The three properties the password challenge and the OpenID Connect `state` both depend on.
  *
  * Each of them is a real attack rather than a tidiness rule: a replayable token is a replayable login, a
  * token that never expires is one an old browser history can still complete, and an unbounded store is a way
  * for an unauthenticated caller to exhaust this process's memory.
  */
final class SingleUseTokensSuite extends KuiIOSuite with ScalaCheckSuite {

  override def scalaCheckTestParameters: Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(100).withWorkers(1)

  private val now: Instant = Instant.parse("2026-09-04T09:00:00Z")

  test("a token redeems once and never again") {
    for {
      tokens <- SingleUseTokens.make[IO, String]()
      token <- tokens.issue("ada", now)
      first <- tokens.redeem(token, now)
      second <- tokens.redeem(token, now)
    } yield {
      assertEquals(first, Some("ada"))
      assertEquals(second, None)
    }
  }

  test("a token nobody issued is unknown, and so is an expired one — indistinguishably") {
    for {
      tokens <- SingleUseTokens.make[IO, String](ttl = 5.minutes)
      token <- tokens.issue("ada", now)
      expired <- tokens.redeem(token, now.plusSeconds(301))
      invented <- tokens.redeem(Secret("invented"), now)
    } yield {
      assertEquals(expired, None)
      assertEquals(invented, None)
    }
  }

  test("a token is still good one second before it expires") {
    for {
      tokens <- SingleUseTokens.make[IO, String](ttl = 5.minutes)
      token <- tokens.issue("ada", now)
      redeemed <- tokens.redeem(token, now.plusSeconds(299))
    } yield assertEquals(redeemed, Some("ada"))
  }

  test("two tokens are never the same, because a guessable one completes somebody else's flow") {
    for {
      tokens <- SingleUseTokens.make[IO, String]()
      issued <- List.fill(50)(()).traverse(_ => tokens.issue("ada", now))
    } yield assertEquals(issued.map(_.value).distinct.size, 50)
  }

  test("the store is bounded, and drops what is closest to expiring") {
    for {
      tokens <- SingleUseTokens.make[IO, String](capacity = 3)
      first <- tokens.issue("first", now)
      _ <- tokens.issue("second", now.plusSeconds(1))
      _ <- tokens.issue("third", now.plusSeconds(2))
      fourth <- tokens.issue("fourth", now.plusSeconds(3))
      oldest <- tokens.redeem(first, now.plusSeconds(3))
      newest <- tokens.redeem(fourth, now.plusSeconds(3))
    } yield {
      assertEquals(oldest, None, "the oldest entry should have been evicted")
      assertEquals(newest, Some("fourth"))
    }
  }

  test("expired entries are dropped on a write, so an idle store does not accumulate them") {
    for {
      tokens <- SingleUseTokens.make[IO, String](ttl = 1.minute, capacity = 2)
      stale <- tokens.issue("stale", now)
      // Two more, well after the first expired. Without the sweep the bound would have evicted a live
      // entry to make room for one that was already dead.
      live <- tokens.issue("live", now.plusSeconds(120))
      alsoLive <- tokens.issue("also", now.plusSeconds(120))
      goneAnyway <- tokens.redeem(stale, now.plusSeconds(120))
      first <- tokens.redeem(live, now.plusSeconds(120))
      second <- tokens.redeem(alsoLive, now.plusSeconds(120))
    } yield {
      assertEquals(goneAnyway, None)
      assertEquals(first, Some("live"))
      assertEquals(second, Some("also"))
    }
  }

  test("a minted token is not stored until something is remembered against it") {
    for {
      tokens <- SingleUseTokens.make[IO, String]()
      token <- tokens.mint
      beforeRemembering <- tokens.redeem(token, now)
      _ <- tokens.remember(token, "ada", now)
      afterRemembering <- tokens.redeem(token, now)
    } yield {
      assertEquals(beforeRemembering, None)
      assertEquals(afterRemembering, Some("ada"))
    }
  }

  test("remembering an existing token replaces payload and expiry without evicting unrelated live entries") {
    for {
      tokens <- SingleUseTokens.make[IO, String](ttl = 1.minute, capacity = 2)
      first <- tokens.issue("first-v1", now)
      second <- tokens.issue("second", now.plusSeconds(10))
      // Overwrite `first` with a later expiry; `second` must remain intact.
      _ <- tokens.remember(first, "first-v2", now.plusSeconds(30))
      // Advance past `first`'s original expiry (now + 60s) and trigger a write; `first-v2` (expiring at
      // now + 90s) must NOT be pruned by a stale index entry.
      third <- tokens.issue("third", now.plusSeconds(75))
      firstRedeemed <- tokens.redeem(first, now.plusSeconds(75))
      thirdRedeemed <- tokens.redeem(third, now.plusSeconds(75))
      secondExpired <- tokens.redeem(second, now.plusSeconds(75))
    } yield {
      assertEquals(firstRedeemed, Some("first-v2"))
      assertEquals(thirdRedeemed, Some("third"))
      assertEquals(secondExpired, None)
    }
  }

  test("equal-expiry capacity eviction drops the earliest inserted entry first") {
    for {
      tokens <- SingleUseTokens.make[IO, String](ttl = 5.minutes, capacity = 2)
      first <- tokens.issue("first", now)
      second <- tokens.issue("second", now)
      third <- tokens.issue("third", now)
      r1 <- tokens.redeem(first, now)
      r2 <- tokens.redeem(second, now)
      r3 <- tokens.redeem(third, now)
    } yield {
      assertEquals(r1, None)
      assertEquals(r2, Some("second"))
      assertEquals(r3, Some("third"))
    }
  }

  test("non-positive capacity handles writes without throwing or hanging") {
    for {
      tokens <- SingleUseTokens.make[IO, String](capacity = 0)
      first <- tokens.issue("first", now)
      second <- tokens.issue("second", now)
      r1 <- tokens.redeem(first, now)
      r2 <- tokens.redeem(second, now)
    } yield {
      assertEquals(r1, None)
      assertEquals(r2, Some("second"))
    }
  }

  test("concurrent redeems of the same token hand the payload to at most one caller") {
    for {
      tokens <- SingleUseTokens.make[IO, String]()
      token <- tokens.issue("only-once", now)
      results <- List.fill(16)(tokens.redeem(token, now)).parSequence
    } yield assertEquals(results.flatten, List("only-once"))
  }

  // -----------------------------------------------------------------------------------------------
  // ScalaCheck state-machine property verifying dual Map / TreeMap index coherence
  // -----------------------------------------------------------------------------------------------

  private enum TokenOp {
    case Issue(payload: Int, deltaMs: Long)
    case MintAndRemember(payload: Int, deltaMs: Long)
    case Overwrite(slot: Int, payload: Int, deltaMs: Long)
    case Redeem(slot: Int, deltaMs: Long)
    case RedeemUnknown(raw: String, deltaMs: Long)
  }

  private val genDeltaMs: Gen[Long] =
    Gen.frequency(
      3 -> Gen.const(0L),
      5 -> Gen.chooseNum(1L, 20L),
      2 -> Gen.chooseNum(21L, 80L),
      1 -> Gen.chooseNum(-5L, -1L)
    )

  private val genOp: Gen[TokenOp] =
    Gen.frequency(
      3 -> (for {
        payload <- Gen.chooseNum(0, 1000)
        delta <- genDeltaMs
      } yield TokenOp.Issue(payload, delta)),
      2 -> (for {
        payload <- Gen.chooseNum(0, 1000)
        delta <- genDeltaMs
      } yield TokenOp.MintAndRemember(payload, delta)),
      3 -> (for {
        slot <- Gen.chooseNum(0, 30)
        payload <- Gen.chooseNum(0, 1000)
        delta <- genDeltaMs
      } yield TokenOp.Overwrite(slot, payload, delta)),
      4 -> (for {
        slot <- Gen.chooseNum(0, 30)
        delta <- genDeltaMs
      } yield TokenOp.Redeem(slot, delta)),
      1 -> (for {
        raw <- Gen.alphaNumStr.map(s => s"unknown-$s")
        delta <- genDeltaMs
      } yield TokenOp.RedeemUnknown(raw, delta))
    )

  final private case class ModelEntry(payload: Int, expiresAt: Instant, seq: Long)

  final private case class ReferenceModel(
      entries: Map[String, ModelEntry],
      knownTokens: Vector[Secret[String]],
      now: Instant,
      nextSeq: Long
  ) {
    def advance(deltaMs: Long): ReferenceModel =
      copy(now = now.plusMillis(deltaMs))

    def remember(token: Secret[String], payload: Int, ttlMillis: Long, capacity: Int): ReferenceModel = {
      val pruned = entries.filter((_, entry) => entry.expiresAt.isAfter(now)) - token.value
      val targetSize = math.max(0, capacity - 1)
      val evicted =
        if pruned.size <= targetSize then pruned
        else {
          val keepCount = targetSize
          val sorted = pruned.toList.sortBy((_, entry) => (entry.expiresAt.toEpochMilli, entry.seq))
          sorted.drop(pruned.size - keepCount).toMap
        }
      val updated = evicted.updated(token.value, ModelEntry(payload, now.plusMillis(ttlMillis), nextSeq))
      val nextKnown =
        if knownTokens.exists(_.value == token.value) then knownTokens
        else knownTokens :+ token
      copy(entries = updated, knownTokens = nextKnown, nextSeq = nextSeq + 1L)
    }

    def redeem(token: Secret[String]): (ReferenceModel, Option[Int]) =
      entries.get(token.value) match {
        case Some(entry) if entry.expiresAt.isAfter(now) =>
          (copy(entries = entries - token.value), Some(entry.payload))
        case Some(_) =>
          (copy(entries = entries - token.value), None)
        case None =>
          (this, None)
      }
  }

  property(
    "randomized issue/remember/overwrite/redeem sequences match a reference Map model and enforce capacity"
  ) {
    val genScenario = for {
      capacity <- Gen.chooseNum(0, 6)
      ttlMillis <- Gen.chooseNum(1L, 50L)
      opCount <- Gen.chooseNum(10, 60)
      ops <- Gen.listOfN(opCount, genOp)
    } yield (capacity, ttlMillis, ops)

    forAll(genScenario) { (capacity, ttlMillis, ops) =>
      val effectiveCap = math.max(1, capacity)

      val program: IO[Unit] =
        for {
          store <- SingleUseTokens.make[IO, Int](ttl = ttlMillis.millis, capacity = capacity)
          finalModel <- ops.foldLeftM(ReferenceModel(Map.empty, Vector.empty, now, 0L)) { (model, op) =>
            op match {
              case TokenOp.Issue(payload, deltaMs) =>
                val stepped = model.advance(deltaMs)
                store.issue(payload, stepped.now).map { token =>
                  val next = stepped.remember(token, payload, ttlMillis, capacity)
                  assert(next.entries.size <= effectiveCap, s"model exceeded capacity $effectiveCap")
                  next
                }

              case TokenOp.MintAndRemember(payload, deltaMs) =>
                val stepped = model.advance(deltaMs)
                for {
                  token <- store.mint
                  before <- store.redeem(token, stepped.now)
                  _ = assertEquals(before, None, "minted-but-unremembered token must not redeem")
                  _ <- store.remember(token, payload, stepped.now)
                } yield stepped.remember(token, payload, ttlMillis, capacity)

              case TokenOp.Overwrite(slot, payload, deltaMs) =>
                val stepped = model.advance(deltaMs)
                if stepped.knownTokens.isEmpty then IO.pure(stepped)
                else {
                  val token = stepped.knownTokens(math.floorMod(slot, stepped.knownTokens.size))
                  store
                    .remember(token, payload, stepped.now)
                    .as(stepped.remember(token, payload, ttlMillis, capacity))
                }

              case TokenOp.Redeem(slot, deltaMs) =>
                val stepped = model.advance(deltaMs)
                if stepped.knownTokens.isEmpty then IO.pure(stepped)
                else {
                  val token = stepped.knownTokens(math.floorMod(slot, stepped.knownTokens.size))
                  val expectedPair = stepped.redeem(token)
                  val nextModel = expectedPair._1
                  val expected = expectedPair._2
                  store.redeem(token, stepped.now).map { actual =>
                    assertEquals(actual, expected, s"mismatch redeeming token at ${stepped.now}")
                    nextModel
                  }
                }

              case TokenOp.RedeemUnknown(raw, deltaMs) =>
                val stepped = model.advance(deltaMs)
                store.redeem(Secret(raw), stepped.now).map { actual =>
                  assertEquals(actual, None, s"unknown token '$raw' unexpectedly redeemed")
                  stepped
                }
            }
          }
          // Exhaustive final sweep: verify every single known token matches the model, live count never
          // exceeds capacity, and every second redemption returns None (single-use + zero ghost entries).
          redeemedCount <- finalModel.knownTokens.foldLeftM((finalModel, 0)) { (acc, token) =>
            val curModel = acc._1
            val count = acc._2
            val expectedPair = curModel.redeem(token)
            val nextModel = expectedPair._1
            val expected = expectedPair._2
            for {
              first <- store.redeem(token, curModel.now)
              second <- store.redeem(token, curModel.now)
            } yield {
              assertEquals(first, expected, "final sweep mismatch (possible dual-index desynchronization)")
              assertEquals(second, None, "token redeemed more than once")
              (nextModel, if first.isDefined then count + 1 else count)
            }
          }
        } yield {
          assert(
            redeemedCount._2 <= effectiveCap,
            s"live redeemed tokens ${redeemedCount._2} exceeded effective capacity $effectiveCap"
          )
          assertEquals(redeemedCount._1.entries, Map.empty[String, ModelEntry])
        }

      program.unsafeRunSync()(using munitIORuntime)
    }
  }
}
