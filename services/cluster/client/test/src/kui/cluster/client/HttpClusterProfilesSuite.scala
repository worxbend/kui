package kui.cluster.client

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.effect.kernel.Ref
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Stream
import munit.{CatsEffectSuite, ScalaCheckSuite}
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.model.StatusCode

import kui.cluster.client.ClusterClientFixture.*
import kui.cluster.contract.dto.ClusterChangeDto
import kui.observability.{MetricNames, Telemetry}

/** What this client does over time, on a virtual clock.
  *
  * Every behaviour ADR-046 asks of it is a statement about *what happens after a delay* — the fallback poll,
  * the reconnect backoff, the sticky failure instant, and above all what is still running after the resource
  * is released. `TestControl` runs those in microseconds and, more importantly, makes them deterministic: a
  * suite that slept through a sixty-second poll interval would be slow and flaky at the same time.
  */
final class HttpClusterProfilesSuite extends CatsEffectSuite {

  private val fastConfig = ClusterProfilesConfig(
    pollInterval = 60.seconds,
    requestTimeout = 5.seconds,
    reconnectBackoff = 1.second,
    maxReconnectBackoff = 30.seconds
  )

  /** A stream that stays open and silent: a healthy connection with nothing to say. */
  private val silent: Option[Stream[IO, Byte]] = Some(Stream.never[IO])

  // ---------------------------------------------------------------------------------------------
  // Start-up
  // ---------------------------------------------------------------------------------------------

  List(ClusterChangeDto.Updated, ClusterChangeDto.Removed).foreach { kind =>
    test(s"delayedPollCannotOverwriteSse-$kind") {
      TestControl.executeEmbed(for {
        entered <- cats.effect.Deferred[IO, Unit]
        release <- cats.effect.Deferred[IO, Unit]
        send <- cats.effect.Deferred[IO, Unit]
        stream = Stream.eval(send.get).drain ++ openStreamOf(changeBytes(Prod, 3L, kind))
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = Some(stream)))
        _ <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- fake.update(
              _.copy(
                profiles = Map(Prod -> profile(Prod, 2L)),
                beforeProfileAnswer = entered.complete(()).void >> release.get
              )
            )
            _ <- IO.sleep(60.seconds)
            _ <- entered.get
            _ <- fake.update(
              _.copy(
                profiles =
                  if kind == ClusterChangeDto.Removed then Map.empty else Map(Prod -> profile(Prod, 3L)),
                beforeProfileAnswer = IO.unit
              )
            )
            _ <- send.complete(())
            _ <- IO.sleep(1.second)
            _ <- release.complete(())
            _ <- IO.sleep(1.second)
            current <- profiles.get(Prod)
          } yield assertEquals(
            current.map(_.version),
            if kind == ClusterChangeDto.Removed then None else Some(3L)
          )
        }
      } yield ())
    }

  }

  test("startFetchesTheListAndEachProfile") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L), profile(Staging, 4L)))
        result <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            all <- profiles.all
            calls <- fake.recorded
          } yield (all, calls)
        }
      } yield {
        val (all, calls) = result
        assertEquals(all.keySet.map(_.value), Set("prod-eu", "staging"))
        assertEquals(all(Prod).version, 1L)
        assertEquals(all(Staging).version, 4L)
        // The connection is rebuilt, credentials and all, which is the whole point of the fetch.
        assertEquals(all(Prod).connection.security.securityProtocol, "SASL_SSL")

        val paths = calls.map(_.path)
        assert(paths.contains("/internal/v1/clusters"), paths.toString)
        assert(paths.contains("/internal/v1/clusters/prod-eu/profile"), paths.toString)
        assert(paths.contains("/internal/v1/clusters/staging/profile"), paths.toString)
        // The first fetch of a profile this client has never seen carries no ETag: there is nothing to
        // be conditional about, and sending a stale one would answer 304 with a body it does not have.
        assertEquals(calls.filter(_.path.endsWith("/profile")).flatMap(_.ifNoneMatch), Nil)
      }
    )
  }

  test("aStartupFailureLeavesTheClientAvailableAndDegraded") {
    // Not a failed `Resource`. A service that refuses to start because the cluster service is briefly
    // down turns one outage into two, and makes container boot order a correctness requirement.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour(Map.empty, listFails = true, events = None))
        result <- client(fake, fastConfig).use { (profiles, _) =>
          (profiles.all, profiles.health).tupled
        }
      } yield {
        val (all, health) = result
        assertEquals(all, Map.empty[kui.kernel.ClusterId, ClusterProfile])
        assert(health.lastError.isDefined, health.toString)
        assert(health.failingSince.isDefined, health.toString)
        assertEquals(health.lastSuccessAt, None)
        assertEquals(health.subscribed, false)
      }
    )
  }

  test("theSignedTokenIsMintedPerRequest") {
    // ADR-020 binds a token to one method and one path, so a client holding a single pre-minted
    // principal would be authorised for its first fetch and refused for every fetch after it. Asserted
    // by checking every recorded request carried its own token whose requestDigest matches method + path.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)))
        _ <- client(fake, fastConfig).use((_, _) => IO.unit)
        calls <- fake.recorded
        tokens <- fake.tokens
      } yield {
        assert(calls.map(_.path).distinct.sizeIs >= 2, calls.toString)
        assertEquals(tokens.size, calls.size, s"every request must carry a signed token: $calls")
        assert(tokens.distinct.sizeIs >= 2, s"distinct paths must mint distinct tokens: $tokens")

        calls.zip(tokens).foreach { case (call, token) =>
          val claims = io.circe.parser
            .decode[kui.security.PrincipalClaims](token)
            .fold(error => fail(s"not a principal: ${error.getMessage}"), identity)

          assertEquals(
            claims.requestDigest,
            kui.security.RequestDigest.ofRequestLine(call.method, call.path),
            s"token requestDigest must match ${call.method} ${call.path}"
          )
        }
      }
    )
  }

  test("everyRequestIsSignedAsKuiItselfAndNotAsARoleLessBearer") {
    // The cluster service admits exactly a `System` principal on its profile-distribution routes whatever the
    // deployment's roles say. Signed as a role-less `Bearer`, every request was refused - or silently
    // filtered to nothing - under enterprise RBAC with no default role, and every consuming service ran with
    // no clusters while reporting itself healthy.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)))
        _ <- client(fake, fastConfig).use((_, _) => IO.unit)
        tokens <- fake.tokens
      } yield {
        val claims = tokens.map(token =>
          io.circe.parser
            .decode[kui.security.PrincipalClaims](token)
            .fold(error => fail(s"not a principal: ${error.getMessage}"), identity)
        )
        assert(claims.nonEmpty, tokens.toString)
        assertEquals(claims.map(_.kind).distinct, List(kui.security.PrincipalKind.System))
        assertEquals(claims.map(_.roles).distinct, List(Set.empty[kui.kernel.RoleName]))
      }
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Change notification
  // ---------------------------------------------------------------------------------------------

  test("anUnchangedProfileAnswers304AndFiresNoChange") {
    TestControl.executeEmbed(
      for {
        fake <- fake(
          Behaviour.of(profile(Prod, 1L)).copy(events = Some(openStreamOf(changeBytes(Prod, 1L))))
        )
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        health <- client(fake, fastConfig).use { (profiles, _) =>
          profiles.onChange(change => changes.update(_ :+ change)) *> IO.sleep(1.second) *> profiles.health
        }
        seen <- changes.get
        calls <- fake.recorded
      } yield {
        // The stream said "version 1", which is the version already held, so the refetch is conditional
        // and answers 304 — and a 304 is not a change.
        assertEquals(seen, Nil)
        val conditional = calls.filter(_.path.endsWith("/profile")).flatMap(_.ifNoneMatch)
        assertEquals(conditional, List("\"1\""))
        assertEquals(health.lastError, None, "a 304 is a successful answer, not a failure")
        assertEquals(health.subscribed, true)
      }
    )
  }

  test("aVersionBumpOnTheStreamRefetchesExactlyThatCluster") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L), profile(Staging, 4L)))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        result <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            _ <- fake.reset
            // The operator edits prod-eu. The service bumps its version and says so on the stream.
            _ <- fake.update(current =>
              current.copy(
                profiles = current.profiles.updated(Prod, profile(Prod, 2L)),
                events = Some(openStreamOf(changeBytes(Prod, 2L)))
              )
            )
            // The subscription reconnects on its backoff and then reads the frame.
            _ <- IO.sleep(5.seconds)
            all <- profiles.all
            calls <- fake.recorded
          } yield (all, calls)
        }
        seen <- changes.get
      } yield {
        val (all, calls) = result
        assertEquals(all(Prod).version, 2L)
        assertEquals(all(Staging).version, 4L)
        assertEquals(seen, List(ProfileChange.Updated(Prod, Some(1L), 2L)))
        // Exactly that cluster, and exactly once: the other cluster's profile was not refetched.
        assertEquals(calls.count(_.path == "/internal/v1/clusters/prod-eu/profile"), 1)
        assertEquals(calls.count(_.path == "/internal/v1/clusters/staging/profile"), 0)
      }
    )
  }

  test("handlersThatThrowDoNotKillTheSubscription") {
    // A consumer's bad callback degrades that consumer, not this client and not the other handlers.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)))
        good <- Ref.of[IO, List[ProfileChange]](Nil)
        result <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(_ => IO.raiseError(new RuntimeException("a bad consumer")))
            _ <- profiles.onChange(change => good.update(_ :+ change))
            _ <- fake.update(current =>
              current.copy(
                profiles = current.profiles.updated(Prod, profile(Prod, 2L)),
                events = Some(openStreamOf(changeBytes(Prod, 2L)))
              )
            )
            _ <- IO.sleep(5.seconds)
            health <- profiles.health
          } yield health
        }
        seen <- good.get
      } yield {
        assertEquals(seen, List(ProfileChange.Updated(Prod, Some(1L), 2L)))
        assertEquals(result.subscribed, true)
      }
    )
  }

  test("deregisteringAHandlerStopsIt") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)))
        seen <- Ref.of[IO, List[ProfileChange]](Nil)
        _ <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            stop <- profiles.onChange(change => seen.update(_ :+ change))
            _ <- stop
            _ <- fake.update(current =>
              current.copy(
                profiles = current.profiles.updated(Prod, profile(Prod, 2L)),
                events = Some(openStreamOf(changeBytes(Prod, 2L)))
              )
            )
            _ <- IO.sleep(5.seconds)
          } yield ()
        }
        changes <- seen.get
      } yield assertEquals(changes, Nil)
    )
  }

  // ---------------------------------------------------------------------------------------------
  // The fallback poll
  // ---------------------------------------------------------------------------------------------

  test("theFallbackPollCatchesAChangeTheStreamMissed") {
    // The case that matters most in practice: a middlebox drops an idle socket without telling either
    // end, so the stream looks exactly like a quiet cluster. The poll is what bounds the damage.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        result <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            _ <- fake.update(current =>
              current.copy(profiles = current.profiles.updated(Prod, profile(Prod, 9L)))
            )
            // Nothing has been said on the stream, so nothing has happened yet.
            _ <- IO.sleep(30.seconds)
            before <- profiles.all
            _ <- IO.sleep(31.seconds)
            after <- profiles.all
          } yield (before, after)
        }
        seen <- changes.get
      } yield {
        val (before, after) = result
        assertEquals(before(Prod).version, 1L, "nothing may change before the poll interval elapses")
        assertEquals(after(Prod).version, 9L)
        assertEquals(seen, List(ProfileChange.Updated(Prod, Some(1L), 9L)))
      }
    )
  }

  test("aQuietPollCostsOne304PerClusterAndNothingElse") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        calls <- client(fake, fastConfig).use { (_, _) =>
          fake.reset *> IO.sleep(61.seconds) *> fake.recorded
        }
      } yield {
        assertEquals(calls.count(_.path == "/internal/v1/clusters"), 1)
        assertEquals(calls.filter(_.path.endsWith("/profile")).flatMap(_.ifNoneMatch), List("\"1\""))
      }
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Removal
  // ---------------------------------------------------------------------------------------------

  test("aDelayedRemovalCannotEraseAnAlreadyCurrentNewerProfile") {
    TestControl.executeEmbed(for {
      send <- cats.effect.Deferred[IO, Unit]
      processed <- cats.effect.Deferred[IO, Unit]
      bytes = changeBytes(Prod, 1L, ClusterChangeDto.Removed).getBytes("UTF-8").toList
      stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
        Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
      fake <- fake(Behaviour.of(profile(Prod, 2L)).copy(events = Some(stream)))
      changes <- Ref.of[IO, List[ProfileChange]](Nil)
      _ <- client(fake, fastConfig).use { (profiles, _) =>
        for {
          _ <- profiles.onChange(change => changes.update(_ :+ change))
          _ <- fake.reset
          _ <- send.complete(())
          _ <- processed.get
          current <- profiles.get(Prod)
          seen <- changes.get
          calls <- fake.recorded
        } yield {
          assertEquals(current.map(_.version), Some(2L))
          assertEquals(seen, Nil)
          assertEquals(calls.count(_.path == "/internal/v1/clusters"), 1)
        }
      }
    } yield ())
  }

  List(1L, 2L).foreach { previousVersion =>
    test(s"aDelayedRemovalRefetchesARecreatedVersionOneFromVersion-$previousVersion") {
      TestControl.executeEmbed(for {
        send <- cats.effect.Deferred[IO, Unit]
        processed <- cats.effect.Deferred[IO, Unit]
        bytes = changeBytes(Prod, previousVersion, ClusterChangeDto.Removed).getBytes("UTF-8").toList
        stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
          Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
        fake <- fake(Behaviour.of(profile(Prod, previousVersion)).copy(events = Some(stream)))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        _ <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            _ <- fake.update(_.copy(profiles = Map(Prod -> profile(Prod, 1L).copy(readOnly = true))))
            _ <- fake.reset
            _ <- send.complete(())
            _ <- processed.get
            current <- profiles.get(Prod)
            seen <- changes.get
            calls <- fake.recorded
          } yield {
            assertEquals(current.map(_.version), Some(1L))
            assertEquals(current.map(_.readOnly), Some(true))
            assertEquals(seen, List(ProfileChange.Updated(Prod, Some(previousVersion), 1L)))
            assertEquals(calls.count(_.path.endsWith("/profile")), 1)
            assertEquals(calls.filter(_.path.endsWith("/profile")).flatMap(_.ifNoneMatch), Nil)
          }
        }
      } yield ())
    }
  }

  List("listing", "profile").foreach { failingRequest =>
    test(s"aRemovalRevalidationFailurePreservesStateWithAReason-$failingRequest") {
      TestControl.executeEmbed(for {
        send <- cats.effect.Deferred[IO, Unit]
        processed <- cats.effect.Deferred[IO, Unit]
        bytes = changeBytes(Prod, 1L, ClusterChangeDto.Removed).getBytes("UTF-8").toList
        stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
          Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
        fake <- fake(Behaviour.of(profile(Prod, 2L)).copy(events = Some(stream)))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        _ <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            _ <- fake.update(
              _.copy(listFails = failingRequest == "listing", profileFails = failingRequest == "profile")
            )
            _ <- send.complete(())
            _ <- processed.get
            current <- profiles.get(Prod)
            seen <- changes.get
            health <- profiles.health
          } yield {
            assertEquals(current.map(_.version), Some(2L))
            assertEquals(seen, Nil)
            assert(health.lastError.exists(_.message.nonEmpty), health.toString)
            assert(health.failingSince.isDefined, health.toString)
          }
        }
      } yield ())
    }
  }

  test("aFailedListFetchNeverFiresRemoved") {
    // The assertion that stops a blip from tearing down every Kafka client in the process. "I cannot
    // see the list" is not "the cluster was deleted", and only one of those is a reason to disconnect.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        held <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            _ <- fake.update(_.copy(listFails = true))
            _ <- IO.sleep(5.minutes)
            all <- profiles.all
            health <- profiles.health
          } yield (all, health)
        }
        seen <- changes.get
      } yield {
        val (all, health) = held
        assertEquals(seen, Nil)
        assertEquals(all(Prod).version, 1L, "the last known profile is still served")
        assert(health.lastError.isDefined, health.toString)
      }
    )
  }

  test("aSuccessfulListWithoutAClusterFiresRemoved") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L), profile(Staging, 4L)).copy(events = silent))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        all <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            _ <- fake.update(current => current.copy(profiles = current.profiles.removed(Staging)))
            _ <- IO.sleep(61.seconds)
            all <- profiles.all
          } yield all
        }
        seen <- changes.get
      } yield {
        assertEquals(seen, List(ProfileChange.Removed(Staging)))
        assertEquals(all.keySet, Set(Prod))
      }
    )
  }

  test("aRemovedEventOnTheStreamDropsThatClusterImmediately") {
    TestControl.executeEmbed(
      for {
        send <- cats.effect.Deferred[IO, Unit]
        processed <- cats.effect.Deferred[IO, Unit]
        bytes = changeBytes(Staging, 4L, ClusterChangeDto.Removed).getBytes("UTF-8").toList
        stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
          Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L), profile(Staging, 4L))
            .copy(events = Some(stream))
        )
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        all <- client(fake, fastConfig).use { (profiles, _) =>
          profiles.onChange(change => changes.update(_ :+ change)) *>
            fake.update(current => current.copy(profiles = current.profiles.removed(Staging))) *>
            send.complete(()) *> processed.get *> profiles.all
        }
        seen <- changes.get
      } yield {
        assertEquals(seen, List(ProfileChange.Removed(Staging)))
        assertEquals(all.keySet, Set(Prod))
      }
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Reconnection and health
  // ---------------------------------------------------------------------------------------------

  test("oneWarningPerDisconnectNotOnePerAttempt") {
    // A log line per attempt turns a two-hour outage into thousands of identical lines that bury the
    // one that mattered.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = None))
        warnings <- client(fake, fastConfig).use { (_, logger) =>
          IO.sleep(10.minutes) *> logger.entries.map(_.filter(_.level == "warn"))
        }
      } yield {
        assertEquals(warnings.size, 1, warnings.map(_.message).mkString("\n"))
        assert(warnings.head.message.contains("cluster change stream"), warnings.head.message)
      }
    )
  }

  test("healthFailingSinceIsSticky") {
    // The question the field answers is "how long has this been broken". One that moved with every
    // retry would say "a second ago" during an outage that started at breakfast.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        result <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- fake.update(_.copy(listFails = true))
            _ <- IO.sleep(61.seconds)
            first <- profiles.health
            _ <- IO.sleep(5.minutes)
            later <- profiles.health
            _ <- fake.update(_.copy(listFails = false))
            // Long enough for the next poll after the recovery, not merely one interval: the poll runs
            // on its own schedule and the previous one had already fired.
            _ <- IO.sleep(2.minutes)
            recovered <- profiles.health
          } yield (first, later, recovered)
        }
      } yield {
        val (first, later, recovered) = result
        assertEquals(first.failingSince, later.failingSince, "failingSince must not move with each retry")
        assert(later.lastError.isDefined)
        // And it clears on recovery, so the next outage gets its own instant.
        assertEquals(recovered.failingSince, None)
        assertEquals(recovered.lastError, None)
        assert(recovered.lastSuccessAt.isDefined)
      }
    )
  }

  test("subscribedIsTrueOnlyWhileTheStreamIsActuallyOpen") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = None))
        closed <- client(fake, fastConfig).use((profiles, _) => IO.sleep(5.seconds) *> profiles.health)
        healthy <- ClusterClientFixture.fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        open <- client(healthy, fastConfig).use((profiles, _) => IO.sleep(1.second) *> profiles.health)
      } yield {
        assertEquals(closed.subscribed, false)
        assertEquals(open.subscribed, true)
      }
    )
  }

  List(StatusCode.ServiceUnavailable, StatusCode.Unauthorized).foreach { status =>
    test(s"non2xxStreamStatusPreservesBackoffAndLogsOnce-${status.code}") {
      TestControl.executeEmbed(
        for {
          drained <- Ref.of[IO, Int](0)
          errorBody = Stream.emits("{\"error\":\"unavailable\"}".getBytes("UTF-8").toList).covary[IO] ++
            Stream.eval(drained.update(_ + 1)).drain
          fake <- fake(
            Behaviour
              .of(profile(Prod, 1L))
              .copy(events = Some(errorBody), streamStatus = status)
          )
          outcome <- client(fake, fastConfig).use { (profiles, logger) =>
            for {
              _ <- IO.sleep(10.minutes)
              healthDuringOutage <- profiles.health
              warnings <- logger.entries.map(_.filter(_.level == "warn"))
              callsDuringOutage <- fake.recorded
              drainedCount <- drained.get
              // Once the stream recovers to 200, subscription opens normally.
              _ <- fake.update(_.copy(events = silent, streamStatus = StatusCode.Ok))
              _ <- IO.sleep(1.minute)
              healthAfterRecovery <- profiles.health
            } yield (healthDuringOutage, warnings, callsDuringOutage, drainedCount, healthAfterRecovery)
          }
        } yield {
          val streamCalls = outcome._3.count(_.path.endsWith("/stream"))
          assertEquals(outcome._1.subscribed, false, "non-2xx must never mark subscribed=true")
          assertEquals(outcome._2.size, 1, outcome._2.map(_.message).mkString("\n"))
          assert(
            outcome._2.head.context.get("reason").exists(_.contains(status.code.toString)),
            s"expected warning reason to mention HTTP ${status.code}, got ${outcome._2.head}"
          )
          // With exponential backoff (1+2+4+8+16+30*N), 10 minutes is ~24 attempts, not ~500+ from 1s resets.
          assert(
            streamCalls < 40,
            s"backoff was reset on non-2xx: $streamCalls stream attempts in 10 minutes"
          )
          assertEquals(outcome._4, streamCalls, "every non-2xx error body must be drained")
          assertEquals(outcome._5.subscribed, true, "subscription must open once HTTP 200 resumes")
        }
      )
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Cancellation
  // ---------------------------------------------------------------------------------------------

  test("releasingTheClientLeavesNothingRunning") {
    // ADR-002: a resource's cancellation path is tested, not assumed. After release, an hour of virtual
    // time passes and the backend sees nothing — no poll, no reconnect, no request in flight.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        _ <- client(fake, fastConfig).use { (profiles, _) =>
          profiles.onChange(change => changes.update(_ :+ change)) *> IO.sleep(1.second)
        }
        _ <- fake.reset
        // Everything that could still be running would run in this hour: sixty poll intervals and, if
        // the subscription had survived, a hundred and twenty reconnects.
        _ <- IO.sleep(1.hour)
        after <- fake.recorded
        fired <- changes.get
      } yield {
        assertEquals(after, Nil, "a request after release means a fiber outlived the resource")
        assertEquals(fired, Nil)
      }
    )
  }

  test("releaseIsPromptEvenWhileTheStreamIsOpen") {
    // A release that waited for an SSE connection to end would wait for ever: a healthy stream does not
    // end, it goes quiet.
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        before <- IO.monotonic
        _ <- client(fake, fastConfig).use((_, _) => IO.sleep(10.seconds))
        after <- IO.monotonic
      } yield assertEquals(after - before, 10.seconds)
    )
  }

  test("releasingAnActiveClientDecrementsSubscribedGaugeAndResetsHealth") {
    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      def subscribedGauge: IO[Long] =
        testkit.collectMetrics.map { metrics =>
          metrics
            .filter(_.getName == MetricNames.ClusterProfileSubscribed)
            .flatMap(_.getLongSumData.getPoints.asScala.toList)
            .map(_.getValue)
            .sum
        }

      for {
        bodyReleased <- Ref.of[IO, Boolean](false)
        body = Stream.bracket(IO.unit)(_ => bodyReleased.set(true)).flatMap(_ => Stream.never[IO])
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = Some(body)))
        allocated <- client(fake, fastConfig, telemetry).allocated
        profiles = allocated._1._1
        release = allocated._2
        _ <- IO.sleep(1.second)
        healthWhileOpen <- profiles.health
        gaugeWhileOpen <- subscribedGauge
        _ <- release
        healthAfterRelease <- profiles.health
        gaugeAfterRelease <- subscribedGauge
        streamClosed <- bodyReleased.get
      } yield {
        assertEquals(healthWhileOpen.subscribed, true)
        assertEquals(gaugeWhileOpen, 1L)
        assertEquals(healthAfterRelease.subscribed, false)
        assertEquals(gaugeAfterRelease, 0L)
        assertEquals(streamClosed, true)
      }
    }

    TestControl.executeEmbed(program)
  }

  test("reconnectAfterCleanStreamEndKeepsSubscribedGaugeBalanced") {
    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      def subscribedGauge: IO[Long] =
        testkit.collectMetrics.map { metrics =>
          metrics
            .filter(_.getName == MetricNames.ClusterProfileSubscribed)
            .flatMap(_.getLongSumData.getPoints.asScala.toList)
            .map(_.getValue)
            .sum
        }

      for {
        attempts <- Ref.of[IO, Int](0)
        // First connection ends cleanly (EOF), second stays open.
        firstBody = Stream.eval(attempts.update(_ + 1)).drain
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = Some(firstBody)))
        allocated <- client(fake, fastConfig, telemetry).allocated
        profiles = allocated._1._1
        release = allocated._2
        _ <- IO.sleep(100.millis)
        _ <- fake.update(_.copy(events = silent))
        _ <- IO.sleep(5.seconds)
        healthReconnected <- profiles.health
        gaugeReconnected <- subscribedGauge
        _ <- release
        healthAfterRelease <- profiles.health
        gaugeAfterRelease <- subscribedGauge
      } yield {
        assertEquals(healthReconnected.subscribed, true)
        assertEquals(gaugeReconnected, 1L)
        assertEquals(healthAfterRelease.subscribed, false)
        assertEquals(gaugeAfterRelease, 0L)
      }
    }

    TestControl.executeEmbed(program)
  }

  // ---------------------------------------------------------------------------------------------
  // Redirect suppression, response bounds, and secret-free decode diagnostics
  // ---------------------------------------------------------------------------------------------

  test("everyRequestDisablesRedirectsAndBoundsFiniteResponses") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        calls <- client(fake, fastConfig).use { (_, _) =>
          IO.sleep(1.second) *> fake.recorded
        }
      } yield {
        val listCalls = calls.filter(_.path == "/internal/v1/clusters")
        val profileCalls = calls.filter(_.path.endsWith("/profile"))
        val streamCalls = calls.filter(_.path.endsWith("/stream"))

        assert(listCalls.nonEmpty, calls.toString)
        assert(profileCalls.nonEmpty, calls.toString)
        assert(streamCalls.nonEmpty, calls.toString)

        assert(calls.forall(!_.followRedirects), s"redirects must be disabled on every request: $calls")
        assert(
          listCalls.forall(_.maxResponseBodyLength.contains(HttpClusterProfiles.MaxResponseBytes)),
          listCalls.toString
        )
        assert(
          profileCalls.forall(_.maxResponseBodyLength.contains(HttpClusterProfiles.MaxResponseBytes)),
          profileCalls.toString
        )
      }
    )
  }

  test("redirectResponsesAreTreatedAsErrorsAndNeverFollowed") {
    val redirect = IO.pure(
      sttp.client4.testing.ResponseStub.adjust(
        "",
        StatusCode.Found,
        List(sttp.model.Header("Location", "http://169.254.169.254/latest/meta-data/"))
      )
    )
    TestControl.executeEmbed(
      for {
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(
              profileOverride = Some(redirect),
              events = Some(Stream.empty),
              streamStatus = StatusCode.Found
            )
        )
        outcome <- client(fake, fastConfig).use { (profiles, _) =>
          IO.sleep(1.second) *> (profiles.all, profiles.health, fake.recorded).tupled
        }
      } yield {
        val (all, health, calls) = outcome
        assertEquals(all, Map.empty[kui.kernel.ClusterId, ClusterProfile])
        assertEquals(health.subscribed, false)
        assert(health.lastError.isDefined, health.toString)
        assert(calls.forall(!_.followRedirects), calls.toString)
      }
    )
  }

  test("oversizedProfileAndListResponsesAreRejectedWithoutDecoding") {
    val oversized = "a" * (HttpClusterProfiles.MaxResponseBytes.toInt + 1)
    val limitException = new RuntimeException(
      "stream aborted",
      kui.http.upstream.BoundedResponse.LimitExceeded(HttpClusterProfiles.MaxResponseBytes)
    )

    TestControl.executeEmbed(
      for {
        fakeBody <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(profileOverride =
              Some(IO.pure(sttp.client4.testing.ResponseStub.adjust(oversized, StatusCode.Ok)))
            )
        )
        bodyHealth <- client(fakeBody, fastConfig).use((profiles, _) => profiles.health)
        fakeLimit <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(listOverride = Some(IO.raiseError(limitException)))
        )
        limitHealth <- client(fakeLimit, fastConfig).use((profiles, _) => profiles.health)
      } yield {
        assertEquals(
          bodyHealth.lastError,
          Some(
            kui.kernel.error.InfrastructureError.Unreachable(
              "cluster",
              "response exceeded its configured size limit"
            )
          )
        )
        assertEquals(
          limitHealth.lastError,
          Some(
            kui.kernel.error.InfrastructureError.Unreachable(
              "cluster",
              "response exceeded its configured size limit"
            )
          )
        )
      }
    )
  }

  test("malformedCredentialBearingBodiesNeverLeakSecretsIntoHealthOrLogs") {
    val canary = "super-secret-profile-canary-987654"
    val brokenProfileJson = s"""{"id":"prod-eu","password":"$canary","version":"not-a-number"}"""
    val brokenListJson = s"""{"items":[{"secret":"$canary"}],"generatedAt":12345}"""

    TestControl.executeEmbed(
      for {
        fakeProfile <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(
              profileOverride =
                Some(IO.pure(sttp.client4.testing.ResponseStub.adjust(brokenProfileJson, StatusCode.Ok)))
            )
        )
        profileResult <- client(fakeProfile, fastConfig).use { (profiles, logger) =>
          (profiles.health, logger.entries).tupled
        }
        fakeList <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(
              listOverride =
                Some(IO.pure(sttp.client4.testing.ResponseStub.adjust(brokenListJson, StatusCode.Ok)))
            )
        )
        listResult <- client(fakeList, fastConfig).use { (profiles, logger) =>
          (profiles.health, logger.entries).tupled
        }
      } yield {
        val (pHealth, pLogs) = profileResult
        val (lHealth, lLogs) = listResult

        assert(pHealth.lastError.isDefined, pHealth.toString)
        assert(!pHealth.toString.contains(canary), pHealth.toString)
        assert(!pLogs.mkString("\n").contains(canary), pLogs.toString)

        assert(lHealth.lastError.isDefined, lHealth.toString)
        assert(!lHealth.toString.contains(canary), lHealth.toString)
        assert(!lLogs.mkString("\n").contains(canary), lLogs.toString)
      }
    )
  }

  // ---------------------------------------------------------------------------------------------
  // SSE stream-open timeout, status/content-type validation, bounded error drain, and 404 eviction
  // ---------------------------------------------------------------------------------------------

  test("streamRequestSetsReadTimeoutAndTimesOutStalledHeaderOpenWithPromptCancellation") {
    TestControl.executeEmbed(
      for {
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(streamOverride = Some(IO.never))
        )
        outcome <- client(fake, fastConfig).use { (profiles, logger) =>
          for {
            // Wait long enough for the first stream-open to time out at 5s and enter backoff.
            _ <- IO.sleep(10.seconds)
            healthDuringHang <- profiles.health
            warnings <- logger.entries.map(_.filter(_.level == "warn"))
            callsBeforeRelease <- fake.recorded
            beforeRelease <- IO.monotonic
          } yield (healthDuringHang, warnings, callsBeforeRelease, beforeRelease)
        }
        afterRelease <- IO.monotonic
      } yield {
        val (healthDuringHang, warnings, callsBeforeRelease, beforeRelease) = outcome
        val streamCalls = callsBeforeRelease.filter(_.path.endsWith("/stream"))
        assert(streamCalls.nonEmpty, callsBeforeRelease.toString)
        assert(
          streamCalls.forall(_.readTimeout == fastConfig.requestTimeout),
          s"stream open must set readTimeout=${fastConfig.requestTimeout}: $streamCalls"
        )
        assertEquals(healthDuringHang.subscribed, false)
        assertEquals(warnings.size, 1, warnings.map(_.message).mkString("\n"))
        assertEquals(afterRelease - beforeRelease, Duration.Zero, "release must not block on hanging open")
      }
    )
  }

  test("stalledAndOversizedErrorBodiesBoundDrainTimeoutAllowPromptShutdownAndPreserveBackoff") {
    TestControl.executeEmbed(
      for {
        stalledFinalized <- Ref.of[IO, Int](0)
        stalledBody =
          Stream.bracket(IO.unit)(_ => stalledFinalized.update(_ + 1)).flatMap(_ => Stream.never[IO])
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(events = Some(stalledBody), streamStatus = StatusCode.ServiceUnavailable)
        )
        // Release while draining a stalled 503 body: must complete immediately and run body finalizer.
        beforeRelease <- client(fake, fastConfig).use { (profiles, _) =>
          IO.sleep(1.second) *> profiles.health.flatMap { health =>
            assertEquals(health.subscribed, false)
            IO.monotonic
          }
        }
        afterRelease <- IO.monotonic
        finalizedOnRelease <- stalledFinalized.get
        // Also verify a stalled 503 body times out after requestTimeout and reconnects when 200 resumes.
        _ <- fake.reset
        recovered <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- IO.sleep(10.seconds)
            _ <- fake.update(_.copy(events = silent, streamStatus = StatusCode.Ok))
            _ <- IO.sleep(10.seconds)
            health <- profiles.health
          } yield health
        }
        // Oversized 503 body is capped at MaxResponseBytes and does not spin forever.
        oversizedBytesRead <- Ref.of[IO, Long](0L)
        oversizedBody = Stream
          .constant(0.toByte)
          .covary[IO]
          .chunks
          .evalTap(chunk => oversizedBytesRead.update(_ + chunk.size.toLong))
          .unchunks
        fakeHuge <- ClusterClientFixture.fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(events = Some(oversizedBody), streamStatus = StatusCode.BadGateway)
        )
        hugeHealth <- client(fakeHuge, fastConfig).use { (profiles, _) =>
          IO.sleep(500.millis) *> profiles.health
        }
        bytesRead <- oversizedBytesRead.get
      } yield {
        assertEquals(afterRelease - beforeRelease, Duration.Zero, "release must cancel stalled 503 drain")
        assert(finalizedOnRelease >= 1, s"expected stalled body finalizer to run, got $finalizedOnRelease")
        assertEquals(recovered.subscribed, true)
        assertEquals(hugeHealth.subscribed, false)
        assert(
          bytesRead <= HttpClusterProfiles.MaxResponseBytes + 65536L,
          s"error body drain exceeded byte cap: $bytesRead"
        )
      }
    )
  }

  List(
    "HTTP 204 No Content" -> (StatusCode.NoContent, Nil),
    "HTTP 200 text/html" -> (
      StatusCode.Ok,
      List(sttp.model.Header("Content-Type", "text/html; charset=utf-8"))
    )
  ).foreach { case (label, (status, headers)) =>
    test(s"nonEventStreamSuccessResponseIsRejectedAndPreservesBackoff-$label") {
      TestControl.executeEmbed(
        for {
          fake <- fake(
            Behaviour
              .of(profile(Prod, 1L))
              .copy(events = Some(Stream.empty), streamStatus = status, streamHeaders = headers)
          )
          outcome <- client(fake, fastConfig).use { (profiles, logger) =>
            for {
              _ <- IO.sleep(10.minutes)
              healthDuringBad <- profiles.health
              warnings <- logger.entries.map(_.filter(_.level == "warn"))
              callsDuringBad <- fake.recorded
              _ <- fake.update(
                _.copy(
                  events = silent,
                  streamStatus = StatusCode.Ok,
                  streamHeaders = List(sttp.model.Header("Content-Type", "text/event-stream; charset=utf-8"))
                )
              )
              _ <- IO.sleep(1.minute)
              healthAfterGood <- profiles.health
            } yield (healthDuringBad, warnings, callsDuringBad, healthAfterGood)
          }
        } yield {
          val (healthDuringBad, warnings, callsDuringBad, healthAfterGood) = outcome
          val streamCalls = callsDuringBad.count(_.path.endsWith("/stream"))
          assertEquals(healthDuringBad.subscribed, false, s"$label must not mark subscribed=true")
          assertEquals(warnings.size, 1, warnings.map(_.message).mkString("\n"))
          assert(streamCalls < 40, s"$label reset backoff: $streamCalls attempts in 10 minutes")
          assertEquals(healthAfterGood.subscribed, true)
        }
      )
    }
  }

  test("authoritative404ClusterNotFoundOnRefreshEvictsProfileWithoutDegradingHealth") {
    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      for {
        send <- cats.effect.Deferred[IO, Unit]
        processed <- cats.effect.Deferred[IO, Unit]
        bytes = changeBytes(Staging, 5L, ClusterChangeDto.Updated).getBytes("UTF-8").toList
        stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
          Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L), profile(Staging, 4L))
            .copy(events = Some(stream))
        )
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        outcome <- client(fake, fastConfig, telemetry).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            // Staging is deleted on the server right before the client refetches it on an Updated frame.
            _ <- fake.update(current => current.copy(profiles = current.profiles.removed(Staging)))
            _ <- send.complete(())
            _ <- processed.get
            // Let evalMap(handle) finish processing the event.
            _ <- IO.sleep(100.millis)
            all <- profiles.all
            health <- profiles.health
            seen <- changes.get
          } yield (all, health, seen)
        }
        metrics <- testkit.collectMetrics
      } yield {
        val (all, health, seen) = outcome
        assertEquals(all.keySet, Set(Prod), "authoritative 404 must evict the deleted cluster")
        assertEquals(seen, List(ProfileChange.Removed(Staging)))
        assertEquals(health.lastError, None, s"authoritative 404 must not degrade health: $health")
        assertEquals(health.failingSince, None, s"authoritative 404 must not set failingSince: $health")

        val notFoundCount = metrics
          .filter(_.getName == MetricNames.ClusterProfileFetch)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .filter(point =>
            Option(
              point.getAttributes
                .get(io.opentelemetry.api.common.AttributeKey.stringKey(MetricNames.Attr.Outcome))
            ).contains("not_found")
          )
          .map(_.getValue)
          .sum
        assertEquals(notFoundCount, 1L)
      }
    }

    TestControl.executeEmbed(program)
  }

  test("nonEnvelopeProxy404OnRefreshPreservesCachedProfileAndRecordsFailure") {
    TestControl.executeEmbed(
      for {
        send <- cats.effect.Deferred[IO, Unit]
        processed <- cats.effect.Deferred[IO, Unit]
        bytes = changeBytes(Staging, 5L, ClusterChangeDto.Updated).getBytes("UTF-8").toList
        stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
          Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L), profile(Staging, 4L))
            .copy(events = Some(stream))
        )
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        outcome <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            _ <- fake.update(
              _.copy(profileOverride =
                Some(
                  IO.pure(
                    sttp.client4.testing.ResponseStub.adjust(
                      "<html>404 Not Found</html>",
                      StatusCode.NotFound
                    )
                  )
                )
              )
            )
            _ <- send.complete(())
            _ <- processed.get
            _ <- IO.sleep(100.millis)
            all <- profiles.all
            health <- profiles.health
            seen <- changes.get
          } yield (all, health, seen)
        }
      } yield {
        val (all, health, seen) = outcome
        assertEquals(all.keySet, Set(Prod, Staging), "proxy 404 must preserve cached profiles")
        assertEquals(seen, Nil)
        assert(health.lastError.isDefined, health.toString)
        assert(health.failingSince.isDefined, health.toString)
      }
    )
  }

  test("releaseUnenteredBodySynchronizesEntryAndRunsFinalizersOnInfiniteAndEagerStreams") {
    TestControl.executeEmbed(
      for {
        neverFinalized <- Ref.of[IO, Boolean](false)
        neverBody = Stream.bracket(IO.unit)(_ => neverFinalized.set(true)).flatMap(_ => Stream.never[IO])
        _ <- HttpClusterProfiles.releaseUnenteredBody[IO](neverBody)
        neverDone <- neverFinalized.get

        eagerFinalized <- Ref.of[IO, Boolean](false)
        eagerBody =
          Stream.bracket(IO.unit)(_ => eagerFinalized.set(true)).flatMap(_ => Stream.constant(0.toByte))
        _ <- HttpClusterProfiles.releaseUnenteredBody[IO](eagerBody)
        eagerDone <- eagerFinalized.get

        cededFinalized <- Ref.of[IO, Boolean](false)
        cededBody = Stream.eval(IO.cede >> IO.cede).drain ++
          Stream.bracket(IO.unit)(_ => cededFinalized.set(true)).flatMap(_ => Stream.never[IO])
        _ <- HttpClusterProfiles.releaseUnenteredBody[IO](cededBody)
        cededDone <- cededFinalized.get
      } yield {
        assertEquals(neverDone, true, "unentered infinite SSE stream finalizer must run")
        assertEquals(eagerDone, true, "unentered eager stream finalizer must run")
        assertEquals(cededDone, true, "stream with async steps before bracket must still finalize")
      }
    )
  }

  test("streamOpenTimeoutRaceReleasesLateCompletingUnsafeStreamBody") {
    TestControl.executeEmbed(
      for {
        bodyReleased <- Ref.of[IO, Int](0)
        firstStream <- Ref.of[IO, Boolean](true)
        lateBody = Stream.never[IO].onFinalize(bodyReleased.update(_ + 1))
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = Some(lateBody)))
        // Wrap `send` itself in `uncancelable` for the first `/stream` request so `send` completes with
        // `Outcome.Succeeded` right after the open timeout fires, exercising raced-response cleanup.
        racingBackend = new sttp.client4.wrappers.DelegateBackend[IO, sttp.capabilities.fs2.Fs2Streams[IO]](
          fake.backend
        ) with sttp.client4.StreamBackend[IO, sttp.capabilities.fs2.Fs2Streams[IO]] {
          override def send[T](
              request: sttp.client4.GenericRequest[
                T,
                sttp.capabilities.fs2.Fs2Streams[IO] & sttp.capabilities.Effect[IO]
              ]
          ): IO[sttp.client4.Response[T]] =
            if request.uri.path.endsWith(List("stream")) then
              firstStream.getAndSet(false).flatMap { isFirst =>
                if isFirst then
                  IO.uncancelable(_ =>
                    IO.sleep(fastConfig.requestTimeout + 50.millis) *> fake.backend.send(request)
                  )
                else fake.backend.send(request)
              }
            else fake.backend.send(request)
        }
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        _ <- HttpClusterProfiles
          .resource[IO](
            BaseUri,
            racingBackend,
            kui.security.PrincipalCodec.inProcess[IO],
            kui.kernel.UserName.unsafe("kui-topic-service"),
            fastConfig,
            Telemetry.noop[IO],
            logger
          )
          .use { profiles =>
            for {
              _ <- IO.sleep(fastConfig.requestTimeout + 500.millis)
              releasedAfterTimeout <- bodyReleased.get
              _ <- fake.update(_.copy(events = silent))
              _ <- IO.sleep(3.seconds)
              health <- profiles.health
            } yield {
              assertEquals(
                releasedAfterTimeout,
                1,
                "late-completing unsafe stream body must be closed exactly once on timeout race"
              )
              assertEquals(health.subscribed, true, "subscription must recover cleanly on subsequent attempt")
            }
          }
      } yield ()
    )
  }

  test("listClustersAndFetchProfileEnforceCatsEffectRequestTimeoutAndReleaseRefreshGate") {
    TestControl.executeEmbed(
      for {
        fakeListHang <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(listOverride = Some(IO.never), events = silent)
        )
        listOutcome <- client(fakeListHang, fastConfig).use { (profiles, _) =>
          for {
            duringHang <- profiles.health
            _ <- fakeListHang.update(_.copy(listOverride = None))
            _ <- IO.sleep(fastConfig.pollInterval + 1.second)
            afterRecovery <- (profiles.all, profiles.health).tupled
          } yield (duringHang, afterRecovery)
        }

        fakeProfileHang <- ClusterClientFixture.fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(profileOverride = Some(IO.never), events = silent)
        )
        profileOutcome <- client(fakeProfileHang, fastConfig).use { (profiles, _) =>
          for {
            duringHang <- profiles.health
            _ <- fakeProfileHang.update(_.copy(profileOverride = None))
            _ <- IO.sleep(fastConfig.pollInterval + 1.second)
            afterRecovery <- (profiles.all, profiles.health).tupled
          } yield (duringHang, afterRecovery)
        }
      } yield {
        val expectedTimeout =
          kui.kernel.error.InfrastructureError.Timeout("cluster", fastConfig.requestTimeout.toMillis)

        assertEquals(listOutcome._1.lastError, Some(expectedTimeout))
        assertEquals(listOutcome._2._1.keySet, Set(Prod))
        assertEquals(listOutcome._2._2.lastError, None)

        assertEquals(profileOutcome._1.lastError, Some(expectedTimeout))
        assertEquals(profileOutcome._2._1.keySet, Set(Prod))
        assertEquals(profileOutcome._2._2.lastError, None)
      }
    )
  }

  test("partialProfileFailureKeepsStickyFailingSinceAndLastErrorAcrossPollsUntilRecovery") {
    TestControl.executeEmbed(
      for {
        // Prod sorts before Staging ("prod-eu" < "staging"): Prod fails while Staging succeeds in the
        // same refreshAll pass. Staging's 200/304 and listClusters's 200 must never erase Prod's failure
        // or reset failingSince.
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L), profile(Staging, 4L))
            .copy(failingProfiles = Set(Prod), events = silent)
        )
        outcome <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            initialAll <- profiles.all
            initialHealth <- profiles.health
            _ <- IO.sleep(3.minutes)
            laterHealth <- profiles.health
            // Recover Prod and verify health clears cleanly on the next poll.
            _ <- fake.update(_.copy(failingProfiles = Set.empty))
            _ <- IO.sleep(2.minutes)
            recoveredAll <- profiles.all
            recoveredHealth <- profiles.health
          } yield (initialAll, initialHealth, laterHealth, recoveredAll, recoveredHealth)
        }
      } yield outcome match {
        case (initialAll, initialHealth, laterHealth, recoveredAll, recoveredHealth) =>
          assertEquals(initialAll.keySet, Set(Staging))
          assert(initialHealth.lastSuccessAt.isDefined, initialHealth.toString)
          assert(initialHealth.lastError.isDefined, initialHealth.toString)
          assert(initialHealth.failingSince.isDefined, initialHealth.toString)

          assertEquals(
            laterHealth.failingSince,
            initialHealth.failingSince,
            s"failingSince must remain sticky across polls while $Prod keeps failing"
          )
          assert(laterHealth.lastError.isDefined, laterHealth.toString)
          assert(
            laterHealth.lastSuccessAt.exists(later => initialHealth.lastSuccessAt.forall(!later.isBefore(_))),
            s"lastSuccessAt should keep advancing on healthy responses: $initialHealth -> $laterHealth"
          )

          assertEquals(recoveredAll.keySet, Set(Prod, Staging))
          assertEquals(recoveredHealth.lastError, None)
          assertEquals(recoveredHealth.failingSince, None)
      }
    )
  }

  test("removingAClusterWithPersistentFetchFailureClearsHealthOnNextPoll") {
    TestControl.executeEmbed(
      for {
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L), profile(Staging, 4L))
            .copy(failingProfiles = Set(Staging), events = silent)
        )
        outcome <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            failingHealth <- profiles.health
            _ <- fake.update(current =>
              current.copy(profiles = current.profiles.removed(Staging), failingProfiles = Set.empty)
            )
            _ <- IO.sleep(2.minutes)
            clearedHealth <- profiles.health
          } yield (failingHealth, clearedHealth)
        }
      } yield {
        assertEquals(outcome._1.lastError.isDefined, true, outcome._1.toString)
        assert(outcome._1.failingSince.isDefined, outcome._1.toString)
        assertEquals(outcome._2.lastError, None)
        assertEquals(outcome._2.failingSince, None)
      }
    )
  }

  test("failingPrincipalSignRecordsHealthEmitsSanitizedWarningAndRecovers") {
    val secretDetail = "secret-signing-key-material-canary"
    val delegate = kui.security.PrincipalCodec.inProcess[IO]

    TestControl.executeEmbed(
      for {
        failing <- Ref.of[IO, Boolean](true)
        flakyCodec = new kui.security.PrincipalCodec[IO] {
          def sign(claims: kui.security.PrincipalClaims): IO[kui.security.SignedPrincipal] =
            failing.get.flatMap { isFailing =>
              if isFailing then
                IO.raiseError(new IllegalStateException(s"no active signing key: $secretDetail"))
              else delegate.sign(claims)
            }

          def verify(
              token: kui.security.SignedPrincipal,
              expected: kui.kernel.ServiceId,
              request: kui.security.RequestDigest,
              now: java.time.Instant
          ): IO[Either[kui.security.PrincipalError, kui.security.Principal]] =
            delegate.verify(token, expected, request, now)
        }
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        outcome <- HttpClusterProfiles
          .resource[IO](
            BaseUri,
            fake.backend,
            flakyCodec,
            kui.kernel.UserName.unsafe("kui-topic-service"),
            fastConfig,
            Telemetry.noop[IO],
            logger
          )
          .use { profiles =>
            for {
              startupHealth <- profiles.health
              startupWarnings <- logger.entries.map(_.filter(_.level == "warn"))
              _ <- IO.sleep(2.minutes)
              stillFailingHealth <- profiles.health
              _ <- failing.set(false)
              _ <- IO.sleep(2.minutes)
              recoveredAll <- profiles.all
              recoveredHealth <- profiles.health
              allLogs <- logger.entries
            } yield (
              startupHealth,
              startupWarnings,
              stillFailingHealth,
              recoveredAll,
              recoveredHealth,
              allLogs
            )
          }
      } yield outcome match {
        case (startupHealth, startupWarnings, stillFailingHealth, recoveredAll, recoveredHealth, allLogs) =>
          assert(startupHealth.lastError.isDefined, startupHealth.toString)
          assert(startupHealth.failingSince.isDefined, startupHealth.toString)
          assertEquals(
            stillFailingHealth.failingSince,
            startupHealth.failingSince,
            "failingSince must stay sticky while signing remains broken"
          )
          assert(startupWarnings.nonEmpty, "signing failure must emit a warning log")
          assert(
            !startupHealth.toString.contains(secretDetail),
            s"health leaked raw signing exception message: $startupHealth"
          )
          assert(
            !allLogs.mkString("\n").contains(secretDetail),
            s"logs leaked raw signing exception message: $allLogs"
          )
          assertEquals(recoveredAll.keySet, Set(Prod))
          assertEquals(recoveredHealth.lastError, None)
          assertEquals(recoveredHealth.failingSince, None)
          assert(recoveredHealth.lastSuccessAt.isDefined, recoveredHealth.toString)
      }
    )
  }

  test("failingPrincipalSignOnProfileFetchCountsFailedMetricRecordsHealthAndRecovers") {
    val delegate = kui.security.PrincipalCodec.inProcess[IO]

    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      for {
        failProfileSign <- Ref.of[IO, Boolean](true)
        profileSignDigest = kui.security.RequestDigest.ofRequestLine(
          "GET",
          "/internal/v1/clusters/prod-eu/profile"
        )
        flakyCodec = new kui.security.PrincipalCodec[IO] {
          def sign(claims: kui.security.PrincipalClaims): IO[kui.security.SignedPrincipal] =
            failProfileSign.get.flatMap { shouldFail =>
              if shouldFail && claims.requestDigest == profileSignDigest then
                IO.raiseError(new IllegalStateException("signing key rotated out"))
              else delegate.sign(claims)
            }

          def verify(
              token: kui.security.SignedPrincipal,
              expected: kui.kernel.ServiceId,
              request: kui.security.RequestDigest,
              now: java.time.Instant
          ): IO[Either[kui.security.PrincipalError, kui.security.Principal]] =
            delegate.verify(token, expected, request, now)
        }
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        outcome <- HttpClusterProfiles
          .resource[IO](
            BaseUri,
            fake.backend,
            flakyCodec,
            kui.kernel.UserName.unsafe("kui-topic-service"),
            fastConfig,
            telemetry,
            logger
          )
          .use { profiles =>
            for {
              initialHealth <- profiles.health
              initialAll <- profiles.all
              warnings <- logger.entries.map(_.filter(_.level == "warn"))
              _ <- failProfileSign.set(false)
              _ <- IO.sleep(2.minutes)
              recoveredAll <- profiles.all
              recoveredHealth <- profiles.health
            } yield (initialHealth, initialAll, warnings, recoveredAll, recoveredHealth)
          }
        metrics <- testkit.collectMetrics
      } yield outcome match {
        case (initialHealth, initialAll, warnings, recoveredAll, recoveredHealth) =>
          assertEquals(initialAll, Map.empty[kui.kernel.ClusterId, ClusterProfile])
          assert(initialHealth.lastError.isDefined, initialHealth.toString)
          assert(initialHealth.failingSince.isDefined, initialHealth.toString)
          assert(warnings.nonEmpty, "profile signing failure must emit a warning")
          assertEquals(recoveredAll.keySet, Set(Prod))
          assertEquals(recoveredHealth.lastError, None)
          assertEquals(recoveredHealth.failingSince, None)

          val failedCount = metrics
            .filter(_.getName == MetricNames.ClusterProfileFetch)
            .flatMap(_.getLongSumData.getPoints.asScala.toList)
            .filter(point =>
              Option(
                point.getAttributes
                  .get(io.opentelemetry.api.common.AttributeKey.stringKey(MetricNames.Attr.Outcome))
              ).contains("failed")
            )
            .map(_.getValue)
            .sum
          assert(failedCount >= 1L, s"expected failed fetch metric >= 1, got $failedCount")
      }
    }

    TestControl.executeEmbed(program)
  }

  test("childStreamSendSelfCancellationTriggersBackoffReconnectInsteadOfKillingSubscriptionLoop") {
    TestControl.executeEmbed(
      for {
        attempts <- Ref.of[IO, Int](0)
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        selfCancelingBackend =
          new sttp.client4.wrappers.DelegateBackend[IO, sttp.capabilities.fs2.Fs2Streams[IO]](
            fake.backend
          ) with sttp.client4.StreamBackend[IO, sttp.capabilities.fs2.Fs2Streams[IO]] {
            override def send[T](
                request: sttp.client4.GenericRequest[
                  T,
                  sttp.capabilities.fs2.Fs2Streams[IO] & sttp.capabilities.Effect[IO]
                ]
            ): IO[sttp.client4.Response[T]] =
              if request.uri.path.endsWith(List("stream")) then
                attempts.updateAndGet(_ + 1).flatMap { attempt =>
                  if attempt == 1 then IO.canceled *> fake.backend.send(request)
                  else fake.backend.send(request)
                }
              else fake.backend.send(request)
          }
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        outcome <- HttpClusterProfiles
          .resource[IO](
            BaseUri,
            selfCancelingBackend,
            kui.security.PrincipalCodec.inProcess[IO],
            kui.kernel.UserName.unsafe("kui-topic-service"),
            fastConfig,
            Telemetry.noop[IO],
            logger
          )
          .use { profiles =>
            for {
              // First attempt self-cancels; after reconnect backoff (~1s) the second attempt connects.
              _ <- IO.sleep(3.seconds)
              health <- profiles.health
              warnings <- logger.entries.map(_.filter(_.level == "warn"))
              totalAttempts <- attempts.get
            } yield (health, warnings, totalAttempts)
          }
      } yield {
        assertEquals(outcome._1.subscribed, true, "subscriptionLoop must stay alive and reconnect")
        assertEquals(outcome._2.size, 1, s"expected one disconnect warning, got ${outcome._2}")
        assertEquals(outcome._3, 2, "expected second stream open attempt after self-cancellation")
      }
    )
  }

  test("failingLoggerOnStreamDisconnectDoesNotKillSubscriptionLoop") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = None))
        failingLogger = new kui.testkit.fakes.FailingStructuredLogger[IO](
          new RuntimeException("log sink down")
        )
        healthAfterRecovery <- HttpClusterProfiles
          .resource[IO](
            BaseUri,
            fake.backend,
            kui.security.PrincipalCodec.inProcess[IO],
            kui.kernel.UserName.unsafe("kui-topic-service"),
            fastConfig,
            Telemetry.noop[IO],
            failingLogger
          )
          .use { profiles =>
            for {
              _ <- IO.sleep(2.seconds)
              _ <- fake.update(_.copy(events = silent))
              _ <- IO.sleep(5.seconds)
              health <- profiles.health
            } yield health
          }
      } yield assertEquals(
        healthAfterRecovery.subscribed,
        true,
        "subscriptionLoop must recover even when disconnect logging fails"
      )
    )
  }

  test("mismatchedProfileResponseIdIsRejectedWithoutMutatingEitherCluster") {
    TestControl.executeEmbed(
      for {
        send <- cats.effect.Deferred[IO, Unit]
        processed <- cats.effect.Deferred[IO, Unit]
        prodInitial = profile(Prod, 1L).copy(readOnly = false)
        stagingInitial = profile(Staging, 2L).copy(readOnly = false)
        spoofedProd = prodInitial.copy(
          version = 99L,
          readOnly = true,
          bootstrapServers = kui.kernel.cluster.BootstrapServers.unsafe("evil.example.com:9092")
        )
        spoofedResponse = IO.pure(
          sttp.client4.testing.ResponseStub.adjust(
            io.circe.syntax.EncoderOps(spoofedProd).asJson.noSpaces,
            StatusCode.Ok,
            List(sttp.model.Header("ETag", "\"99\""))
          )
        )
        bytes = changeBytes(Staging, 99L, ClusterChangeDto.Updated).getBytes("UTF-8").toList
        stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
          Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
        fake <- fake(Behaviour.of(prodInitial, stagingInitial).copy(events = Some(stream)))
        changes <- Ref.of[IO, List[ProfileChange]](Nil)
        result <- client(fake, fastConfig).use { (profiles, _) =>
          for {
            _ <- profiles.onChange(change => changes.update(_ :+ change))
            // Simulate a misrouted proxy or tampered response: refetching `staging` returns HTTP 200
            // carrying `prod-eu`'s id with flipped `readOnly` and poisoned bootstrapServers.
            _ <- fake.update(_.copy(profileOverride = Some(spoofedResponse)))
            _ <- send.complete(())
            _ <- processed.get
            _ <- IO.sleep(1.second)
            prodAfter <- profiles.get(Prod)
            stagingAfter <- profiles.get(Staging)
            healthAfter <- profiles.health
          } yield (prodAfter, stagingAfter, healthAfter)
        }
        seen <- changes.get
      } yield {
        val (prodAfter, stagingAfter, healthAfter) = result
        assertEquals(prodAfter.map(_.version), Some(1L), "prod version must not be overwritten")
        assertEquals(prodAfter.map(_.readOnly), Some(false), "prod readOnly flag must not be mutated")
        assertEquals(
          prodAfter.map(_.connection.bootstrapServers.value),
          Some("broker-1.example.com:9093"),
          "prod bootstrapServers must not be overwritten"
        )
        assertEquals(stagingAfter.map(_.version), Some(2L), "staging cached profile must stay intact")
        assertEquals(stagingAfter.map(_.readOnly), Some(false))
        assertEquals(seen, Nil, s"no ProfileChange must fire on mismatched id, got $seen")
        assert(
          healthAfter.lastError.exists {
            case kui.kernel.error.InfrastructureError.Unreachable(_, cause) =>
              cause.contains("did not match the requested cluster")
            case _ => false
          },
          s"expected mismatch error in health, got $healthAfter"
        )
      }
    )
  }

  test("http200WithMissingContentTypeIsRejectedLogsMissingAndPreservesBackoff") {
    TestControl.executeEmbed(
      for {
        fake <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(events = Some(Stream.empty), streamStatus = StatusCode.Ok, streamHeaders = Nil)
        )
        outcome <- client(fake, fastConfig).use { (profiles, logger) =>
          for {
            _ <- IO.sleep(10.minutes)
            healthDuringBad <- profiles.health
            warnings <- logger.entries.map(_.filter(_.level == "warn"))
            callsDuringBad <- fake.recorded
            _ <- fake.update(
              _.copy(
                events = silent,
                streamStatus = StatusCode.Ok,
                streamHeaders = List(sttp.model.Header("Content-Type", "text/event-stream; charset=utf-8"))
              )
            )
            _ <- IO.sleep(1.minute)
            healthAfterGood <- profiles.health
          } yield (healthDuringBad, warnings, callsDuringBad, healthAfterGood)
        }
      } yield {
        val healthDuringBad = outcome._1
        val warnings = outcome._2
        val callsDuringBad = outcome._3
        val healthAfterGood = outcome._4
        val streamCalls = callsDuringBad.count(_.path.endsWith("/stream"))
        assertEquals(healthDuringBad.subscribed, false, "HTTP 200 without Content-Type must not subscribe")
        assertEquals(warnings.size, 1, warnings.map(_.message).mkString("\n"))
        assert(
          warnings.head.context.get("reason").exists(_.contains("missing")),
          s"expected warning reason to mention missing content-type, got ${warnings.head}"
        )
        assert(streamCalls < 40, s"missing Content-Type reset backoff: $streamCalls attempts in 10 minutes")
        assertEquals(healthAfterGood.subscribed, true)
      }
    )
  }

  test("streamOpenSendsSseHeadersAndConnectionClose") {
    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = silent))
        calls <- client(fake, fastConfig).use { (_, _) =>
          IO.sleep(1.second) *> fake.recorded
        }
      } yield {
        val streamCalls = calls.filter(_.path.endsWith("/stream"))
        assert(streamCalls.nonEmpty, calls.toString)
        streamCalls.foreach { call =>
          assertEquals(
            call.headers.find(_.name.equalsIgnoreCase("Accept")).map(_.value),
            Some("text/event-stream"),
            call.headers.toString
          )
          assertEquals(
            call.headers.find(_.name.equalsIgnoreCase("Cache-Control")).map(_.value),
            Some("no-cache"),
            call.headers.toString
          )
          assertEquals(
            call.headers.find(_.name.equalsIgnoreCase("Connection")).map(_.value),
            Some("close"),
            call.headers.toString
          )
        }
      }
    )
  }

  test("unconditionalProfileFetchRejects304NotModifiedOnDiscoveryAndRemovalRevalidation") {
    val unexpected304 = IO.pure(
      sttp.client4.testing.ResponseStub.adjust(
        "",
        StatusCode.NotModified,
        List(sttp.model.Header("ETag", "\"1\""))
      )
    )

    TestControl.executeEmbed(
      for {
        // 1. Initial discovery omits If-None-Match; HTTP 304 must fail closed instead of succeeding.
        discoveryFake <- fake(
          Behaviour
            .of(profile(Prod, 1L))
            .copy(profileOverride = Some(unexpected304), events = silent)
        )
        discoveryOutcome <- client(discoveryFake, fastConfig).use { (profiles, _) =>
          (profiles.all, profiles.health, discoveryFake.recorded).tupled
        }

        // 2. Removal revalidation omits If-None-Match; HTTP 304 must fail closed and record health error.
        send <- cats.effect.Deferred[IO, Unit]
        processed <- cats.effect.Deferred[IO, Unit]
        bytes = changeBytes(Prod, 1L, ClusterChangeDto.Removed).getBytes("UTF-8").toList
        stream = Stream.eval(send.get).drain ++ Stream.emits(bytes).covary[IO] ++
          Stream.eval(processed.complete(())).drain ++ Stream.never[IO]
        revalidateFake <- ClusterClientFixture.fake(
          Behaviour.of(profile(Prod, 1L)).copy(events = Some(stream))
        )
        revalidateOutcome <- client(revalidateFake, fastConfig).use { (profiles, _) =>
          for {
            _ <- revalidateFake.update(_.copy(profileOverride = Some(unexpected304)))
            _ <- revalidateFake.reset
            _ <- send.complete(())
            _ <- processed.get
            _ <- IO.sleep(100.millis)
            current <- profiles.get(Prod)
            health <- profiles.health
            calls <- revalidateFake.recorded
          } yield (current, health, calls)
        }
      } yield {
        val expectedError = kui.kernel.error.InfrastructureError.Unreachable(
          "cluster",
          "received 304 Not Modified for an unconditional profile request"
        )

        assertEquals(discoveryOutcome._1, Map.empty[kui.kernel.ClusterId, ClusterProfile])
        assertEquals(discoveryOutcome._2.lastError, Some(expectedError))
        assert(discoveryOutcome._2.failingSince.isDefined, discoveryOutcome._2.toString)
        assertEquals(
          discoveryOutcome._3.filter(_.path.endsWith("/profile")).flatMap(_.ifNoneMatch),
          Nil
        )

        assertEquals(revalidateOutcome._1.map(_.version), Some(1L))
        assertEquals(revalidateOutcome._2.lastError, Some(expectedError))
        assert(revalidateOutcome._2.failingSince.isDefined, revalidateOutcome._2.toString)
        assertEquals(
          revalidateOutcome._3.filter(_.path.endsWith("/profile")).flatMap(_.ifNoneMatch),
          Nil
        )
      }
    )
  }

  test("earlyStreamTerminationOverLoopbackBlazeFreesSingleStreamingSlotForReconnect") {
    import java.net.InetSocketAddress
    import java.nio.charset.StandardCharsets
    import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
    import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

    import cats.effect.kernel.Resource
    import com.sun.net.httpserver.{HttpExchange, HttpServer}
    import io.circe.syntax.*
    import sttp.model.Uri

    import kui.config.{HttpTlsConfig, UrlPolicy}
    import kui.contracts.Section
    import kui.contracts.cluster.{ClusterRowDto, ClusterSecurityDto}
    import kui.http.sse.SseWire
    import kui.http.upstream.HttpTls

    val version = new AtomicInteger(1)
    val streamAttempts = new AtomicInteger(0)
    val firstHeaders = new AtomicReference[Map[String, String]](Map.empty)
    val stopped = new AtomicBoolean(false)
    val releaseSecondStream = new CountDownLatch(1)

    def writeJson(exchange: HttpExchange, body: String, etag: Option[String] = None): Unit = {
      val bytes = body.getBytes(StandardCharsets.UTF_8)
      exchange.getResponseHeaders.set("Content-Type", "application/json")
      etag.foreach(tag => exchange.getResponseHeaders.set("ETag", tag))
      exchange.sendResponseHeaders(200, bytes.length.toLong)
      val out = exchange.getResponseBody
      try out.write(bytes)
      finally out.close()
    }

    val loopbackServer: Resource[IO, Int] = Resource
      .make(IO.blocking {
        val executor = Executors.newCachedThreadPool()
        val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
        server.setExecutor(executor)
        val _ = server.createContext(
          "/internal/v1/clusters",
          exchange => {
            val path = exchange.getRequestURI.getPath
            if path.endsWith("/stream") then {
              val attempt = streamAttempts.incrementAndGet()
              if attempt == 1 then {
                val hdrs = Map(
                  "Accept" -> Option(exchange.getRequestHeaders.getFirst("Accept")).getOrElse(""),
                  "Cache-Control" -> Option(exchange.getRequestHeaders.getFirst("Cache-Control"))
                    .getOrElse(""),
                  "Connection" -> Option(exchange.getRequestHeaders.getFirst("Connection")).getOrElse("")
                )
                firstHeaders.set(hdrs)
                exchange.getResponseHeaders.set("Content-Type", "text/event-stream; charset=utf-8")
                exchange.sendResponseHeaders(200, 0L)
                val out = exchange.getResponseBody
                try {
                  out.write("data: ".getBytes(StandardCharsets.UTF_8))
                  val chunk = Array.fill[Byte](8192)('a'.toByte)
                  val targetBytes = SseWire.DefaultMaxFrameChars + 8192
                  var written = 0
                  while written < targetBytes && !stopped.get() do {
                    out.write(chunk)
                    out.flush()
                    written += chunk.length
                  }
                  // Keep writing until the client aborts early on FrameLimitExceeded and closes the socket.
                  while !stopped.get() do {
                    out.write(chunk)
                    out.flush()
                    Thread.sleep(10L)
                  }
                } catch {
                  case _: Exception => ()
                } finally
                  try out.close()
                  catch { case _: Exception => () }
              } else {
                version.set(2)
                exchange.getResponseHeaders.set("Content-Type", "text/event-stream; charset=utf-8")
                exchange.sendResponseHeaders(200, 0L)
                val out = exchange.getResponseBody
                try {
                  out.write(changeBytes(Prod, 2L).getBytes(StandardCharsets.UTF_8))
                  out.flush()
                  val _ = releaseSecondStream.await(10L, TimeUnit.SECONDS)
                } catch {
                  case _: Exception => ()
                } finally
                  try out.close()
                  catch { case _: Exception => () }
              }
            } else if path.endsWith("/profile") then {
              val current = profile(Prod, version.get().toLong)
              val etag = kui.cluster.contract.dto.ClusterProfileDto.etagOf(current.version)
              writeJson(exchange, current.asJson.noSpaces, Some(etag))
            } else {
              val current = profile(Prod, version.get().toLong)
              val row = ClusterRowDto(
                id = current.id,
                name = current.name,
                readOnly = current.readOnly,
                bootstrapServers = current.bootstrapServers.value,
                security = ClusterSecurityDto("SASL_SSL", Some("SCRAM-SHA-512"), false, false),
                summary = Section.NotConfigured
              )
              val listBody = io.circe.Json
                .obj("items" -> List(row).asJson, "generatedAt" -> At.asJson)
                .noSpaces
              writeJson(exchange, listBody)
            }
          }
        )
        server.start()
        (server, executor)
      }) { case (server, executor) =>
        IO.blocking {
          stopped.set(true)
          releaseSecondStream.countDown()
          server.stop(0)
          val _ = executor.shutdownNow()
        }
      }
      .map(_._1.getAddress.getPort)

    val loopbackConfig = ClusterProfilesConfig(
      pollInterval = 60.seconds,
      requestTimeout = 3.seconds,
      reconnectBackoff = 50.millis,
      maxReconnectBackoff = 200.millis
    )

    (for {
      port <- loopbackServer
      backend <- HttpTls.resource[IO](
        HttpTlsConfig.Default,
        UrlPolicy.Dev,
        HttpTls.Capacity(finite = 1, streaming = 1, queuedPerPool = 0)
      )
      logger <- Resource.eval(kui.testkit.fakes.FakeStructuredLogger[IO])
      profiles <- HttpClusterProfiles.resource[IO](
        Uri.unsafeParse(s"http://127.0.0.1:$port"),
        backend,
        kui.security.PrincipalCodec.inProcess[IO],
        kui.kernel.UserName.unsafe("kui-topic-service"),
        loopbackConfig,
        Telemetry.noop[IO],
        logger
      )
    } yield profiles).use { profiles =>
      def awaitUpdated(remaining: Int): IO[(Option[ClusterProfile], ProfileClientHealth)] =
        (profiles.get(Prod), profiles.health).tupled.flatMap { case (current, health) =>
          if current.exists(_.version == 2L) && health.subscribed then IO.pure((current, health))
          else if remaining <= 0 then IO.pure((current, health))
          else IO.sleep(50.millis) *> awaitUpdated(remaining - 1)
        }

      awaitUpdated(80).map { case (current, health) =>
        val headers = firstHeaders.get()
        assertEquals(headers.get("Accept"), Some("text/event-stream"), headers.toString)
        assertEquals(headers.get("Cache-Control"), Some("no-cache"), headers.toString)
        assertEquals(headers.get("Connection"), Some("close"), headers.toString)
        assert(
          streamAttempts.get() >= 2,
          s"expected reconnect after early termination, got ${streamAttempts.get()}"
        )
        assertEquals(current.map(_.version), Some(2L), "reconnected SSE stream must deliver v2 update")
        assertEquals(health.subscribed, true, s"expected subscribed=true after reconnect, got $health")
      }
    }
  }

  private def throwingLogger(failure: => Throwable): org.typelevel.log4cats.StructuredLogger[IO] =
    new org.typelevel.log4cats.StructuredLogger[IO] {
      private def boom: IO[Unit] = throw failure
      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

  private def failingCounterTelemetry(
      onFetchInc: => IO[Unit],
      onSubscribedAdd: => IO[Unit] = IO.unit,
      failMeterLookup: Boolean = false
  ): Telemetry[IO] =
    Telemetry.fromProviders(
      org.typelevel.otel4s.trace.TracerProvider.noop[IO],
      org.typelevel.otel4s.metrics.ClusterClientTestFailingMeter.provider(
        onCounterAdd = onFetchInc,
        onUpDownCounterAdd = onSubscribedAdd,
        failMeterLookup = failMeterLookup
      )
    )

  test("failingCounterAndFailingMeterNeverBlockStartupUpdates404EvictionOrSseStream") {
    val telemetryCases: List[(String, Telemetry[IO])] = List(
      "raising-counter" -> failingCounterTelemetry(
        onFetchInc = IO.raiseError(new RuntimeException("counter boom")),
        onSubscribedAdd = IO.raiseError(new RuntimeException("gauge boom"))
      ),
      "throwing-counter" -> failingCounterTelemetry(
        onFetchInc = throw new IllegalStateException("sync counter boom"),
        onSubscribedAdd = throw new IllegalStateException("sync gauge boom")
      ),
      "failing-meter-lookup" -> failingCounterTelemetry(
        onFetchInc = IO.unit,
        failMeterLookup = true
      )
    )

    telemetryCases.traverse_ { case (label, telemetry) =>
      TestControl.executeEmbed(
        for {
          triggerUpdate <- cats.effect.Deferred[IO, Unit]
          trigger404 <- cats.effect.Deferred[IO, Unit]
          stream =
            Stream.eval(triggerUpdate.get).drain ++
              Stream.emits(changeBytes(Prod, 2L).getBytes("UTF-8").toList).covary[IO] ++
              Stream.eval(trigger404.get).drain ++
              openStreamOf(changeBytes(Prod, 3L))
          fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = Some(stream)))
          changes <- Ref.of[IO, List[ProfileChange]](Nil)
          result <- client(fake, fastConfig, telemetry = telemetry).use { (profiles, _) =>
            for {
              initial <- profiles.get(Prod)
              _ <- profiles.onChange(change => changes.update(_ :+ change))
              _ <- fake.update(_.copy(profiles = Map(Prod -> profile(Prod, 2L))))
              _ <- triggerUpdate.complete(())
              _ <- IO.sleep(1.second)
              updated <- profiles.get(Prod)
              // Trigger 404 eviction via an updated event when the profile was deleted server-side.
              _ <- fake.update(_.copy(profiles = Map.empty))
              _ <- trigger404.complete(())
              _ <- IO.sleep(1.second)
              evicted <- profiles.get(Prod)
              health <- profiles.health
            } yield (initial, updated, evicted, health)
          }
          seen <- changes.get
        } yield {
          assertEquals(result._1.map(_.version), Some(1L), label)
          assertEquals(result._2.map(_.version), Some(2L), label)
          assertEquals(result._3, None, s"$label: 404 must evict deleted profile")
          assertEquals(result._4.subscribed, true, s"$label: SSE stream must remain subscribed")
          assertEquals(
            seen,
            List(ProfileChange.Updated(Prod, Some(1L), 2L), ProfileChange.Removed(Prod)),
            label
          )
        }
      )
    }
  }

  test("failingAndThrowingLoggerPreserveNotificationsHeartbeatsRemovalAndSigningErrors") {
    val loggers: List[(String, org.typelevel.log4cats.StructuredLogger[IO])] = List(
      "raising-logger" -> new kui.testkit.fakes.FailingStructuredLogger[IO](
        new RuntimeException("logger failed")
      ),
      "throwing-logger" -> throwingLogger(new IllegalStateException("logger threw synchronously"))
    )

    loggers.traverse_ { case (label, badLogger) =>
      TestControl.executeEmbed(
        for {
          sendEvents <- cats.effect.Deferred[IO, Unit]
          sendRemoval <- cats.effect.Deferred[IO, Unit]
          // Heartbeat / ignored SSE event followed by a real v2 update, then a removal event.
          heartbeat = "event: heartbeat\ndata: {}\n\n"
          stream =
            Stream.eval(sendEvents.get).drain ++
              Stream.emits((heartbeat + changeBytes(Prod, 2L)).getBytes("UTF-8").toList).covary[IO] ++
              Stream.eval(sendRemoval.get).drain ++
              openStreamOf(changeBytes(Prod, 3L, ClusterChangeDto.Removed))
          fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = Some(stream)))
          changes <- Ref.of[IO, List[ProfileChange]](Nil)
          result <- HttpClusterProfiles
            .resource[IO](
              BaseUri,
              fake.backend,
              kui.security.PrincipalCodec.inProcess[IO],
              kui.kernel.UserName.unsafe("kui-topic-service"),
              fastConfig,
              Telemetry.noop[IO],
              badLogger
            )
            .use { profiles =>
              for {
                _ <- profiles.onChange(change => changes.update(_ :+ change))
                _ <- fake.update(_.copy(profiles = Map(Prod -> profile(Prod, 2L))))
                _ <- sendEvents.complete(())
                _ <- IO.sleep(1.second)
                afterUpdate <- profiles.get(Prod)
                // List failure during removal revalidation keeps last known profile and keeps stream alive.
                _ <- fake.update(_.copy(listFails = true))
                _ <- sendRemoval.complete(())
                _ <- IO.sleep(1.second)
                afterFailedRevalidate <- profiles.get(Prod)
                health <- profiles.health
              } yield (afterUpdate, afterFailedRevalidate, health)
            }
          seen <- changes.get
        } yield {
          assertEquals(result._1.map(_.version), Some(2L), label)
          assertEquals(result._2.map(_.version), Some(2L), label)
          assertEquals(result._3.subscribed, true, s"$label: heartbeat/update/revalidate must not kill SSE")
          assertEquals(seen, List(ProfileChange.Updated(Prod, Some(1L), 2L)), label)
        }
      )
    }
  }

  test("signingFailureWithFailingLoggerStillDegradesCleanlyAtStartup") {
    val failingPrincipals = new kui.security.PrincipalCodec[IO] {
      def sign(claims: kui.security.PrincipalClaims): IO[kui.security.SignedPrincipal] =
        IO.raiseError(new RuntimeException("signing key unavailable"))
      def verify(
          token: kui.security.SignedPrincipal,
          expected: kui.kernel.ServiceId,
          request: kui.security.RequestDigest,
          now: java.time.Instant
      ) =
        kui.security.PrincipalCodec.inProcess[IO].verify(token, expected, request, now)
    }
    val badLogger = throwingLogger(new IllegalStateException("logger threw"))

    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)).copy(events = None))
        outcome <- HttpClusterProfiles
          .resource[IO](
            BaseUri,
            fake.backend,
            failingPrincipals,
            kui.kernel.UserName.unsafe("kui-topic-service"),
            fastConfig,
            Telemetry.noop[IO],
            badLogger
          )
          .use(profiles => (profiles.all, profiles.health).tupled)
      } yield {
        assertEquals(outcome._1, Map.empty[kui.kernel.ClusterId, ClusterProfile])
        assert(outcome._2.lastError.isDefined, outcome._2.toString)
      }
    )
  }

  test("synchronouslyThrowingOnChangeCallbackWithFailingLoggerDoesNotDropSiblingHandlersOrKillStream") {
    val badLogger = throwingLogger(new IllegalStateException("logger threw inside fire"))

    TestControl.executeEmbed(
      for {
        fake <- fake(Behaviour.of(profile(Prod, 1L)))
        good <- Ref.of[IO, List[ProfileChange]](Nil)
        health <- HttpClusterProfiles
          .resource[IO](
            BaseUri,
            fake.backend,
            kui.security.PrincipalCodec.inProcess[IO],
            kui.kernel.UserName.unsafe("kui-topic-service"),
            fastConfig,
            Telemetry.noop[IO],
            badLogger
          )
          .use { profiles =>
            for {
              _ <- profiles.onChange(_ => throw new IllegalStateException("sync handler boom"))
              _ <- profiles.onChange(change => good.update(_ :+ change))
              _ <- fake.update(current =>
                current.copy(
                  profiles = current.profiles.updated(Prod, profile(Prod, 2L)),
                  events = Some(openStreamOf(changeBytes(Prod, 2L)))
                )
              )
              _ <- IO.sleep(5.seconds)
              currentHealth <- profiles.health
            } yield currentHealth
          }
        seen <- good.get
      } yield {
        assertEquals(seen, List(ProfileChange.Updated(Prod, Some(1L), 2L)))
        assertEquals(health.subscribed, true)
      }
    )
  }
}

/** The backoff curve, on its own.
  *
  * It is a pure function so that it can be asserted as a property rather than observed through a client: the
  * thing that matters is the shape of the curve — it grows, it is capped, and it never reaches zero — and a
  * suite that inferred that from sleep times would be asserting the scheduler as well.
  */
final class ClusterProfilesConfigSuite extends ScalaCheckSuite {

  private val config = ClusterProfilesConfig(
    reconnectBackoff = 1.second,
    maxReconnectBackoff = 30.seconds
  )

  property("reconnectBackoffIsExponentialAndCapped") {
    forAll(Gen.chooseNum(1, 10000)) { (attempt: Int) =>
      val delay = config.backoffFor(attempt)
      assert(delay >= config.reconnectBackoff, s"attempt $attempt gave $delay")
      assert(delay <= config.maxReconnectBackoff, s"attempt $attempt gave $delay")
    }
  }

  property("theBackoffNeverDecreasesAsAttemptsMount") {
    forAll(Gen.chooseNum(1, 200)) { (attempt: Int) =>
      assert(config.backoffFor(attempt + 1) >= config.backoffFor(attempt), s"at attempt $attempt")
    }
  }

  test("theCurveIsTheOneAnOperatorWouldPredict") {
    assertEquals(
      (1 to 8).toList.map(config.backoffFor),
      List(1.second, 2.seconds, 4.seconds, 8.seconds, 16.seconds, 30.seconds, 30.seconds, 30.seconds)
    )
  }

  test("aVeryLateAttemptDoesNotOverflowIntoANegativeSleep") {
    // Doubling a `FiniteDuration` works in nanoseconds and overflows after about 63 steps. A negative
    // duration is not a long sleep, it is no sleep at all, so an overflow turns a backoff into a hot
    // loop against a service that is already struggling.
    assertEquals(config.backoffFor(Int.MaxValue), 30.seconds)
    assert(config.backoffFor(1000) > Duration.Zero)
  }
}
