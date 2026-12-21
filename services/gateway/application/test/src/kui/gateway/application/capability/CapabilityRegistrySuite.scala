package kui.gateway.application.capability

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.{
  DoubleGaugeBuilder,
  DoubleHistogramBuilder,
  LongCounterBuilder,
  LongUpDownCounter,
  LongUpDownCounterBuilder,
  Meter as JMeter,
  MeterBuilder as JMeterBuilder,
  MeterProvider as JMeterProvider
}
import io.opentelemetry.api.trace.TracerProvider as JTracerProvider
import io.opentelemetry.context.Context
import io.opentelemetry.context.propagation.ContextPropagators
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.oteljava.OtelJava

import kui.contracts.capability.{CapabilityChange, CapabilityKey, CapabilityState, ReasonCode}
import kui.kernel.ServiceId
import kui.observability.Telemetry
import kui.testkit.fakes.FakeStructuredLogger

/** That the registry's concurrency behaves, given that the fold already decides correctly.
  *
  * Everything here is about timing, ordering and isolation, and all of it runs on `TestControl`'s virtual
  * clock: a suite that asserts a ten-second debounce by sleeping for ten seconds is both slow and flaky, and
  * the flakiness lands on the one component that must never be flaky.
  */
final class CapabilityRegistrySuite extends CatsEffectSuite {

  private val cluster: CapabilityKey = CapabilityKey(ServiceId.unsafe("cluster"), None)
  private val topic: CapabilityKey = CapabilityKey(ServiceId.unsafe("topic"), None)

  private val outage: CapabilityState =
    CapabilityState.Unavailable(ReasonCode.UpstreamUnavailable, "refused", Instant.EPOCH)

  private def registry(config: RegistryConfig = RegistryConfig.Default) =
    for {
      logger <- fs2.Stream
        .resource(cats.effect.kernel.Resource.eval(FakeStructuredLogger[IO]))
        .compile
        .lastOrError
      resource = CapabilityRegistry.resource[IO](config, Telemetry.noop[IO], logger)
    } yield (resource, logger)

  test("publishesOneChangePerTransitionAndNoneForRepeatedIdenticalReports") {
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
          reader <- registry.changes.evalMap(change => seen.update(_ :+ change)).compile.drain.start
          _ <- IO.sleep(1.second)
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- IO.sleep(1.second)
          changes <- seen.get
          _ <- reader.cancel
        } yield changes.toList
      }
    }

    TestControl.executeEmbed(program).map { changes =>
      assertEquals(changes.size, 1, s"a steady state must publish nothing: $changes")
      assertEquals(changes.head.previous, None)
      assertEquals(changes.head.entry.state, CapabilityState.Available)
    }
  }

  test("availableToUnavailableIsDebouncedButRecoveryIsImmediate") {
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- registry.report(cluster, outage)
          // One second in, the outage has not been published: a single dropped poll is not an outage.
          _ <- IO.sleep(1.second)
          duringDebounce <- registry.state(cluster)
          // Past the debounce window it is.
          _ <- IO.sleep(10.seconds)
          afterDebounce <- registry.state(cluster)
          // Recovery is not debounced at all: someone is watching a fallback panel waiting for it.
          _ <- registry.report(cluster, CapabilityState.Available)
          recovered <- registry.state(cluster)
        } yield (duringDebounce, afterDebounce, recovered)
      }
    }

    TestControl.executeEmbed(program).map { (during, after, recovered) =>
      assertEquals(during, CapabilityState.Available)
      assertEquals(after, outage)
      assertEquals(recovered, CapabilityState.Available)
    }
  }

  test("aFlapThatRecoversInsideTheWindowIsNeverPublished") {
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- registry.report(cluster, outage)
          _ <- IO.sleep(2.seconds)
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- IO.sleep(30.seconds)
          state <- registry.state(cluster)
        } yield state
      }
    }

    // The whole point of the asymmetry: the sidebar does not strobe.
    TestControl.executeEmbed(program).assertEquals(CapabilityState.Available)
  }

  test("anOutageReportedRepeatedlyDuringTheWindowIsStillPublished") {
    // The failure this exists for: a service that is down answers every proxied request with a
    // transport error, so the outage is reported many times a second, and each report carries a freshly
    // stamped `since` because the committed state is still `Available`. The debounce used to compare the
    // pending entry against the exact value its timer was scheduled with, so every one of those reports
    // both failed the comparison and deleted the pending entry -- and the sidebar stayed green forever
    // for a service returning nothing but errors.
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
          reader <- registry.changes.evalMap(change => seen.update(_ :+ change)).compile.drain.start
          _ <- IO.sleep(1.second)
          _ <- registry.report(cluster, CapabilityState.Available)
          // One report every 250ms for the whole ten-second debounce window, each carrying its own
          // freshly stamped `since`, exactly as `CapabilitySignals` produces them while the committed
          // state is still `Available`.
          _ <- (1 to 40).toList.traverse_ { n =>
            registry.report(
              cluster,
              CapabilityState.Unavailable(
                ReasonCode.UpstreamUnavailable,
                "refused",
                Instant.EPOCH.plusMillis(n.toLong * 250L)
              )
            ) *> IO.sleep(250.milliseconds)
          }
          // A moment past the last report, so the debounce timer scheduled by the first of them has
          // certainly fired rather than racing the end of the program.
          _ <- IO.sleep(2.seconds)
          changes <- seen.get
          _ <- reader.cancel
        } yield changes.toList
      }
    }

    TestControl.executeEmbed(program).map { changes =>
      val outages = changes
        .collect { case CapabilityChange(entry, _) =>
          entry.state
        }
        .collect { case unavailable @ CapabilityState.Unavailable(_, _, _) => unavailable }

      outages.headOption match {
        case None => fail(s"the outage was never published: $changes")
        case Some(CapabilityState.Unavailable(reason, _, since)) =>
          assertEquals(reason, ReasonCode.UpstreamUnavailable)
          // `since` is stamped once, on entry to the pending outage, and not restamped by the reports
          // that followed it inside the window.
          assertEquals(since, Instant.EPOCH.plusMillis(250L))
      }
    }
  }

  test("aRepeatedlyReportedOutageSchedulesOneDebounceTimerNotOnePerReport") {
    // Each report used to supervise its own ten-second fiber, so a service failing on every request
    // accumulated fibres for as long as it stayed down. One pending outage is one timer.
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
          reader <- registry.changes.evalMap(change => seen.update(_ :+ change)).compile.drain.start
          _ <- IO.sleep(1.second)
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- (1 to 5).toList.traverse_ { n =>
            registry.report(
              cluster,
              CapabilityState.Unavailable(ReasonCode.UpstreamUnavailable, s"refused $n", Instant.EPOCH)
            ) *> IO.sleep(100.milliseconds)
          }
          _ <- IO.sleep(30.seconds)
          changes <- seen.get
          _ <- reader.cancel
        } yield changes.toList
      }
    }

    TestControl.executeEmbed(program).map { changes =>
      val outages = changes.count(_.entry.state match {
        case CapabilityState.Unavailable(_, _, _) => true
        case _ => false
      })
      assertEquals(outages, 1, s"one pending outage must publish exactly once: $changes")
    }
  }

  test("aSlowSubscriberDoesNotBlockTheRegistry") {
    val config = RegistryConfig.Default.copy(subscriberQueueSize = 2)

    val program = registry(config).flatMap { (resource, logger) =>
      resource.use { registry =>
        for {
          seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
          // A subscriber that takes a whole day over its first event -- a laptop that was suspended
          // with a tab open. `IO.never` would be more literal and would deadlock the virtual clock,
          // which has nothing to advance to; a day is longer than the rest of this test by any measure.
          stalled <- registry.changes.evalMap(_ => IO.sleep(1.day)).compile.drain.start
          // And one that keeps up.
          reader <- registry.changes.evalMap(change => seen.update(_ :+ change)).compile.drain.start
          _ <- IO.sleep(1.second)
          // Far more changes than the stalled subscriber's mailbox can hold.
          _ <- (1 to 20).toList.traverse_ { n =>
            // A millisecond of virtual time between reports, so the *healthy* subscriber gets a chance
            // to drain its two-slot mailbox. Without it this would be asserting that a two-slot queue
            // can hold twenty events, which is a statement about the fixture rather than the registry.
            registry.report(
              CapabilityKey(ServiceId.unsafe(s"service-$n"), None),
              CapabilityState.Available
            ) *> IO.sleep(1.millisecond)
          }
          _ <- IO.sleep(1.second)
          healthy <- seen.get
          warnings <- logger.entries.map(_.count(_.level == "warn"))
          snapshot <- registry.snapshot
          _ <- stalled.cancel
          _ <- reader.cancel
        } yield (healthy.size, warnings, snapshot.size)
      }
    }

    TestControl.executeEmbed(program).map { (healthy, warnings, snapshot) =>
      // `report` completed twenty times despite the stalled subscriber, the healthy subscriber saw
      // everything, and the drops were logged rather than swallowed.
      assertEquals(snapshot, 20)
      assertEquals(healthy, 20)
      assert(warnings > 0, "dropping a slow subscriber's events must be logged")
    }
  }

  test("aBackloggedSubscriberStillLearnsTheLatestStateOfEveryKey") {
    // The mailbox used to make room by dropping its oldest event, justified by the subscriber
    // "resynchronising from the next snapshot". There is no next snapshot on this stream: a client gets one
    // on connect and deltas forever after, patching one key at a time. So an outage that happened to be the
    // oldest queued event was lost for good, while later events for a chattier key survived, and that
    // browser showed the wrong state for the quiet key with the stream still healthy.
    val config = RegistryConfig.Default.copy(subscriberQueueSize = 2, debounce = 1.millisecond)

    val program = registry(config).flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
          // A subscriber that takes a second over every event it reads -- a tab in the background. It is
          // subscribed from the start, so nothing is missed for want of a subscription; it simply cannot
          // keep up with the reports below, and its mailbox holds two.
          reader <- registry.changes
            .evalMap(change => seen.update(_ :+ change) *> IO.sleep(1.second))
            .compile
            .drain
            .start
          _ <- IO.sleep(1.second)
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- registry.report(cluster, outage)
          // The chatty key fills the mailbox several times over while the quiet key's outage waits in it.
          _ <- (1 to 10).toList.traverse_ { n =>
            registry.report(
              topic,
              if n % 2 == 0 then CapabilityState.Available else CapabilityState.NotConfigured
            ) *> IO.sleep(1.millisecond)
          }
          _ <- IO.sleep(60.seconds)
          received <- seen.get
          _ <- reader.cancel
        } yield received.toList
      }
    }

    TestControl.executeEmbed(program).map { received =>
      val latest = received.foldLeft(Map.empty[CapabilityKey, CapabilityState])((acc, change) =>
        acc.updated(change.entry.key, change.entry.state)
      )
      assertEquals(
        latest.get(cluster),
        Some(outage),
        s"the quiet key's outage never reached the subscriber: $received"
      )
    }
  }

  test("disconnectingOneSubscriberDoesNotAffectAnother") {
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
          leaving <- registry.changes.compile.drain.start
          staying <- registry.changes.evalMap(change => seen.update(_ :+ change)).compile.drain.start
          _ <- IO.sleep(1.second)
          _ <- leaving.cancel
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- registry.report(topic, CapabilityState.Available)
          _ <- IO.sleep(1.second)
          changes <- seen.get
          _ <- staying.cancel
        } yield changes.size
      }
    }

    TestControl.executeEmbed(program).assertEquals(2)
  }

  test("twoSubscribersBothReceiveEveryChange") {
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          first <- Ref.of[IO, Int](0)
          second <- Ref.of[IO, Int](0)
          a <- registry.changes.evalMap(_ => first.update(_ + 1)).compile.drain.start
          b <- registry.changes.evalMap(_ => second.update(_ + 1)).compile.drain.start
          _ <- IO.sleep(1.second)
          _ <- registry.report(cluster, CapabilityState.Available)
          _ <- registry.report(topic, CapabilityState.Available)
          _ <- IO.sleep(1.second)
          counts <- (first.get, second.get).tupled
          _ <- a.cancel *> b.cancel
        } yield counts
      }
    }

    TestControl.executeEmbed(program).assertEquals((2, 2))
  }

  test("probeNowReturnsAfterTheStateIsRecomputed") {
    val program = registry().flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          // Standing in for GW-004's poller: the trigger polls and reports before it returns, which is
          // what makes the UI's "Retry now" button honest rather than decorative.
          _ <- registry.attachProbe(service =>
            registry.report(CapabilityKey(service, None), CapabilityState.Available)
          )
          _ <- registry.probeNow(ServiceId.unsafe("cluster"))
          state <- registry.state(cluster)
        } yield state
      }
    }

    TestControl.executeEmbed(program).assertEquals(CapabilityState.Available)
  }

  test("probeNowIsANoOpBeforeAPollerIsAttached") {
    // A deployment with no poller at all must not make the retry button throw.
    val program = registry().flatMap { (resource, _) =>
      resource.use(_.probeNow(ServiceId.unsafe("cluster")).attempt)
    }
    TestControl.executeEmbed(program).map(result => assert(result.isRight, s"probeNow failed: $result"))
  }

  test("snapshotIsConsistentWithTheDeltasASubscriberReceived") {
    // The invariant the SSE contract rests on (ADR-032): a client is sent a snapshot on connect and
    // deltas afterwards, so replaying the deltas onto the snapshot it started from has to reproduce the
    // registry exactly. If it does not, a browser's sidebar drifts from reality and nothing tells it.
    val services = (1 to 8).map(n => CapabilityKey(ServiceId.unsafe(s"service-$n"), None)).toList
    val statuses = List(CapabilityState.Available, CapabilityState.NotConfigured, outage)

    // Indexed by the service's position, not by `key.service.value.length` -- every id is nine
    // characters long, so that indexed every service identically and the eight of them moved through
    // the states in lockstep. A registry that published a delta under the wrong key was invisible,
    // because at every instant all eight keys held the same value.
    val reports = for {
      round <- (1 to 4).toList
      key <- services
    } yield (key, statuses((round + services.indexOf(key)) % statuses.size))

    val program = registry(RegistryConfig.Default.copy(debounce = 1.millisecond)).flatMap { (resource, _) =>
      resource.use { registry =>
        for {
          seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
          initial <- registry.snapshot
          reader <- registry.changes.evalMap(change => seen.update(_ :+ change)).compile.drain.start
          _ <- IO.sleep(1.second)
          _ <- reports.traverse_((key, state) => registry.report(key, state) *> IO.sleep(10.milliseconds))
          _ <- IO.sleep(1.second)
          deltas <- seen.get
          snapshot <- registry.snapshot
          _ <- reader.cancel
        } yield (initial, deltas.toList, snapshot)
      }
    }

    TestControl.executeEmbed(program).map { (initial, deltas, snapshot) =>
      val replayed =
        deltas.foldLeft(initial)((acc, change) => acc.updated(change.entry.key, change.entry.state))
      assertEquals(replayed, snapshot)
    }
  }

  test("subscriberLimitRefusesExcessConcurrentSubscribersAndReleasesSlotsOnDisconnect") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      outcome <- CapabilityRegistry
        .resource[IO](RegistryConfig.Default, Telemetry.noop[IO], logger, maxSubscribers = 2)
        .use { registry =>
          for {
            sub1 <- registry.subscribe.allocated
            sub2 <- registry.subscribe.allocated
            rejected <- registry.subscribe.use(_ => IO.unit).attempt
            // Release the first subscriber; its slot must immediately become available again.
            _ <- sub1._2
            admitted <- registry.subscribe.use(_ => IO.pure("ok")).attempt
            _ <- sub2._2
            warnings <- logger.entries.map(_.filter(_.level == "warn"))
          } yield (rejected, admitted, warnings)
        }
    } yield outcome

    TestControl.executeEmbed(program).map { case (rejected, admitted, warnings) =>
      assertEquals(rejected, Left(CapabilityRegistry.SubscriberLimitExceeded(2)))
      assertEquals(admitted, Right("ok"))
      assertEquals(warnings.size, 1, warnings.toString)
      assertEquals(warnings.head.context.get("maxSubscribers"), Some("2"))
    }
  }

  test(
    "canceling report during commit finishes atomically, delivers SSE, and leaves waiting callers cancelable"
  ) {
    val program = for {
      delegate <- FakeStructuredLogger[IO]
      inCommitLog <- Deferred[IO, Unit]
      releaseCommitLog <- Deferred[IO, Unit]
      pausedOnce <- Ref.of[IO, Boolean](false)
      gatingLogger = new StructuredLogger[IO] {
        def trace(message: => String): IO[Unit] = delegate.trace(message)
        def debug(message: => String): IO[Unit] = delegate.debug(message)
        def info(message: => String): IO[Unit] = delegate.info(message)
        def warn(message: => String): IO[Unit] = delegate.warn(message)
        def error(message: => String): IO[Unit] = delegate.error(message)
        def trace(t: Throwable)(message: => String): IO[Unit] = delegate.trace(t)(message)
        def debug(t: Throwable)(message: => String): IO[Unit] = delegate.debug(t)(message)
        def info(t: Throwable)(message: => String): IO[Unit] = delegate.info(t)(message)
        def warn(t: Throwable)(message: => String): IO[Unit] = delegate.warn(t)(message)
        def error(t: Throwable)(message: => String): IO[Unit] = delegate.error(t)(message)
        def trace(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.trace(ctx)(message)
        def debug(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.debug(ctx)(message)
        def info(ctx: Map[String, String])(message: => String): IO[Unit] =
          pausedOnce.getAndSet(true).flatMap {
            case false => inCommitLog.complete(()) *> releaseCommitLog.get *> delegate.info(ctx)(message)
            case true => delegate.info(ctx)(message)
          }
        def warn(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.warn(ctx)(message)
        def error(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.error(ctx)(message)
        def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.trace(ctx, t)(message)
        def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.debug(ctx, t)(message)
        def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.info(ctx, t)(message)
        def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.warn(ctx, t)(message)
        def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.error(ctx, t)(message)
      }
      outcome <- CapabilityRegistry
        .resource[IO](RegistryConfig.Default, Telemetry.noop[IO], gatingLogger)
        .use { registry =>
          registry.subscribe.use { stream =>
            for {
              seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
              reader <- stream.evalMap(change => seen.update(_ :+ change)).compile.drain.start
              // Start a commit that pauses inside `log(...)`; while locked, a waiter must stay cancelable.
              committing <- registry.report(cluster, CapabilityState.Available).start
              _ <- inCommitLog.get
              waiter <- registry.report(topic, CapabilityState.Available).start
              _ <- IO.sleep(10.millis)
              _ <- waiter.cancel.timeout(1.second)
              // Cancel the committing fiber mid-commit, then release the log gate.
              cancelCommit <- committing.cancel.start
              _ <- IO.sleep(10.millis)
              _ <- releaseCommitLog.complete(())
              _ <- cancelCommit.joinWithNever
              _ <- IO.sleep(10.millis)
              committedState <- registry.state(cluster)
              waiterState <- registry.state(topic)
              changes <- seen.get
              _ <- reader.cancel
            } yield (committedState, waiterState, changes.toList)
          }
        }
    } yield outcome

    TestControl.executeEmbed(program).map { case (committedState, waiterState, changes) =>
      assertEquals(committedState, CapabilityState.Available)
      assertEquals(waiterState, CapabilityState.NotConfigured)
      assertEquals(changes.map(_.entry.key), List(cluster))
      assertEquals(changes.map(_.entry.state), List(CapabilityState.Available))
    }
  }

  test("best-effort gauge and logger failures inside commit never prevent SSE publication") {
    val noop = OpenTelemetry.noop()
    val failingCounter = new LongUpDownCounter {
      def add(value: Long): Unit = throw new RuntimeException("gauge failed")
      def add(value: Long, attributes: Attributes): Unit = throw new RuntimeException("gauge failed")
      def add(value: Long, attributes: Attributes, context: Context): Unit =
        throw new RuntimeException("gauge failed")
    }
    val failingMeter = new JMeter {
      private val delegate = noop.getMeter("kui.gateway.capability")
      def counterBuilder(name: String): LongCounterBuilder = delegate.counterBuilder(name)
      def upDownCounterBuilder(name: String): LongUpDownCounterBuilder =
        new LongUpDownCounterBuilder {
          def ofDoubles(): io.opentelemetry.api.metrics.DoubleUpDownCounterBuilder =
            delegate.upDownCounterBuilder(name).ofDoubles()
          def setDescription(description: String): LongUpDownCounterBuilder = this
          def setUnit(unit: String): LongUpDownCounterBuilder = this
          def build(): LongUpDownCounter = failingCounter
          def buildWithCallback(
              callback: java.util.function.Consumer[io.opentelemetry.api.metrics.ObservableLongMeasurement]
          ): io.opentelemetry.api.metrics.ObservableLongUpDownCounter =
            delegate.upDownCounterBuilder(name).buildWithCallback(callback)
          override def buildObserver(): io.opentelemetry.api.metrics.ObservableLongMeasurement =
            delegate.upDownCounterBuilder(name).buildObserver()
        }
      def histogramBuilder(name: String): DoubleHistogramBuilder = delegate.histogramBuilder(name)
      def gaugeBuilder(name: String): DoubleGaugeBuilder = delegate.gaugeBuilder(name)
    }
    val jOtel = new OpenTelemetry {
      def getTracerProvider: JTracerProvider = noop.getTracerProvider
      def getPropagators: ContextPropagators = noop.getPropagators
      override def getMeterProvider: JMeterProvider = new JMeterProvider {
        def meterBuilder(instrumentationScopeName: String): JMeterBuilder =
          new JMeterBuilder {
            def setSchemaUrl(schemaUrl: String): JMeterBuilder = this
            def setInstrumentationVersion(instrumentationScopeVersion: String): JMeterBuilder = this
            def build(): JMeter = failingMeter
          }
      }
    }

    val program = for {
      otel <- OtelJava.fromJOpenTelemetry[IO](jOtel)
      failingTelemetry = Telemetry.fromProviders(otel.tracerProvider, otel.meterProvider)
      delegate <- FakeStructuredLogger[IO]
      failingLogger = new StructuredLogger[IO] {
        def trace(message: => String): IO[Unit] = delegate.trace(message)
        def debug(message: => String): IO[Unit] = delegate.debug(message)
        def info(message: => String): IO[Unit] = delegate.info(message)
        def warn(message: => String): IO[Unit] = delegate.warn(message)
        def error(message: => String): IO[Unit] = delegate.error(message)
        def trace(t: Throwable)(message: => String): IO[Unit] = delegate.trace(t)(message)
        def debug(t: Throwable)(message: => String): IO[Unit] = delegate.debug(t)(message)
        def info(t: Throwable)(message: => String): IO[Unit] = delegate.info(t)(message)
        def warn(t: Throwable)(message: => String): IO[Unit] = delegate.warn(t)(message)
        def error(t: Throwable)(message: => String): IO[Unit] = delegate.error(t)(message)
        def trace(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.trace(ctx)(message)
        def debug(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.debug(ctx)(message)
        def info(ctx: Map[String, String])(message: => String): IO[Unit] =
          IO.raiseError(new RuntimeException("logger failed"))
        def warn(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.warn(ctx)(message)
        def error(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.error(ctx)(message)
        def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.trace(ctx, t)(message)
        def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.debug(ctx, t)(message)
        def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.info(ctx, t)(message)
        def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.warn(ctx, t)(message)
        def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.error(ctx, t)(message)
      }
      outcome <- CapabilityRegistry
        .resource[IO](RegistryConfig.Default, failingTelemetry, failingLogger)
        .use { registry =>
          registry.subscribe.use { stream =>
            for {
              seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
              reader <- stream.evalMap(change => seen.update(_ :+ change)).compile.drain.start
              _ <- registry.report(cluster, CapabilityState.Available)
              _ <- IO.sleep(10.millis)
              state <- registry.state(cluster)
              changes <- seen.get
              _ <- reader.cancel
            } yield (state, changes.toList)
          }
        }
    } yield outcome

    TestControl.executeEmbed(program).map { case (state, changes) =>
      assertEquals(state, CapabilityState.Available)
      assertEquals(changes.map(_.entry.state), List(CapabilityState.Available))
    }
  }

  test("overflow across multiple backlogged subscribers logs at most one aggregated warning per transition") {
    val config = RegistryConfig.Default.copy(subscriberQueueSize = 1)

    val program = registry(config).flatMap { (resource, logger) =>
      resource.use { reg =>
        for {
          // Five stalled subscribers that never drain their 1-slot mailboxes.
          stalled <- List.fill(5)(reg.changes.evalMap(_ => IO.sleep(1.day)).compile.drain.start).sequence
          _ <- IO.sleep(1.second)
          // First key fills every mailbox (0 drops).
          _ <- reg.report(CapabilityKey(ServiceId.unsafe("svc-1"), None), CapabilityState.Available)
          // Second distinct key overflows all 5 mailboxes (1 drop per subscriber = 5 total drops),
          // but must emit only ONE aggregated warning line for this transition.
          _ <- reg.report(CapabilityKey(ServiceId.unsafe("svc-2"), None), CapabilityState.Available)
          warnings <- logger.entries.map(_.filter(_.level == "warn"))
          _ <- stalled.traverse_(_.cancel)
        } yield warnings
      }
    }

    TestControl.executeEmbed(program).map { warnings =>
      assertEquals(warnings.size, 1, s"expected 1 aggregated drop warning, got $warnings")
      assertEquals(warnings.head.context.get("dropped"), Some("5"))
      assertEquals(warnings.head.context.get("affectedSubscribers"), Some("5"))
    }
  }

  test("closing a backlogged subscriber terminates cleanly without spurious drop warnings") {
    val config = RegistryConfig.Default.copy(subscriberQueueSize = 1)

    val program = registry(config).flatMap { (resource, logger) =>
      resource.use { reg =>
        for {
          allocated <- reg.subscribe.allocated
          stream = allocated._1
          release = allocated._2
          // Fill the 1-slot mailbox without reading.
          _ <- reg.report(cluster, CapabilityState.Available)
          // Release (close) the backlogged subscriber; must not block or warn.
          _ <- release
          // Subsequent reports must not warn about the closed subscriber.
          _ <- reg.report(topic, CapabilityState.Available)
          remaining <- stream.compile.toList
          warnings <- logger.entries.map(_.filter(_.level == "warn"))
        } yield (remaining, warnings)
      }
    }

    TestControl.executeEmbed(program).map { case (remaining, warnings) =>
      assertEquals(remaining.map(_.entry.key), List(cluster))
      assertEquals(warnings, Nil)
    }
  }

  test("stale debounce timer from recovered outage never prematurely publishes a subsequent outage") {
    val outage1 =
      CapabilityState.Unavailable(ReasonCode.UpstreamUnavailable, "first blip", Instant.EPOCH)
    val outage2 =
      CapabilityState.Unavailable(ReasonCode.UpstreamTimeout, "second blip", Instant.EPOCH.plusSeconds(10))

    val program = registry(RegistryConfig.Default.copy(debounce = 10.seconds)).flatMap { (resource, _) =>
      resource.use { reg =>
        for {
          _ <- reg.report(cluster, CapabilityState.Available)
          // T=0: Outage #1 starts Timer #1 (would expire at T=10s).
          _ <- reg.report(cluster, outage1)
          // T=8s: Service recovers inside the debounce window -> clears pending & cancels Timer #1.
          _ <- IO.sleep(8.seconds)
          _ <- reg.report(cluster, CapabilityState.Available)
          // T=9.5s: Outage #2 begins; its full 10s debounce window expires at T=19.5s.
          _ <- IO.sleep(1500.millis)
          _ <- reg.report(cluster, outage2)
          // T=11s (past stale Timer #1 at T=10s, well before Timer #2 at T=19.5s): must stay Available.
          _ <- IO.sleep(1500.millis)
          at11s <- reg.state(cluster)
          // T=19s: still inside Outage #2's debounce window -> must stay Available.
          _ <- IO.sleep(8.seconds)
          at19s <- reg.state(cluster)
          // T=20s (past Timer #2 at T=19.5s): Outage #2 must now be published.
          _ <- IO.sleep(1.second)
          at20s <- reg.state(cluster)
        } yield (at11s, at19s, at20s)
      }
    }

    TestControl.executeEmbed(program).map { case (at11s, at19s, at20s) =>
      assertEquals(
        at11s,
        CapabilityState.Available,
        "stale Timer #1 prematurely published Outage #2 after only 1.5s"
      )
      assertEquals(at19s, CapabilityState.Available)
      assertEquals(at20s, outage2)
    }
  }

  test(
    "releasing CapabilityRegistry closes active subscribers, terminates post-release subscribe, and keeps report total"
  ) {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      allocated <- CapabilityRegistry
        .resource[IO](RegistryConfig.Default.copy(debounce = 10.seconds), Telemetry.noop[IO], logger)
        .allocated
      reg = allocated._1
      releaseRegistry = allocated._2

      // Start an active subscriber blocked waiting for changes and report an initial state.
      subAllocated <- reg.subscribe.allocated
      stream = subAllocated._1
      releaseSub = subAllocated._2
      reader <- stream.compile.toList.start
      _ <- IO.sleep(10.millis)
      _ <- reg.report(cluster, CapabilityState.Available)
      // Start a pending debounced outage so shutdown also has a pending timer to cancel.
      _ <- reg.report(cluster, outage)
      _ <- IO.sleep(10.millis)

      // Release the registry while the subscriber is still parked in `take`.
      _ <- releaseRegistry

      // The active subscriber must observe EOF cleanly instead of hanging forever.
      received <- reader.joinWithNever.timeout(1.second)
      _ <- releaseSub

      // Post-release `report` (including Available -> Unavailable that would call `supervisor.supervise`)
      // must remain total and never raise IllegalStateException.
      postReportAvailable <- reg.report(topic, CapabilityState.Available).attempt
      postReportOutage <- reg.report(topic, outage).attempt

      // Post-release `subscribe` must immediately observe empty EOF without hanging.
      postSub <- reg.subscribe.use(_.compile.toList).timeout(1.second)
    } yield (received, postReportAvailable, postReportOutage, postSub)

    TestControl.executeEmbed(program).map { case (received, postReportAvailable, postReportOutage, postSub) =>
      assertEquals(received.map(_.entry.key), List(cluster))
      assertEquals(received.map(_.entry.state), List(CapabilityState.Available))
      assertEquals(postReportAvailable, Right(()))
      assertEquals(postReportOutage, Right(()))
      assertEquals(postSub, Nil)
    }
  }

  test("failing or synchronously throwing warn logger never replaces SubscriberLimitExceeded") {
    def loggerOf(onWarn: () => IO[Unit]): StructuredLogger[IO] =
      new StructuredLogger[IO] {
        def trace(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = onWarn()
        def error(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = onWarn()
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String])(message: => String): IO[Unit] = onWarn()
        def error(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = onWarn()
        def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
      }

    val asyncFailing = loggerOf(() => IO.raiseError(new RuntimeException("warn logger F-failed")))
    val syncThrowing = loggerOf(() => throw new IllegalStateException("warn logger sync threw"))

    val program = List(asyncFailing, syncThrowing).traverse { logger =>
      CapabilityRegistry
        .resource[IO](RegistryConfig.Default, Telemetry.noop[IO], logger, maxSubscribers = 1)
        .use { reg =>
          reg.subscribe.use(_ => reg.subscribe.use(_ => IO.unit).attempt)
        }
    }

    TestControl.executeEmbed(program).map { results =>
      results.foreach(result => assertEquals(result, Left(CapabilityRegistry.SubscriberLimitExceeded(1))))
    }
  }

  test("report propagates display-name updates without state change and without mutating state gauge") {
    val noop = OpenTelemetry.noop()
    val gaugeCalls = new java.util.concurrent.atomic.AtomicInteger(0)
    val countingCounter = new LongUpDownCounter {
      def add(value: Long): Unit = { val _ = gaugeCalls.incrementAndGet() }
      def add(value: Long, attributes: Attributes): Unit = { val _ = gaugeCalls.incrementAndGet() }
      def add(value: Long, attributes: Attributes, context: Context): Unit = {
        val _ = gaugeCalls.incrementAndGet()
      }
    }
    val countingMeter = new JMeter {
      private val delegate = noop.getMeter("kui.gateway.capability")
      def counterBuilder(name: String): LongCounterBuilder = delegate.counterBuilder(name)
      def upDownCounterBuilder(name: String): LongUpDownCounterBuilder =
        new LongUpDownCounterBuilder {
          def ofDoubles(): io.opentelemetry.api.metrics.DoubleUpDownCounterBuilder =
            delegate.upDownCounterBuilder(name).ofDoubles()
          def setDescription(description: String): LongUpDownCounterBuilder = this
          def setUnit(unit: String): LongUpDownCounterBuilder = this
          def build(): LongUpDownCounter = countingCounter
          def buildWithCallback(
              callback: java.util.function.Consumer[io.opentelemetry.api.metrics.ObservableLongMeasurement]
          ): io.opentelemetry.api.metrics.ObservableLongUpDownCounter =
            delegate.upDownCounterBuilder(name).buildWithCallback(callback)
          override def buildObserver(): io.opentelemetry.api.metrics.ObservableLongMeasurement =
            delegate.upDownCounterBuilder(name).buildObserver()
        }
      def histogramBuilder(name: String): DoubleHistogramBuilder = delegate.histogramBuilder(name)
      def gaugeBuilder(name: String): DoubleGaugeBuilder = delegate.gaugeBuilder(name)
    }
    val jOtel = new OpenTelemetry {
      def getTracerProvider: JTracerProvider = noop.getTracerProvider
      def getPropagators: ContextPropagators = noop.getPropagators
      override def getMeterProvider: JMeterProvider = new JMeterProvider {
        def meterBuilder(instrumentationScopeName: String): JMeterBuilder =
          new JMeterBuilder {
            def setSchemaUrl(schemaUrl: String): JMeterBuilder = this
            def setInstrumentationVersion(instrumentationScopeVersion: String): JMeterBuilder = this
            def build(): JMeter = countingMeter
          }
      }
    }

    val clusterScoped =
      CapabilityKey(ServiceId.unsafe("cluster"), Some(kui.kernel.ClusterId.unsafe("prod-eu")))

    val program = for {
      otel <- OtelJava.fromJOpenTelemetry[IO](jOtel)
      telemetry = Telemetry.fromProviders(otel.tracerProvider, otel.meterProvider)
      logger <- FakeStructuredLogger[IO]
      result <- CapabilityRegistry
        .resource[IO](RegistryConfig.Default, telemetry, logger)
        .use { reg =>
          reg.subscribe.use { stream =>
            for {
              seen <- Ref.of[IO, Vector[CapabilityChange]](Vector.empty)
              reader <- stream.evalMap(change => seen.update(_ :+ change)).compile.drain.start
              _ <- IO.sleep(10.millis)
              // 1. Initial report without name: increments gauge once.
              _ <- reg.report(clusterScoped, CapabilityState.Available, None)
              gaugeAfterInitial <- IO(gaugeCalls.get())
              _ <- IO.sleep(1.second)
              // 2. Display name arrives while state stays Available: updates entry + publishes SSE, no gauge write.
              _ <- reg.report(clusterScoped, CapabilityState.Available, Some("Production EU"))
              entriesAfterFirstName <- reg.entries
              gaugeAfterFirstName <- IO(gaugeCalls.get())
              _ <- IO.sleep(1.second)
              // 3. Rename while staying Available: updates entry + publishes SSE, no gauge write.
              _ <- reg.report(clusterScoped, CapabilityState.Available, Some("Production EU (Primary)"))
              entriesAfterRename <- reg.entries
              gaugeAfterRename <- IO(gaugeCalls.get())
              // 4. Subsequent nameless or identical report is ignored and preserves remembered name.
              _ <- reg.report(clusterScoped, CapabilityState.Available, None)
              _ <- reg.report(clusterScoped, CapabilityState.Available, Some("Production EU (Primary)"))
              entriesAfterSteady <- reg.entries
              gaugeAfterSteady <- IO(gaugeCalls.get())
              _ <- IO.sleep(10.millis)
              changes <- seen.get
              _ <- reader.cancel
            } yield (
              gaugeAfterInitial,
              gaugeAfterFirstName,
              gaugeAfterRename,
              gaugeAfterSteady,
              entriesAfterFirstName,
              entriesAfterRename,
              entriesAfterSteady,
              changes.toList
            )
          }
        }
    } yield result

    TestControl.executeEmbed(program).map {
      case (
            gaugeAfterInitial,
            gaugeAfterFirstName,
            gaugeAfterRename,
            gaugeAfterSteady,
            entriesAfterFirstName,
            entriesAfterRename,
            entriesAfterSteady,
            changes
          ) =>
        assertEquals(gaugeAfterInitial, 1)
        assertEquals(gaugeAfterFirstName, 1)
        assertEquals(gaugeAfterRename, 1)
        assertEquals(gaugeAfterSteady, 1)
        assertEquals(entriesAfterFirstName.map(_.name), List(Some("Production EU")))
        assertEquals(entriesAfterRename.map(_.name), List(Some("Production EU (Primary)")))
        assertEquals(entriesAfterSteady.map(_.name), List(Some("Production EU (Primary)")))
        assert(
          entriesAfterRename.head.updatedAt.isAfter(entriesAfterFirstName.head.updatedAt),
          "updatedAt must advance when display name changes"
        )
        assertEquals(
          changes.map(c => (c.entry.name, c.entry.state, c.previous)),
          List(
            (None, CapabilityState.Available, None),
            (Some("Production EU"), CapabilityState.Available, Some(CapabilityState.Available)),
            (Some("Production EU (Primary)"), CapabilityState.Available, Some(CapabilityState.Available))
          )
        )
    }
  }

  test("display-name update during debounce window clears pending outage") {
    val clusterScoped =
      CapabilityKey(ServiceId.unsafe("cluster"), Some(kui.kernel.ClusterId.unsafe("prod-eu")))

    val program = registry(RegistryConfig.Default.copy(debounce = 10.seconds)).flatMap { (resource, _) =>
      resource.use { reg =>
        for {
          _ <- reg.report(clusterScoped, CapabilityState.Available, Some("Old Name"))
          _ <- reg.report(clusterScoped, outage)
          _ <- IO.sleep(2.seconds)
          _ <- reg.report(clusterScoped, CapabilityState.Available, Some("New Name"))
          _ <- IO.sleep(30.seconds)
          entries <- reg.entries
        } yield entries
      }
    }

    TestControl.executeEmbed(program).map { entries =>
      assertEquals(entries.map(e => (e.state, e.name)), List((CapabilityState.Available, Some("New Name"))))
    }
  }
}
