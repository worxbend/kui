package kui.kafka

import java.io.ByteArrayOutputStream
import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.nio.file.{Files as JFiles, Path as JPath}
import java.security.KeyStore
import java.util.Base64

import scala.concurrent.duration.*

import cats.effect.std.CountDownLatch
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{Admin, AdminClientConfig}
import org.apache.kafka.common.errors.{TimeoutException, TopicAuthorizationException}
import org.typelevel.log4cats.Logger

import kui.kernel.cluster.*
import kui.kernel.{ClusterId, Secret}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FailingStructuredLogger

/** The pool's own behaviour, without a broker.
  *
  * What is under test here is sharing, generations, invalidation and measurement — not whether `Admin.create`
  * works, which is a different question answered against a real broker in KAFKA-007. So the client factory is
  * a parameter and the client is a do-nothing proxy: a fake that can be counted, closed and handed out, which
  * is everything the pool does with one.
  */
final class AdminClientPoolSuite extends KuiIOSuite {

  private val id: ClusterId = ClusterId.unsafe("prod")

  private val plaintext: ClusterConnection = ClusterConnection(
    id = id,
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  /** An empty PKCS12 store, inline, so that a connection has something to materialize.
    *
    * Hoisted out of `invalidationRunsTheClientsFinalizer` because a second case needs the same connection:
    * one asserts that the file is gone afterwards, the other that it was still there while the client that
    * named it was being closed.
    */
  private lazy val inlineKeystore: String = {
    val keystore = KeyStore.getInstance("PKCS12")
    keystore.load(null, "changeit".toCharArray)

    val bytes = new ByteArrayOutputStream()
    keystore.store(bytes, "changeit".toCharArray)
    Base64.getEncoder.encodeToString(bytes.toByteArray)
  }

  private lazy val withKeystore: ClusterConnection = plaintext.copy(
    security = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(
          TrustStoreRef(
            StoreSource.Inline(Secret(inlineKeystore)),
            Some(Secret("changeit")),
            StoreType.Pkcs12
          )
        )
      )
    )
  )

  /** An `Admin` that does nothing. `Admin` has some fifty methods and the pool calls none of them; a
    * reflective proxy is a fake with no maintenance cost rather than fifty stubs.
    */
  private def fakeAdmin(): Admin = {
    val handler: InvocationHandler = (_: Any, method: Method, _: Array[Object]) =>
      if method.getName == "toString" then "FakeAdmin"
      else if method.getName == "hashCode" then Integer.valueOf(0)
      else if method.getName == "equals" then java.lang.Boolean.FALSE
      else null

    Proxy
      .newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler)
      .asInstanceOf[Admin]
  }

  /** What the factory did, so a test can assert on it. */
  final private case class Tracker(
      created: Ref[IO, Int],
      closed: Ref[IO, Int],
      properties: Ref[IO, List[Map[String, String]]]
  )

  private def tracker: IO[Tracker] =
    (Ref.of[IO, Int](0), Ref.of[IO, Int](0), Ref.of[IO, List[Map[String, String]]](Nil))
      .mapN(Tracker.apply)

  private def factoryOf(t: Tracker): AdminClientPool.Factory[IO] =
    (_, _, rendered) =>
      Resource.make(
        t.properties.update(_ :+ rendered.unsafeValues) >> t.created.update(_ + 1) >> IO(fakeAdmin())
      )(_ => t.closed.update(_ + 1))

  private def poolOf(t: Tracker, metrics: AdminMetrics[IO]): Resource[IO, AdminClientPool[IO]] =
    AdminClientPool.resourceWith[IO](metrics, factoryOf(t))

  private def succeed(client: Admin): IO[String] = IO.pure(s"ok-${client.hashCode}")

  test("oneClientIsCreatedForTenConcurrentCalls") {
    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        List.fill(10)(pool.run(plaintext, "describeCluster")(succeed)).parSequence.void
      }
      created <- t.created.get
    } yield assertEquals(created, 1)
  }

  test("theAdminTuningTimeoutsAndTheClientIdReachTheClient") {
    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use(_.run(plaintext, "describeCluster")(succeed))
      seen <- t.properties.get
    } yield {
      val properties = seen.headOption.getOrElse(fail("no client was created"))

      assertEquals(properties.get(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG), Some("30000"))
      assertEquals(properties.get(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG), Some("60000"))
      assert(
        properties.get(AdminClientConfig.CLIENT_ID_CONFIG).exists(_.startsWith("kui-admin-prod-")),
        properties.toString
      )
      assertEquals(properties.get("bootstrap.servers"), Some("broker:9092"))
    }
  }

  test("anOperatorOverrideBeatsTheAdminTuningDefault") {
    val overridden = plaintext.copy(
      overrides = ClientProperties.fromRaw(Map(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG -> "1234"))
    )

    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use(_.run(overridden, "describeCluster")(succeed))
      seen <- t.properties.get
    } yield assertEquals(
      seen.headOption.flatMap(_.get(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG)),
      Some("1234")
    )
  }

  test("aReconnectClassFailureReplacesTheClientExactlyOnce") {
    for {
      t <- tracker
      // The two failures have to be holding the *same* client before either of them fails, because
      // that is the situation the generation check exists for. `parSequence` on its own does not
      // establish it, it only makes it likely: a scheduler that runs the first call to completion
      // before starting the second hands the second a client of its own, and three creations is the
      // right answer to the question that was then asked. This case failed once under sixteen-way
      // parallel load and passed alone, and inserting a 50ms delay before the second call reproduces
      // that failure every time — so what was reported as a flake is this precondition being left to
      // the scheduler. The latch makes it a fact: both calls arrive, then both fail.
      arrived <- CountDownLatch[IO](2)
      failing = (_: Admin) =>
        arrived.release >> arrived.await >> IO.raiseError[String](new TimeoutException("timed out"))
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        for {
          _ <- pool.run(plaintext, "describeCluster")(succeed)
          _ <- List
            .fill(2)(pool.run(plaintext, "describeCluster")(failing).attempt)
            .parSequence
          _ <- pool.run(plaintext, "describeCluster")(succeed)
        } yield ()
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assertEquals(created, 2, "the client was rebuilt more than once for one dead connection")
      assertEquals(closed, 2, "not every client was closed")
    }
  }

  test("aRequestLevelFailureDoesNotReplaceTheClient") {
    // The regression guard against Kafbat's "invalidate on any error": asking about a topic you are
    // not authorized for must not cost a reconnect and a fresh SASL handshake.
    val refused: Admin => IO[String] = _ => IO.raiseError(new TopicAuthorizationException("no"))

    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        pool.run(plaintext, "describeConfigs")(succeed) >>
          pool.run(plaintext, "describeConfigs")(refused).attempt >>
          pool.run(plaintext, "describeConfigs")(succeed)
      }
      created <- t.created.get
    } yield assertEquals(created, 1)
  }

  test("theFailingCallStillFails") {
    // Invalidation does not retry: the caller sees one failure with its original error, and the
    // next call gets a fresh client. Retrying inside the pool would double every timeout and hide
    // the failure from the metric.
    val boom = new TimeoutException("timed out")

    for {
      t <- tracker
      result <- poolOf(t, AdminMetrics.noop[IO])
        .use(_.run(plaintext, "describeCluster")(_ => IO.raiseError[String](boom)))
        .attempt
    } yield assertEquals(result.left.toOption.map(_.getMessage), Some("timed out"))
  }

  test("invalidationRunsTheClientsFinalizer") {
    // The materialized keystore has to go with the client that used it: it is a private key on
    // disk, and the client that named it no longer exists.
    for {
      t <- tracker
      location <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        for {
          _ <- pool.run(withKeystore, "describeCluster")(succeed)
          seen <- t.properties.get
          path = seen.headOption
            .flatMap(_.get("ssl.truststore.location"))
            .getOrElse(fail("no truststore was materialized"))
          existedBefore <- IO(JFiles.exists(JPath.of(path)))
          _ <- IO(assert(existedBefore, s"$path was never written"))
          _ <- pool.invalidate(id)
        } yield path
      }
      closed <- t.closed.get
    } yield {
      assertEquals(closed, 1)
      assert(!JFiles.exists(JPath.of(location)), s"$location outlived the client that used it")
    }
  }

  test("the client is closed before the keystore it was using is deleted") {
    // `Entry.release` is `releaseClient >> releaseProperties`, and the line above it says "Order
    // matters: the client has to stop using the keystore before the keystore is deleted". Swapping the
    // two left all 279 cases of this module, `libs/kafka-auth` and `libs/serde-confluent` green — a
    // client with a live network thread would go on reading a truststore that had already been removed,
    // and the failure it eventually produced would name a missing file rather than a shutdown.
    for {
      t <- tracker
      atClose <- Ref.of[IO, Option[Boolean]](None)
      factory = (
          (_, _, rendered) =>
            Resource.make(
              t.properties.update(_ :+ rendered.unsafeValues) >> t.created.update(_ + 1) >> IO(fakeAdmin())
            ) { _ =>
              val named = rendered.unsafeValues.get("ssl.truststore.location")
              IO(named.exists(path => JFiles.exists(JPath.of(path))))
                .flatMap(present => atClose.set(Some(present))) >> t.closed.update(_ + 1)
            }
      ): AdminClientPool.Factory[IO]
      location <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory).use { pool =>
        for {
          _ <- pool.run(withKeystore, "describeCluster")(succeed)
          seen <- t.properties.get
        } yield seen.headOption
          .flatMap(_.get("ssl.truststore.location"))
          .getOrElse(fail("no truststore was materialized"))
      }
      seenAtClose <- atClose.get
    } yield {
      assertEquals(
        seenAtClose,
        Some(true),
        clue = "the keystore was deleted while the client that named it was still being closed"
      )
      assert(!JFiles.exists(JPath.of(location)), s"$location outlived the client that used it")
    }
  }

  test("evictClosesAndForgets") {
    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        pool.run(plaintext, "describeCluster")(succeed) >>
          pool.evict(id) >>
          pool.run(plaintext, "describeCluster")(succeed)
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assertEquals(created, 2)
      assertEquals(closed, 2)
    }
  }

  test("evictionWaitsForAnInFlightCreationBeforeForgettingTheClient") {
    val program = for {
      t <- tracker
      creationStarted <- Deferred[IO, Unit]
      allowCreation <- Deferred[IO, Unit]
      evictionDone <- Deferred[IO, Unit]
      factory: AdminClientPool.Factory[IO] = (_, _, rendered) =>
        Resource.make(
          creationStarted.complete(()).void >> allowCreation.get >>
            t.properties.update(_ :+ rendered.unsafeValues) >>
            t.created.update(_ + 1) >> IO(fakeAdmin())
        )(_ => t.closed.update(_ + 1))
      doneWhileCreating <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory).use { pool =>
        for {
          first <- pool.run(plaintext, "describeCluster")(succeed).start
          _ <- creationStarted.get
          eviction <- (pool.evict(id) >> evictionDone.complete(()).void).start
          // Under TestControl, virtual time advances only when every runnable fiber has parked, so
          // eviction is guaranteed to be waiting on the cluster gate before creation is allowed to finish.
          _ <- IO.sleep(1.second)
          stillBlocked <- evictionDone.tryGet
          _ <- allowCreation.complete(())
          _ <- first.joinWithNever
          _ <- eviction.joinWithNever
          _ <- pool.run(plaintext, "describeCluster")(succeed)
        } yield stillBlocked
      }
      doneAfter <- evictionDone.tryGet
      created <- t.created.get
      closed <- t.closed.get
    } yield (doneWhileCreating, doneAfter, created, closed)

    TestControl.executeEmbed(program).map { case (doneWhileCreating, doneAfter, created, closed) =>
      assertEquals(
        doneWhileCreating,
        None,
        "eviction returned before the in-flight creation released the cluster gate"
      )
      assertEquals(doneAfter, Some(()))
      assertEquals(created, 2, "the client created before eviction completed was cached afterwards")
      assertEquals(closed, 2, "not every created client was closed")
    }
  }

  test("aPropertyRenderingFailureCachesNothing") {
    // AWS MSK IAM's login module is deliberately not on KUI's classpath. A cluster configured for
    // it must fail every call with the actionable error and must not occupy a pool slot.
    val misconfigured = plaintext.copy(
      security = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.AwsMskIam(None, None, None),
        None
      )
    )

    for {
      t <- tracker
      result <- poolOf(t, AdminMetrics.noop[IO])
        .use(_.run(misconfigured, "describeCluster")(succeed))
        .attempt
      created <- t.created.get
    } yield {
      assertEquals(created, 0)
      assert(
        result.left.toOption.exists {
          case KafkaClientConfigurationFailure(_) => true
          case _ => false
        },
        result.toString
      )
      assert(result.left.exists(_.getMessage.contains("aws-msk-iam-auth")), result.toString)
    }
  }

  test("everyRunIsMeasured") {
    for {
      t <- tracker
      metrics <- FakeAdminMetrics.create[IO]
      _ <- poolOf(t, metrics).use { pool =>
        pool.run(plaintext, "describeCluster")(succeed) >>
          pool
            .run(plaintext, "describeLogDirs")(_ => IO.raiseError[String](new TimeoutException("x")))
            .attempt
      }
      entries <- metrics.entries
    } yield assertEquals(
      entries,
      List(
        FakeAdminMetrics.Entry(id, "describeCluster", succeeded = true),
        FakeAdminMetrics.Entry(id, "describeLogDirs", succeeded = false)
      )
    )
  }

  test("closeIsCalledOnResourceReleaseForEveryCluster") {
    val staging = plaintext.copy(id = ClusterId.unsafe("staging"))

    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        pool.run(plaintext, "describeCluster")(succeed) >>
          pool.run(staging, "describeCluster")(succeed)
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assertEquals(created, 2)
      assertEquals(closed, 2)
    }
  }

  test("aCancelledPoolStillClosesEveryClientItOpened") {
    // The `Resource` release runs on the cancellation path too. Without it, a cancelled startup
    // leaves a Kafka network thread alive for the life of the process.
    for {
      t <- tracker
      started <- Deferred[IO, Unit]
      fiber <- poolOf(t, AdminMetrics.noop[IO])
        .use(pool =>
          pool.run(plaintext, "describeCluster")(succeed) >> started.complete(()).void >> IO.never[Unit]
        )
        .start
      _ <- started.get
      _ <- fiber.cancel
      closed <- t.closed.get
    } yield assertEquals(closed, 1)
  }

  test("releasingThePoolDoesNotWaitOutTheCloseGraceForACallNobodyIsWaitingFor") {
    // A real client, because the grace period is Kafka's: `Admin.close(timeout)` keeps its I/O thread
    // until every pending call finishes or the timeout passes. A caller cancelled against a broker that
    // never answers leaves its call pending, so each pool spent the whole five-second grace on a result
    // nobody could receive, and a process with one pool per service stopped that many times slower.
    val unreachable = plaintext.copy(bootstrapServers = BootstrapServers.unsafe("127.0.0.1:1"))

    for {
      allocated <- AdminClientPool.resource[IO](AdminMetrics.noop[IO]).allocated
      (pool, release) = allocated
      submitted <- Deferred[IO, Unit]
      caller <- pool
        .run(unreachable, "describeCluster")(admin =>
          IO.blocking(admin.describeCluster()) >> submitted.complete(()) >> IO.never[Unit]
        )
        .start
      _ <- submitted.get
      _ <- caller.cancel
      elapsed <- release.timed.map(_._1)
    } yield assert(
      elapsed < 5.seconds,
      s"release waited ${elapsed.toMillis}ms, the full close grace, for a call whose caller was gone"
    )
  }

  test("closeAllRacingWithInFlightCreationLeaksNoClientOrKeystoreFiles") {
    for {
      t <- tracker
      creationStarted <- Deferred[IO, Unit]
      allowCreation <- Deferred[IO, Unit]
      factory = (
          (_, _, rendered) =>
            Resource.make(
              t.properties.update(_ :+ rendered.unsafeValues) >>
                creationStarted.complete(()).void >>
                allowCreation.get >>
                t.created.update(_ + 1) >>
                IO(fakeAdmin())
            )(_ => t.closed.update(_ + 1))
      ): AdminClientPool.Factory[IO]
      allocated <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory).allocated
      (pool, release) = allocated
      inFlight <- pool.run(withKeystore, "describeCluster")(succeed).attempt.start
      _ <- creationStarted.get
      // Shutdown completes while factory(...) is still blocked inside openClient.
      _ <- release
      _ <- allowCreation.complete(())
      outcome <- inFlight.joinWithNever
      created <- t.created.get
      closed <- t.closed.get
      seen <- t.properties.get
    } yield {
      assert(
        outcome.left.toOption.exists {
          case e: IllegalStateException => e.getMessage == "AdminClientPool is closed"
          case _ => false
        },
        s"expected IllegalStateException(AdminClientPool is closed), got: $outcome"
      )
      assertEquals(created, 1)
      assertEquals(closed, 1, "the client created while closeAll ran was leaked")
      val path = seen.headOption
        .flatMap(_.get("ssl.truststore.location"))
        .getOrElse(fail("no truststore was materialized"))
      assert(!JFiles.exists(JPath.of(path)), s"$path leaked after closeAll raced with creation")
    }
  }

  // ------------------------------------------------------------ cancellation during release

  /** A factory whose close announces itself on `closing` and then waits for `gate`. A test can then cancel
    * whoever runs the release while the release is half-way through.
    */
  private def gatedFactory(
      t: Tracker,
      closing: Deferred[IO, Unit],
      gate: Deferred[IO, Unit]
  ): AdminClientPool.Factory[IO] =
    (_, _, rendered) =>
      Resource.make(
        t.properties.update(_ :+ rendered.unsafeValues) >> t.created.update(_ + 1) >> IO(fakeAdmin())
      )(_ => closing.complete(()).void >> gate.get >> t.closed.update(_ + 1))

  private def truststoreOf(t: Tracker): IO[JPath] =
    t.properties.get.map(seen =>
      JPath.of(
        seen.headOption
          .flatMap(_.get("ssl.truststore.location"))
          .getOrElse(fail("no truststore was materialized"))
      )
    )

  /** Runs `release` on its own fiber and cancels that fiber while the client's close is parked on the gate.
    * Then it opens the gate and reports how many clients were closed.
    *
    * It runs under `TestControl`. Virtual time advances only when every fiber is idle, so the `sleep` makes
    * sure the cancellation has been delivered before the gate opens, without a real delay. Before the fix,
    * the cancellation has also been acted on by then. Returns the closed count and the truststore the client
    * was given.
    *
    * The releasing fiber's own outcome is not asserted. Whether it ends `Canceled` or `Succeeded` depends on
    * whether another step follows the masked region, and both are correct. What must hold is that the close
    * and the wipe both ran.
    */
  private def cancelledMidRelease(
      release: AdminClientPool[IO] => IO[Unit],
      prepare: AdminClientPool[IO] => IO[Unit]
  ): IO[(Int, JPath)] =
    TestControl.executeEmbed(
      for {
        t <- tracker
        closing <- Deferred[IO, Unit]
        gate <- Deferred[IO, Unit]
        observed <- AdminClientPool
          .resourceWith[IO](AdminMetrics.noop[IO], gatedFactory(t, closing, gate))
          .use { pool =>
            for {
              _ <- prepare(pool)
              releasing <- release(pool).start
              _ <- closing.get
              canceller <- releasing.cancel.start
              _ <- IO.sleep(1.second)
              _ <- gate.complete(())
              _ <- canceller.joinWithNever
              closed <- t.closed.get
              _ <- releasing.join
            } yield closed
          }
        truststore <- truststoreOf(t)
      } yield (observed, truststore)
    )

  private def assertClosedAndWiped(observed: (Int, JPath)): Unit = {
    val closed = observed._1
    val truststore = observed._2
    assertEquals(closed, 1, "the cancellation skipped the client's close")
    assert(!JFiles.exists(truststore), s"$truststore outlived the client that used it")
    assert(!JFiles.exists(truststore.getParent), s"${truststore.getParent} outlived the client")
  }

  test("a caller cancelled mid-invalidation still closes the client and wipes its keystore") {
    // The release used to be two bare finalizers joined by `>>`. A cancellation that arrived during the
    // close skipped the keystore wipe. The entry was already out of the map, so `closeAll` could not find
    // it either, and the client stayed open with a private key left on disk. Callers do get cancelled
    // here: `timeout` around a probe, or a sibling chunk failing inside `parTraverseN`.
    val dead: Admin => IO[Unit] = _ => IO.raiseError(new TimeoutException("the broker went away"))

    cancelledMidRelease(
      prepare = _ => IO.unit,
      release = pool => pool.run(withKeystore, "describeCluster")(dead)
    ).map(assertClosedAndWiped)
  }

  test("a cancelled eviction still closes the client and wipes its keystore") {
    cancelledMidRelease(
      prepare = _.run(withKeystore, "describeCluster")(succeed).void,
      release = _.evict(id)
    ).map(assertClosedAndWiped)
  }

  test("a cancelled invalidation still closes the client and wipes its keystore") {
    cancelledMidRelease(
      prepare = _.run(withKeystore, "describeCluster")(succeed).void,
      release = _.invalidate(id)
    ).map(assertClosedAndWiped)
  }

  // ------------------------------------------------------------ what `run` does with a failing call

  test("a call that throws instead of returning an effect is measured and replaces the client") {
    // `call(entry.client)` used to be evaluated as a plain argument to `timed`. A lambda that throws
    // before it builds an effect, as a direct `Admin` call on a closed client does, escaped the metric
    // and the invalidation both, so the dead client was handed to the next caller too.
    val boom = new TimeoutException("thrown, not raised")

    for {
      t <- tracker
      metrics <- FakeAdminMetrics.create[IO]
      outcome <- poolOf(t, metrics).use { pool =>
        pool.run[String](plaintext, "describeCluster")(_ => throw boom).attempt <*
          pool.run(plaintext, "describeCluster")(succeed)
      }
      entries <- metrics.entries
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assert(outcome.left.exists(_ eq boom), s"expected the thrown exception itself, got $outcome")
      assertEquals(
        entries,
        List(
          FakeAdminMetrics.Entry(id, "describeCluster", succeeded = false),
          FakeAdminMetrics.Entry(id, "describeCluster", succeeded = true)
        )
      )
      assertEquals(created, 2, "the client that failed was handed to the next caller")
      assertEquals(closed, 2)
    }
  }

  /** A logger whose `info` fails, the way an appender on a full disk does. */
  private val failingInfo: Logger[IO] = new Logger[IO] {
    private def refuse: IO[Unit] = IO.raiseError(new IllegalStateException("the appender is full"))

    def error(message: => String): IO[Unit] = IO.unit
    def warn(message: => String): IO[Unit] = IO.unit
    def info(message: => String): IO[Unit] = refuse
    def debug(message: => String): IO[Unit] = IO.unit
    def trace(message: => String): IO[Unit] = IO.unit
    def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
    def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
    def info(t: Throwable)(message: => String): IO[Unit] = refuse
    def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
    def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
  }

  test("a failing log line neither replaces the Kafka error nor stops the client being replaced") {
    // `onError` re-raises only when its handler succeeds. The invalidation logs at INFO, so a failing
    // appender used to replace the broker's TimeoutException with its own exception, and
    // `KafkaErrorMapper` then classified the logger instead of the broker.
    val boom = new TimeoutException("the broker went away")

    for {
      t <- tracker
      outcome <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factoryOf(t), Some(failingInfo)).use {
        pool =>
          pool.run(plaintext, "describeCluster")(_ => IO.raiseError[String](boom)).attempt <*
            pool.run(plaintext, "describeCluster")(succeed)
      }
      created <- t.created.get
    } yield {
      assert(outcome.left.exists(_ eq boom), s"expected the broker's exception, got $outcome")
      assertEquals(created, 2, "a failing log line stopped the dead client from being replaced")
    }
  }

  test("evict still closes and forgets the client when debug logging fails") {
    val failingLog = new FailingStructuredLogger[IO](new IllegalStateException("appender full"))

    for {
      t <- tracker
      _ <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factoryOf(t), Some(failingLog)).use {
        pool =>
          pool.run(plaintext, "describeCluster")(succeed) >>
            pool.evict(id) >>
            pool.run(plaintext, "describeCluster")(succeed)
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assertEquals(created, 2)
      assertEquals(closed, 2)
    }
  }

  test("callsAfterCloseAllFailFastWithoutCreatingClientsAndInvalidateEvictAreNoOps") {
    for {
      t <- tracker
      allocated <- poolOf(t, AdminMetrics.noop[IO]).allocated
      (pool, release) = allocated
      _ <- release
      outcome <- pool.run(withKeystore, "describeCluster")(succeed).attempt
      _ <- pool.invalidate(id)
      _ <- pool.evict(id)
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assert(
        outcome.left.toOption.exists {
          case e: IllegalStateException => e.getMessage == "AdminClientPool is closed"
          case _ => false
        },
        s"expected IllegalStateException(AdminClientPool is closed), got: $outcome"
      )
      assertEquals(created, 0, "a closed pool must not create new clients")
      assertEquals(closed, 0)
    }
  }

  test("factoryFailurePropagatesOriginalErrorAndReleasesMaterializedKeystore") {
    val factoryBoom = new IllegalStateException("factory boom")

    for {
      t <- tracker
      failingFactory: AdminClientPool.Factory[IO] = (_, _, rendered) =>
        Resource.eval(
          t.properties.update(_ :+ rendered.unsafeValues) >> IO.raiseError[Admin](factoryBoom)
        )
      outcome <- AdminClientPool
        .resourceWith[IO](AdminMetrics.noop[IO], failingFactory)
        .use(_.run(withKeystore, "describeCluster")(succeed))
        .attempt
      seen <- t.properties.get
    } yield {
      assert(outcome.left.exists(_ eq factoryBoom), s"expected original factory error, got $outcome")
      val path = seen.headOption
        .flatMap(_.get("ssl.truststore.location"))
        .getOrElse(fail("no truststore was materialized"))
      assert(!JFiles.exists(JPath.of(path)), s"$path leaked after factory failure")
    }
  }

  private def observableAdmin(abandoned: Ref[IO, List[java.time.Duration]]): Admin = {
    val handler: InvocationHandler = (_: Any, method: Method, args: Array[Object] | Null) =>
      if method.getName == "close" && args != null && args.length == 1 then {
        args(0) match {
          case duration: java.time.Duration =>
            abandoned.update(_ :+ duration).unsafeRunSync()(using munitIORuntime)
          case _ => ()
        }
        null
      } else if method.getName == "toString" then "ObservableFakeAdmin"
      else if method.getName == "hashCode" then Integer.valueOf(0)
      else if method.getName == "equals" then java.lang.Boolean.FALSE
      else null

    Proxy
      .newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler)
      .asInstanceOf[Admin]
  }

  test("closeAll closes multiple pooled clients concurrently rather than serially") {
    val staging = plaintext.copy(id = ClusterId.unsafe("staging"))
    val dev = plaintext.copy(id = ClusterId.unsafe("dev"))

    val program = for {
      t <- tracker
      slowFactory: AdminClientPool.Factory[IO] = (_, _, rendered) =>
        Resource.make(
          t.properties.update(_ :+ rendered.unsafeValues) >> t.created.update(_ + 1) >> IO(fakeAdmin())
        )(_ => IO.sleep(5.seconds) >> t.closed.update(_ + 1))
      allocated <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], slowFactory).allocated
      (pool, release) = allocated
      _ <- pool.run(plaintext, "describeCluster")(succeed)
      _ <- pool.run(staging, "describeCluster")(succeed)
      _ <- pool.run(dev, "describeCluster")(succeed)
      elapsed <- release.timed.map(_._1)
      closed <- t.closed.get
    } yield (elapsed, closed)

    TestControl.executeEmbed(program).map { case (elapsed, closed) =>
      assertEquals(closed, 3)
      assertEquals(
        elapsed,
        5.seconds,
        s"closeAll serialized client closes ($elapsed) instead of closing concurrently"
      )
    }
  }

  private def closeAllWaitsForInFlightRelease(
      triggerRelease: AdminClientPool[IO] => IO[Unit]
  ): IO[Unit] = {
    val program = for {
      t <- tracker
      closing <- Deferred[IO, Unit]
      gate <- Deferred[IO, Unit]
      shutdownDone <- Deferred[IO, Unit]
      abandoned <- Ref.of[IO, List[java.time.Duration]](Nil)
      factory: AdminClientPool.Factory[IO] = (_, _, rendered) =>
        Resource.make(
          t.properties.update(_ :+ rendered.unsafeValues) >>
            t.created.update(_ + 1) >>
            IO(observableAdmin(abandoned))
        )(_ => closing.complete(()).void >> gate.get >> t.closed.update(_ + 1))
      allocated <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory).allocated
      (pool, release) = allocated
      _ <- pool.run(withKeystore, "describeCluster")(succeed)
      inFlight <- triggerRelease(pool).start
      _ <- closing.get
      shutdown <- (release >> shutdownDone.complete(()).void).start
      _ <- IO.sleep(1.second)
      doneWhilePaused <- shutdownDone.tryGet
      abandonedWhilePaused <- abandoned.get
      _ <- gate.complete(())
      _ <- shutdown.joinWithNever
      _ <- inFlight.joinWithNever
      doneAfterGate <- shutdownDone.tryGet
      closed <- t.closed.get
      truststore <- truststoreOf(t)
    } yield (doneWhilePaused, abandonedWhilePaused, doneAfterGate, closed, truststore)

    TestControl.executeEmbed(program).map {
      case (doneWhilePaused, abandonedWhilePaused, doneAfterGate, closed, truststore) =>
        assertEquals(doneWhilePaused, None, "closeAll returned before the in-flight release completed")
        assert(
          abandonedWhilePaused.contains(java.time.Duration.ofMillis(1L)),
          s"closeAll did not abandon pending calls on in-flight client: $abandonedWhilePaused"
        )
        assertEquals(doneAfterGate, Some(()))
        assertEquals(closed, 1)
        assert(!JFiles.exists(truststore), s"$truststore outlived closeAll")
        assert(!JFiles.exists(truststore.getParent), s"${truststore.getParent} outlived closeAll")
    }
  }

  test("closeAll abandons pending calls and waits for an in-flight invalidate release to finish") {
    closeAllWaitsForInFlightRelease(_.invalidate(id))
  }

  test("closeAll abandons pending calls and waits for an in-flight evict release to finish") {
    closeAllWaitsForInFlightRelease(_.evict(id))
  }

  // ------------------------------------------------------------ connection fingerprinting

  test("changing bootstrapServers, security, overrides, or timeouts atomically replaces the pooled client") {
    val withNewBootstrap = plaintext.copy(bootstrapServers = BootstrapServers.unsafe("broker2:9092"))
    val withSasl = withNewBootstrap.copy(
      security = ClusterSecurity.Sasl(
        SaslProtocol.SaslPlaintext,
        SaslMechanism.Plain("alice", Secret("pw-1")),
        None
      )
    )
    val withRotatedPassword = withNewBootstrap.copy(
      security = ClusterSecurity.Sasl(
        SaslProtocol.SaslPlaintext,
        SaslMechanism.Plain("alice", Secret("pw-2")),
        None
      )
    )
    val withOverride = withRotatedPassword.copy(
      overrides = ClientProperties.fromRaw(Map("connections.max.idle.ms" -> "120000"))
    )
    val withRequestTimeout = withOverride.copy(
      admin = withOverride.admin.copy(requestTimeout = 15.seconds)
    )
    val withApiTimeout = withRequestTimeout.copy(
      admin = withRequestTimeout.admin.copy(apiTimeout = 45.seconds)
    )

    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        for {
          _ <- pool.run(plaintext, "describeCluster")(succeed)
          _ <- pool.run(withNewBootstrap, "describeCluster")(succeed)
          _ <- pool.run(withSasl, "describeCluster")(succeed)
          _ <- pool.run(withRotatedPassword, "describeCluster")(succeed)
          _ <- pool.run(withOverride, "describeCluster")(succeed)
          _ <- pool.run(withRequestTimeout, "describeCluster")(succeed)
          _ <- pool.run(withApiTimeout, "describeCluster")(succeed)
          createdWhileOpen <- t.created.get
          closedWhileOpen <- t.closed.get
        } yield {
          assertEquals(createdWhileOpen, 7)
          assertEquals(closedWhileOpen, 6, "every replaced client must be closed before caching the new one")
        }
      }
      closedAfterPool <- t.closed.get
      seen <- t.properties.get
    } yield {
      assertEquals(closedAfterPool, 7)
      assertEquals(seen.headOption.flatMap(_.get("bootstrap.servers")), Some("broker:9092"))
      assertEquals(seen(1).get("bootstrap.servers"), Some("broker2:9092"))
      assertEquals(seen(4).get("connections.max.idle.ms"), Some("120000"))
      assertEquals(seen(5).get(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG), Some("15000"))
      assertEquals(seen(6).get(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG), Some("45000"))
    }
  }

  test("changing only chunk sizes, parallelism, or refresh intervals retains the pooled client") {
    val tuned = plaintext.copy(
      admin = plaintext.admin.copy(
        topicChunkSize = 50,
        partitionChunkSize = 75,
        groupChunkSize = 10,
        parallelism = 2,
        metadataRefresh = 10.seconds,
        capabilityRefresh = 10.minutes
      )
    )

    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        pool.run(plaintext, "describeCluster")(succeed) >>
          pool.run(tuned, "describeCluster")(succeed)
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assertEquals(created, 1, "non-client AdminTuning changes must reuse the pooled Admin client")
      assertEquals(closed, 1)
    }
  }

  test("replacing a keystore-backed connection closes the old client and wipes its materialized keystore") {
    for {
      t <- tracker
      oldLocation <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        for {
          _ <- pool.run(withKeystore, "describeCluster")(succeed)
          seen <- t.properties.get
          path = seen.headOption
            .flatMap(_.get("ssl.truststore.location"))
            .getOrElse(fail("no truststore was materialized"))
          _ <- IO(assert(JFiles.exists(JPath.of(path)), s"$path was never written"))
          _ <- pool.run(plaintext, "describeCluster")(succeed)
          closedAfterSwap <- t.closed.get
          existsAfterSwap <- IO(JFiles.exists(JPath.of(path)))
        } yield {
          assertEquals(closedAfterSwap, 1)
          assert(!existsAfterSwap, s"$path outlived the replaced client")
          path
        }
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assertEquals(created, 2)
      assertEquals(closed, 2)
      assert(!JFiles.exists(JPath.of(oldLocation)))
    }
  }

  test("concurrent callers observing a connection change replace the stale client exactly once") {
    val updated = plaintext.copy(bootstrapServers = BootstrapServers.unsafe("broker-next:9092"))

    for {
      t <- tracker
      _ <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        pool.run(plaintext, "describeCluster")(succeed) >>
          List.fill(10)(pool.run(updated, "describeCluster")(succeed)).parSequence.void
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assertEquals(created, 2, "concurrent callers must coalesce onto one replacement client")
      assertEquals(closed, 2)
    }
  }

  test("a failed replacement evicts the stale client and does not fall back to outdated credentials") {
    val invalidReplacement = plaintext.copy(
      security = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.AwsMskIam(None, None, None),
        None
      )
    )

    for {
      t <- tracker
      outcome <- poolOf(t, AdminMetrics.noop[IO]).use { pool =>
        for {
          _ <- pool.run(plaintext, "describeCluster")(succeed)
          failed <- pool.run(invalidReplacement, "describeCluster")(succeed).attempt
          closedAfterFailure <- t.closed.get
          _ <- pool.run(plaintext, "describeCluster")(succeed)
        } yield (failed, closedAfterFailure)
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield {
      assert(
        outcome._1.left.toOption.exists {
          case KafkaClientConfigurationFailure(_) => true
          case _ => false
        },
        outcome._1.toString
      )
      assertEquals(outcome._2, 1, "stale client must be closed before attempting replacement")
      assertEquals(created, 2, "subsequent call must build fresh client rather than reusing stale one")
      assertEquals(closed, 2)
    }
  }

  // ------------------------------------------------------------ bounded reference-counted gates

  test("gates are released when idle, absent evicts allocate none, and unrelated clusters do not serialize") {
    val clusterA = plaintext.copy(id = ClusterId.unsafe("cluster-a"))
    val clusterB = plaintext.copy(id = ClusterId.unsafe("cluster-b"))

    val program = for {
      t <- tracker
      aStarted <- Deferred[IO, Unit]
      allowA <- Deferred[IO, Unit]
      waiterDone <- Deferred[IO, Unit]
      factory: AdminClientPool.Factory[IO] = (conn, _, rendered) =>
        Resource.make {
          val waitA =
            if conn.id == clusterA.id then aStarted.complete(()).void >> allowA.get
            else IO.unit
          waitA >> t.properties.update(_ :+ rendered.unsafeValues) >> t.created.update(_ + 1) >>
            IO(fakeAdmin())
        }(_ => t.closed.update(_ + 1))
      _ <- AdminClientPool.resourceWithGateCount[IO](AdminMetrics.noop[IO], factory).use {
        case (pool, activeGates) =>
          for {
            // Evicting absent cluster IDs must not allocate or retain any gate entries.
            _ <- (1 to 200).toList.traverse_(i => pool.evict(ClusterId.unsafe(s"ghost-$i")))
            gatesAfterGhostEvicts <- activeGates
            _ <- IO(assertEquals(gatesAfterGhostEvicts, 0))

            // Start creation for cluster A and pause inside its factory.
            fiberA <- pool.run(clusterA, "describeCluster")(succeed).start
            _ <- aStarted.get
            gatesWhileABlocked <- activeGates
            _ <- IO(assertEquals(gatesWhileABlocked, 1))

            // Unrelated cluster B must create and complete without waiting on cluster A's gate.
            _ <- pool.run(clusterB, "describeCluster")(succeed)
            gatesAfterB <- activeGates
            _ <- IO(assertEquals(gatesAfterB, 1))

            // A cancelled waiter on cluster A's gate must decrement waiters without leaking the gate.
            waiterA <- (pool.run(clusterA, "describeCluster")(succeed) >> waiterDone.complete(()).void).start
            _ <- IO.sleep(1.second)
            waiterDoneBeforeCancel <- waiterDone.tryGet
            _ <- IO(assertEquals(waiterDoneBeforeCancel, None))
            _ <- waiterA.cancel

            _ <- allowA.complete(())
            _ <- fiberA.joinWithNever
            gatesAfterA <- activeGates
            _ <- IO(assertEquals(gatesAfterA, 0))

            // Evicting both clusters cleans up entries and retains zero gates afterwards.
            _ <- pool.evict(clusterA.id)
            _ <- pool.evict(clusterB.id)
            gatesAfterEvicts <- activeGates
            _ <- IO(assertEquals(gatesAfterEvicts, 0))
          } yield ()
      }
      created <- t.created.get
      closed <- t.closed.get
    } yield (created, closed)

    TestControl.executeEmbed(program).map { case (created, closed) =>
      assertEquals(created, 2)
      assertEquals(closed, 2)
    }
  }
}
