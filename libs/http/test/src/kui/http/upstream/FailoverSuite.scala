package kui.http.upstream

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.data.NonEmptyList
import cats.effect.kernel.{Deferred, Ref, Temporal}
import cats.effect.testkit.TestControl
import cats.effect.{Fiber, IO, Outcome, Poll, Unique}
import cats.syntax.all.*
import munit.CatsEffectSuite
import sttp.client4.*

import kui.config.{SafeUrl, UrlPolicy}

/** That several addresses for one upstream behave the way an operator expects: a machine that refuses a
  * connection is stepped over, and it is given another chance once the wobble has passed.
  */
final class FailoverSuite extends CatsEffectSuite {

  private def url(raw: String): SafeUrl =
    SafeUrl.from(raw, UrlPolicy.Dev).fold(error => fail(error.message), identity)

  private val a = url("http://registry-a:8081")
  private val b = url("http://registry-b:8081")
  private val c = url("http://registry-c:8081")

  private val grace = 5.seconds

  private def failover: IO[Failover[IO]] =
    Failover.make[IO](NonEmptyList.of(a, b, c), grace)

  test("with nothing failed, the addresses are offered in the configured order") {
    failover.flatMap(_.candidates).map(candidates => assertEquals(candidates.toList, List(a, b, c)))
  }

  test("rotates past an address that refused a connection") {
    val program = for {
      f <- failover
      _ <- f.markFailed(a)
      candidates <- f.candidates
    } yield candidates

    TestControl.executeEmbed(program).map(candidates => assertEquals(candidates.toList, List(b, c)))
  }

  test("respects the grace period, and uses a recovered address again once it has passed") {
    val program = for {
      f <- failover
      _ <- f.markFailed(a)
      _ <- IO.sleep(grace - 1.second)
      during <- f.candidates
      _ <- IO.sleep(2.seconds)
      after <- f.candidates
    } yield (during.toList, after.toList)

    TestControl.executeEmbed(program).map { (during, after) =>
      assertEquals(during, List(b, c))
      assertEquals(after, List(a, b, c))
    }
  }

  test("an address that answers has its grace period cleared at once") {
    val program = for {
      f <- failover
      _ <- f.markFailed(a)
      _ <- f.markHealthy(a)
      candidates <- f.candidates
      failed <- f.failed
    } yield (candidates.toList, failed)

    TestControl.executeEmbed(program).map { (candidates, failed) =>
      assertEquals(candidates, List(a, b, c))
      assertEquals(failed, Set.empty[SafeUrl])
    }
  }

  test("when every address is inside its grace period, they are all offered anyway") {
    // Refusing to try at all would turn a transient wobble into a hard outage that only the clock
    // could clear. Better to try, fail, and report `Unreachable` honestly.
    val program = for {
      f <- failover
      _ <- List(a, b, c).traverse_(f.markFailed)
      candidates <- f.candidates
    } yield candidates.toList

    TestControl.executeEmbed(program).map(candidates => assertEquals(candidates, List(a, b, c)))
  }

  test("rebase points a request at the chosen address, keeping the request's own path") {
    val request = uri"http://ignored:1234/subjects/orders-value/versions?deleted=true"

    assertEquals(
      Failover.rebase(request, url("https://registry-b:8081")).toString,
      "https://registry-b:8081/subjects/orders-value/versions?deleted=true"
    )
  }

  test("rebase keeps a base address's own path prefix in front of the request's") {
    // A registry served under `/api` on a shared host: the prefix belongs to the address, not to
    // the endpoint, so no contract should have to know about it.
    assertEquals(
      Failover.rebase(uri"http://ignored/subjects", url("https://host/api")).toString,
      "https://host/api/subjects"
    )
  }

  test("rebase preserves pre-encoded %2F segments and trailing slashes without double-encoding") {
    val encodedReq = sttp.model.Uri.unsafeParse("http://ignored/subjects/team%2Forders-value/versions/")

    assertEquals(
      Failover.rebase(encodedReq, url("https://registry-b:8081")).toString,
      "https://registry-b:8081/subjects/team%2Forders-value/versions/"
    )
    assertEquals(
      Failover.rebase(encodedReq, url("https://host/api/")).toString,
      "https://host/api/subjects/team%2Forders-value/versions/"
    )
    assertEquals(
      Failover.rebase(sttp.model.Uri.unsafeParse("http://ignored/"), url("https://host/api/")).toString,
      "https://host/api/"
    )
  }

  test("isConnectionFailure and isBeforeTransmission classify StubUpstream.ConnectionRefusedException") {
    val refused = new kui.testkit.stubs.StubUpstream.ConnectionRefusedException
    assert(Failover.isConnectionFailure(refused))
    assert(Failover.isBeforeTransmission(refused))
  }

  test("isConnectionFailure is about reaching it, not about what it said") {
    assert(Failover.isConnectionFailure(new java.net.ConnectException("refused")))
    assert(Failover.isConnectionFailure(new java.net.UnknownHostException("registry-a")))
    // Wrapped, which is how a client library usually hands one over.
    assert(Failover.isConnectionFailure(new RuntimeException("wrapped", new java.net.ConnectException())))
    // A read timeout is not a connection failure: the machine is there, it is just slow, and the
    // next address would most likely be just as slow.
    assert(!Failover.isConnectionFailure(new java.util.concurrent.TimeoutException("too slow")))
    assert(!Failover.isConnectionFailure(new RuntimeException("500 from upstream")))
  }

  test("isConnectionFailure guards cyclic and overly deep cause chains against StackOverflowError") {
    val selfCycle = new RuntimeException("self") {
      override def getCause: Throwable = this
    }
    assert(!Failover.isConnectionFailure(selfCycle))

    val cycleA = new RuntimeException("cycle-a")
    val cycleB = new RuntimeException("cycle-b", cycleA)
    val _ = cycleA.initCause(cycleB)
    assert(!Failover.isConnectionFailure(cycleA))

    val atLimit = (1 to 16).foldLeft[Throwable](new java.net.ConnectException("deep"))((cause, i) =>
      new RuntimeException(s"wrap-$i", cause)
    )
    val beyondLimit = new RuntimeException("wrap-17", atLimit)
    assert(Failover.isConnectionFailure(atLimit))
    assert(!Failover.isConnectionFailure(beyondLimit))
  }

  test("grace period uses the monotonic clock and ignores backward or forward wall-clock steps") {
    val program = for {
      wallOffset <- Ref.of[IO, FiniteDuration](1.hour)
      given Temporal[IO] = offsetWallClockTemporal(Temporal[IO], wallOffset)
      f <- Failover.make[IO](NonEmptyList.of(a, b, c), grace)
      _ <- f.markFailed(a)
      // Wall clock jumps forward by 10 hours (e.g. NTP step): must not expire the grace period early.
      _ <- wallOffset.set(11.hours)
      afterForwardStep <- f.candidates
      // Wall clock jumps backward by 1 hour while monotonic advances past grace: must still expire on time.
      _ <- wallOffset.set(0.seconds)
      _ <- IO.sleep(grace + 1.second)
      afterMonotonicExpiry <- f.candidates
      stillFailed <- f.failed
    } yield (afterForwardStep.toList, afterMonotonicExpiry.toList, stillFailed)

    TestControl.executeEmbed(program).map { (afterForwardStep, afterMonotonicExpiry, stillFailed) =>
      assertEquals(afterForwardStep, List(b, c))
      assertEquals(afterMonotonicExpiry, List(a, b, c))
      assertEquals(stillFailed, Set.empty[SafeUrl])
    }
  }

  test(
    "healthy fast path avoids monotonic clock reads and Ref CAS writes, and re-engages after grace expiry"
  ) {
    val program = for {
      monotonicReads <- Ref.of[IO, Int](0)
      refWrites <- Ref.of[IO, Int](0)
      given Temporal[IO] = countingTemporal(Temporal[IO], monotonicReads, refWrites)
      f <- Failover.make[IO](NonEmptyList.of(a, b, c), grace)
      healthyCandidates <- f.candidates.replicateA(10)
      healthyFailed <- f.failed.replicateA(10)
      _ <- f.markHealthy(a).replicateA(10)
      readsWhileHealthy <- monotonicReads.get
      writesWhileHealthy <- refWrites.get
      // Failing a URL records its expiry (1 clock read + 1 Ref write).
      _ <- f.markFailed(a)
      // Once grace elapses, the first read prunes the expired entry so subsequent calls return to the
      // lock-free empty fast path without reading the clock or writing the Ref again.
      _ <- IO.sleep(grace + 1.second)
      afterExpiry <- f.candidates
      readsAfterPrune <- monotonicReads.get
      writesAfterPrune <- refWrites.get
      steadyCandidates <- f.candidates.replicateA(10)
      steadyFailed <- f.failed.replicateA(10)
      _ <- f.markHealthy(a).replicateA(10)
      readsAfterSteady <- monotonicReads.get
      writesAfterSteady <- refWrites.get
    } yield (
      healthyCandidates,
      healthyFailed,
      readsWhileHealthy,
      writesWhileHealthy,
      afterExpiry.toList,
      readsAfterPrune,
      writesAfterPrune,
      steadyCandidates,
      steadyFailed,
      readsAfterSteady,
      writesAfterSteady
    )

    TestControl.executeEmbed(program).map {
      case (
            healthyCandidates,
            healthyFailed,
            readsWhileHealthy,
            writesWhileHealthy,
            afterExpiry,
            readsAfterPrune,
            writesAfterPrune,
            steadyCandidates,
            steadyFailed,
            readsAfterSteady,
            writesAfterSteady
          ) =>
        assert(healthyCandidates.forall(_.toList == List(a, b, c)))
        assert(healthyFailed.forall(_.isEmpty))
        assertEquals(readsWhileHealthy, 0)
        assertEquals(writesWhileHealthy, 0)
        assertEquals(afterExpiry, List(a, b, c))
        assert(steadyCandidates.forall(_.toList == List(a, b, c)))
        assert(steadyFailed.forall(_.isEmpty))
        assertEquals(readsAfterSteady, readsAfterPrune)
        assertEquals(writesAfterSteady, writesAfterPrune)
    }
  }

  private def countingTemporal(
      base: Temporal[IO],
      monotonicReads: Ref[IO, Int],
      refWrites: Ref[IO, Int]
  ): Temporal[IO] =
    new Temporal[IO] {
      def pure[A](x: A): IO[A] = base.pure(x)
      def flatMap[A, B](fa: IO[A])(f: A => IO[B]): IO[B] = base.flatMap(fa)(f)
      def tailRecM[A, B](a: A)(f: A => IO[Either[A, B]]): IO[B] = base.tailRecM(a)(f)
      def raiseError[A](e: Throwable): IO[A] = base.raiseError(e)
      def handleErrorWith[A](fa: IO[A])(f: Throwable => IO[A]): IO[A] = base.handleErrorWith(fa)(f)
      def forceR[A, B](fa: IO[A])(fb: IO[B]): IO[B] = base.forceR(fa)(fb)
      def uncancelable[A](body: Poll[IO] => IO[A]): IO[A] = base.uncancelable(body)
      def canceled: IO[Unit] = base.canceled
      def onCancel[A](fa: IO[A], fin: IO[Unit]): IO[A] = base.onCancel(fa, fin)
      def unique: IO[Unique.Token] = base.unique
      def start[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] = base.start(fa)
      def never[A]: IO[A] = base.never
      def cede: IO[Unit] = base.cede
      override def racePair[A, B](
          fa: IO[A],
          fb: IO[B]
      ): IO[Either[
        (Outcome[IO, Throwable, A], Fiber[IO, Throwable, B]),
        (Fiber[IO, Throwable, A], Outcome[IO, Throwable, B])
      ]] =
        base.racePair(fa, fb)
      def ref[A](a: A): IO[Ref[IO, A]] =
        base.ref(a).map { inner =>
          new Ref[IO, A] {
            def get: IO[A] = inner.get
            def set(a: A): IO[Unit] = refWrites.update(_ + 1) *> inner.set(a)
            def access: IO[(A, A => IO[Boolean])] =
              inner.access.map { case (v, setter) =>
                (v, (next: A) => refWrites.update(_ + 1) *> setter(next))
              }
            def tryUpdate(f: A => A): IO[Boolean] = refWrites.update(_ + 1) *> inner.tryUpdate(f)
            def tryModify[B](f: A => (A, B)): IO[Option[B]] = refWrites.update(_ + 1) *> inner.tryModify(f)
            def update(f: A => A): IO[Unit] = refWrites.update(_ + 1) *> inner.update(f)
            def modify[B](f: A => (A, B)): IO[B] = refWrites.update(_ + 1) *> inner.modify(f)
            def tryModifyState[B](state: cats.data.State[A, B]): IO[Option[B]] =
              refWrites.update(_ + 1) *> inner.tryModifyState(state)
            def modifyState[B](state: cats.data.State[A, B]): IO[B] =
              refWrites.update(_ + 1) *> inner.modifyState(state)
          }
        }
      def deferred[A]: IO[Deferred[IO, A]] = base.deferred
      def monotonic: IO[FiniteDuration] = monotonicReads.update(_ + 1) *> base.monotonic
      def realTime: IO[FiniteDuration] = base.realTime
      def sleep(time: FiniteDuration): IO[Unit] = base.sleep(time)
    }

  private def offsetWallClockTemporal(
      base: Temporal[IO],
      wallOffset: Ref[IO, FiniteDuration]
  ): Temporal[IO] =
    new Temporal[IO] {
      def pure[A](x: A): IO[A] = base.pure(x)
      def flatMap[A, B](fa: IO[A])(f: A => IO[B]): IO[B] = base.flatMap(fa)(f)
      def tailRecM[A, B](a: A)(f: A => IO[Either[A, B]]): IO[B] = base.tailRecM(a)(f)
      def raiseError[A](e: Throwable): IO[A] = base.raiseError(e)
      def handleErrorWith[A](fa: IO[A])(f: Throwable => IO[A]): IO[A] = base.handleErrorWith(fa)(f)
      def forceR[A, B](fa: IO[A])(fb: IO[B]): IO[B] = base.forceR(fa)(fb)
      def uncancelable[A](body: Poll[IO] => IO[A]): IO[A] = base.uncancelable(body)
      def canceled: IO[Unit] = base.canceled
      def onCancel[A](fa: IO[A], fin: IO[Unit]): IO[A] = base.onCancel(fa, fin)
      def unique: IO[Unique.Token] = base.unique
      def start[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] = base.start(fa)
      def never[A]: IO[A] = base.never
      def cede: IO[Unit] = base.cede
      override def racePair[A, B](
          fa: IO[A],
          fb: IO[B]
      ): IO[Either[
        (Outcome[IO, Throwable, A], Fiber[IO, Throwable, B]),
        (Fiber[IO, Throwable, A], Outcome[IO, Throwable, B])
      ]] =
        base.racePair(fa, fb)
      def ref[A](a: A): IO[Ref[IO, A]] = base.ref(a)
      def deferred[A]: IO[Deferred[IO, A]] = base.deferred
      def monotonic: IO[FiniteDuration] = base.monotonic
      def realTime: IO[FiniteDuration] = (base.realTime, wallOffset.get).mapN(_ + _)
      def sleep(time: FiniteDuration): IO[Unit] = base.sleep(time)
    }
}
