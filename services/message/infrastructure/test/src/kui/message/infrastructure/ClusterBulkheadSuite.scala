package kui.message.infrastructure

import java.util.concurrent.atomic.AtomicInteger

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*

import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.testkit.KuiIOSuite

final class ClusterBulkheadSuite extends KuiIOSuite {

  private val clusterA = ClusterId.unsafe("cluster-a")
  private val clusterB = ClusterId.unsafe("cluster-b")
  private val unknown = ClusterId.unsafe("unknown")

  private def fullError(cluster: ClusterId): KuiError =
    InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, s"full:${cluster.value}", Nil)

  test("clamps non-positive concurrency limit to one and skips evaluating open when saturated") {
    val thunkEvaluations = new AtomicInteger(0)
    for {
      bulkhead <- ClusterBulkhead.make[IO](
        maxConcurrentPerCluster = 0,
        isKnownCluster = _ == clusterA,
        onFull = fullError
      )
      entered <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      fiber <- bulkhead
        .acquire(clusterA)(Resource.pure[IO, Either[KuiError, String]](Right("held")))
        .use(res => entered.complete(()) >> release.get.as(res))
        .start
      _ <- entered.get
      saturated <- bulkhead
        .acquire(clusterA) {
          val _ = thunkEvaluations.incrementAndGet()
          Resource.pure[IO, Either[KuiError, String]](Right("should-not-run"))
        }
        .use(IO.pure)
      _ <- release.complete(())
      held <- fiber.joinWithNever
    } yield {
      assertEquals(held, Right("held"))
      assertEquals(saturated, Left(fullError(clusterA)))
      assertEquals(thunkEvaluations.get(), 0)
    }
  }

  test("isolates sibling clusters, bypasses unknown clusters, and releases permits on error or cancel") {
    val known = Set(clusterA, clusterB)
    for {
      bulkhead <- ClusterBulkhead.make[IO](
        maxConcurrentPerCluster = 1,
        isKnownCluster = known.contains,
        onFull = fullError
      )
      started <- Deferred[IO, Unit]
      failed <- bulkhead
        .acquire(clusterA)(
          Resource.eval(IO.raiseError[Either[KuiError, String]](new IllegalStateException("boom")))
        )
        .use(IO.pure)
        .attempt
      canceledFiber <- bulkhead
        .acquire(clusterA)(Resource.eval(started.complete(()) >> IO.never[Either[KuiError, String]]))
        .use(IO.pure)
        .start
      _ <- started.get
      _ <- canceledFiber.cancel
      clusterARecovered <- bulkhead
        .acquire(clusterA)(Resource.pure[IO, Either[KuiError, String]](Right("a-ok")))
        .use(IO.pure)
      clusterBOk <- bulkhead
        .acquire(clusterB)(Resource.pure[IO, Either[KuiError, String]](Right("b-ok")))
        .use(IO.pure)
      unknownResult <- bulkhead
        .acquire(unknown)(
          Resource.pure[IO, Either[KuiError, String]](
            ApplicationError.NotFound("cluster", unknown.value, ErrorCode.ClusterNotFound).asLeft
          )
        )
        .use(IO.pure)
    } yield {
      assert(failed.isLeft)
      assertEquals(clusterARecovered, Right("a-ok"))
      assertEquals(clusterBOk, Right("b-ok"))
      assertEquals(unknownResult.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }
}
