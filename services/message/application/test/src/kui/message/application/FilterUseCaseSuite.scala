package kui.message.application

import java.time.Instant

import cats.effect.{IO, Ref}

import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.message.domain.FilterRef
import kui.message.domain.ports.{
  BrowseCluster,
  ClusterProfileSource,
  CompiledFilter,
  FilterSample,
  FilterSource,
  FilterVerdict
}
import kui.testkit.KuiIOSuite

final class FilterUseCaseSuite extends KuiIOSuite {

  private val knownCluster = ClusterId.unsafe("local")
  private val unknownCluster = ClusterId.unsafe("ghost")
  private val sample = FilterSample(
    partition = 0,
    offset = 1L,
    timestampMs = 1700000000000L,
    keyAsText = "k",
    valueAsText = """{"ok":true}""",
    headers = Map.empty
  )

  private val clusters: ClusterProfileSource[IO] = (id: ClusterId) =>
    IO.pure(
      if id == knownCluster then
        Right(BrowseCluster(knownCluster, "Local", readOnly = false, Instant.EPOCH, false))
      else Left(ApplicationError.NotFound("cluster", id.value, ErrorCode.ClusterNotFound))
    )

  private def countingFilters(
      calls: Ref[IO, Int],
      registerResult: Either[KuiError, String] = Right("0123456789abcdef"),
      checkResult: Either[KuiError, FilterVerdict] = Right(FilterVerdict.Matched)
  ): FilterSource[IO] = new FilterSource[IO] {
    def compile(cluster: ClusterId, filter: FilterRef): IO[Either[KuiError, CompiledFilter[IO]]] =
      IO.raiseError(new AssertionError("compile should not be invoked"))

    def register(cluster: ClusterId, source: String): IO[Either[KuiError, String]] =
      calls.update(_ + 1).as(registerResult)

    def check(cluster: ClusterId, source: String, record: FilterSample): IO[Either[KuiError, FilterVerdict]] =
      calls.update(_ + 1).as(checkResult)
  }

  test("2-arg make returns 404 KUI-CLUSTER-NOT-FOUND for unknown clusters without calling FilterSource") {
    for {
      calls <- Ref.of[IO, Int](0)
      useCase = FilterUseCase.make[IO](clusters, countingFilters(calls))
      registered <- useCase.register(unknownCluster, "record.partition == 0")
      tested <- useCase.test(unknownCluster, "record.partition == 0", sample)
      invocations <- calls.get
    } yield {
      assertEquals(registered.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(registered.left.map(_.code.httpStatus), Left(404))
      assertEquals(tested.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(tested.left.map(_.code.httpStatus), Left(404))
      assertEquals(invocations, 0)
    }
  }

  test("2-arg make returns 501 KUI-UNSUPPORTED when a known cluster has no filter engine") {
    val useCase = FilterUseCase.make[IO](clusters, FilterSource.unsupported[IO])

    for {
      registered <- useCase.register(knownCluster, "record.partition == 0")
      tested <- useCase.test(knownCluster, "record.partition == 0", sample)
    } yield {
      assertEquals(registered.left.map(_.code), Left(ErrorCode.Unsupported))
      assertEquals(registered.left.map(_.code.httpStatus), Left(501))
      assertEquals(tested.left.map(_.code), Left(ErrorCode.Unsupported))
      assertEquals(tested.left.map(_.code.httpStatus), Left(501))
    }
  }

  test("2-arg make delegates register and test to FilterSource for known clusters") {
    for {
      calls <- Ref.of[IO, Int](0)
      useCase = FilterUseCase.make[IO](clusters, countingFilters(calls))
      registered <- useCase.register(knownCluster, "record.partition == 0")
      tested <- useCase.test(knownCluster, "record.partition == 0", sample)
      invocations <- calls.get
    } yield {
      assertEquals(registered, Right("0123456789abcdef"))
      assertEquals(tested, Right(FilterVerdict.Matched))
      assertEquals(invocations, 2)
    }
  }

  test("1-arg make remains compatible and delegates directly to FilterSource") {
    for {
      calls <- Ref.of[IO, Int](0)
      useCase = FilterUseCase.make[IO](countingFilters(calls))
      registered <- useCase.register(unknownCluster, "record.partition == 0")
      tested <- useCase.test(unknownCluster, "record.partition == 0", sample)
      invocations <- calls.get
    } yield {
      assertEquals(registered, Right("0123456789abcdef"))
      assertEquals(tested, Right(FilterVerdict.Matched))
      assertEquals(invocations, 2)
    }
  }
}
