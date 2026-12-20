package kui.kernel.cluster

import scala.concurrent.duration.*

import kui.kernel.ValidationError
import kui.testkit.KuiSuite

/** The defaults, asserted one by one.
  *
  * Every number here comes from `research/kafka/admin-capabilities.md` §0 or `ARCHITECTURE.md` §9. The table
  * exists so that changing one is a deliberate act that fails a test, rather than a one-character edit nobody
  * reviews.
  */
final class AdminTuningSuite extends KuiSuite {

  test("defaultsMatchTheResearchNumbers") {
    val d = AdminTuning.default

    assertEquals(d.requestTimeout, 30.seconds)
    assertEquals(d.apiTimeout, 60.seconds)
    assertEquals(d.topicChunkSize, 200)
    assertEquals(d.partitionChunkSize, 200)
    assertEquals(d.groupChunkSize, 50)
    assertEquals(d.parallelism, 4)
    assertEquals(d.metadataRefresh, 30.seconds)
    assertEquals(d.capabilityRefresh, 1.hour)
  }

  test("theDefaultsAreValid") {
    assertEquals(AdminTuning.default.validate.map(_.parallelism), Right(4))
  }

  test("validateRejectsNonPositiveChunkSize") {
    val problems = AdminTuning.default.copy(topicChunkSize = 0).validate.left.map(_.toList.map(_.fieldName))

    assertEquals(problems, Left(List("admin.topicChunkSize")))
  }

  test("validateRejectsNonPositivePartitionChunkSize") {
    assertEquals(
      AdminTuning.default.copy(partitionChunkSize = 0).validate.left.map(_.toList),
      Left(List(ValidationError.Range("admin.partitionChunkSize", Some("1"), None, "0")))
    )
    assertEquals(
      AdminTuning.default.copy(partitionChunkSize = -5).validate.left.map(_.toList),
      Left(List(ValidationError.Range("admin.partitionChunkSize", Some("1"), None, "-5")))
    )
  }

  test("validateRejectsNonPositiveParallelism") {
    val problems = AdminTuning.default.copy(parallelism = -1).validate.left.map(_.toList.map(_.fieldName))

    assertEquals(problems, Left(List("admin.parallelism")))
  }

  test("validateRejectsRequestTimeoutLargerThanApiTimeout") {
    val problems = AdminTuning.default
      .copy(requestTimeout = 90.seconds)
      .validate
      .left
      .map(_.toList.map(_.fieldName))

    assertEquals(problems, Left(List("admin.requestTimeout")))
  }

  test("validateReportsEveryProblemAtOnce") {
    val problems = AdminTuning.default
      .copy(topicChunkSize = 0, partitionChunkSize = 0, groupChunkSize = 0, parallelism = 0)
      .validate
      .left
      .map(_.toList.map(_.fieldName))

    assertEquals(
      problems,
      Left(
        List("admin.topicChunkSize", "admin.partitionChunkSize", "admin.groupChunkSize", "admin.parallelism")
      )
    )
  }

  test("validateRejectsSubMillisecondDurations") {
    val tuning = AdminTuning.default.copy(
      requestTimeout = 500.microseconds,
      apiTimeout = 500.microseconds,
      metadataRefresh = 500.microseconds,
      capabilityRefresh = 500.microseconds
    )

    assertEquals(
      tuning.validate.left.map(_.toList),
      Left(
        List(
          ValidationError.Range(
            "admin.requestTimeout",
            Some("1ms"),
            Some(s"${Int.MaxValue}ms"),
            "500 microseconds"
          ),
          ValidationError.Range(
            "admin.apiTimeout",
            Some("1ms"),
            Some(s"${Int.MaxValue}ms"),
            "500 microseconds"
          ),
          ValidationError.Range("admin.metadataRefresh", Some("1ms"), None, "500 microseconds"),
          ValidationError.Range("admin.capabilityRefresh", Some("1ms"), None, "500 microseconds")
        )
      )
    )
  }

  test("validateAcceptsOneMillisecondDurations") {
    val tuning = AdminTuning.default.copy(
      requestTimeout = 1.millisecond,
      apiTimeout = 1.millisecond,
      metadataRefresh = 1.millisecond,
      capabilityRefresh = 1.millisecond
    )

    assertEquals(tuning.validate, Right(tuning))
  }

  test("validateEnforcesIntMaxMillisUpperBoundOnKafkaTimeouts") {
    val atMax = AdminTuning.default.copy(
      requestTimeout = Int.MaxValue.millis,
      apiTimeout = Int.MaxValue.millis
    )
    assertEquals(atMax.validate, Right(atMax))

    val overMax = (Int.MaxValue.toLong + 1L).millis
    val invalid = AdminTuning.default.copy(
      requestTimeout = overMax,
      apiTimeout = overMax
    )

    assertEquals(
      invalid.validate.left.map(_.toList),
      Left(
        List(
          ValidationError.Range(
            "admin.requestTimeout",
            Some("1ms"),
            Some(s"${Int.MaxValue}ms"),
            overMax.toString
          ),
          ValidationError.Range(
            "admin.apiTimeout",
            Some("1ms"),
            Some(s"${Int.MaxValue}ms"),
            overMax.toString
          )
        )
      )
    )
  }
}
