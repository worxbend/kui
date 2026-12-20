package kui.connect.domain

import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}

import kui.kernel.error.ErrorCode
import kui.kernel.{ConnectName, ConnectorName, TaskId}

/** What a connector and its tasks *are*, before anything has been mapped or serialised.
  *
  * Every rule here is one a screen draws directly: the pill's word, the `3/3 tasks` figure, the drawer's
  * failed count, and the sentence under a failed card.
  */
final class ConnectorsSuite extends ScalaCheckSuite {

  private val payments = ConnectName.unsafe("payments")

  private def task(id: Int, state: String, trace: Option[String] = None): ConnectorTask =
    ConnectorTask(TaskId.unsafe(id), ConnectorState(state), Some("10.0.0.1:8083"), trace)

  private def connector(
      state: String,
      tasks: List[ConnectorTask],
      trace: Option[String] = None
  ): Connector =
    Connector(
      connect = payments,
      name = ConnectorName.unsafe("orders-sink"),
      kind = ConnectorKind.Sink,
      state = ConnectorState(state),
      workerId = Some("10.0.0.1:8083"),
      trace = trace,
      tasks = tasks
    )

  test("a state word KUI has never heard of survives unchanged") {
    // The rule `ConnectorState` exists for. `STOPPED` arrived in Kafka 3.5 and `DESTROYED` appears
    // mid-deletion; an enum would have to answer for both, and every available answer — an `Unknown`
    // case, or the nearest known state — either greys out a connector the worker described perfectly or
    // invents a fact. §7.7's rule is the same one from the other end: never a status word KUI chose.
    val state = ConnectorState("DESTROYED")

    assertEquals(state.wire, "DESTROYED")
    assert(!state.isRunning)
    assert(!state.isFailed)
  }

  test("a state is compared case-insensitively, because not every implementation shouts") {
    assert(ConnectorState("Running").isRunning)
    assert(ConnectorState("running").is(ConnectorState.Running))
  }

  test("a worker that named no type leaves the direction unknown rather than guessing source") {
    // Every Connect release before 2.0 sends no `type` at all. A defaulted `source` would point half the
    // icons on the screen the wrong way, which is a claim about somebody's data flow.
    assertEquals(ConnectorKind.fromWorker(None), ConnectorKind.Other(""))
    assertEquals(ConnectorKind.fromWorker(Some("  ")), ConnectorKind.Other(""))
    assertEquals(ConnectorKind.fromWorker(Some("SOURCE")), ConnectorKind.Source)
    assertEquals(ConnectorKind.fromWorker(Some("sink")), ConnectorKind.Sink)
    assertEquals(ConnectorKind.fromWorker(Some("bridge")).wire, "bridge")
  }

  test("a task's reason is the first line of the worker's own trace and nothing else") {
    val trace =
      "org.apache.kafka.connect.errors.ConnectException: connection refused to es-01:9200\n" +
        "\tat org.apache.kafka.connect.runtime.WorkerSinkTask.deliverMessages(WorkerSinkTask.java:586)\n" +
        "\tat org.apache.kafka.connect.runtime.WorkerSinkTask.poll(WorkerSinkTask.java:329)"

    assertEquals(
      task(0, "FAILED", Some(trace)).reason,
      Some("org.apache.kafka.connect.errors.ConnectException: connection refused to es-01:9200")
    )
  }

  test("a failed task with no trace has no reason, which is not the same as no problem") {
    // A worker that lost the task to a rebalance mid-failure reports FAILED with no trace. The row must
    // still be failed, and the reason must still be absent: a sentence composed from the state word
    // would be KUI inventing the thing §7.7 says it must never invent.
    val failed = task(1, "FAILED")

    assert(failed.state.isFailed)
    assertEquals(failed.reason, None)
    assertEquals(connector("RUNNING", List(failed)).reason, None)
  }

  test("running counts only RUNNING, so a restart in flight lowers the figure") {
    // `3/3 tasks` means three tasks are moving data. Counting RESTARTING or UNASSIGNED as running would
    // make the figure equal `taskCount` permanently, which is a number that says nothing — and the
    // moment an operator watches it is precisely the restart.
    val during = connector("RUNNING", List(task(0, "RUNNING"), task(1, "RESTARTING"), task(2, "UNASSIGNED")))

    assertEquals(during.runningTasks, 1)
    assertEquals(during.taskCount, 3)
  }

  test("a running connector with a failed task is failed, which is the whole of the drawer's count") {
    // §7.7's finding: the worker reports the connector as RUNNING and its sink task as dead. An operator
    // shown only the connector's own state is told everything is fine.
    val partly = connector("RUNNING", List(task(0, "RUNNING"), task(1, "FAILED", Some("boom"))))

    assert(partly.isFailed)
    assertEquals(partly.reason, Some("boom"))
  }

  test("the connector's own trace wins over its tasks', and the failed tasks are read in id order") {
    // **The rule this packet owns**, and the fixture is the half of it that was missing. The tasks were
    // `[2, 1]`, where `sortBy(_.id.value)` and `reverse` produce the same list, so replacing the sort with
    // `tasks.reverse` left all 129 cases green and `reason`'s own promise — *"in task-id order, so that two
    // screens reading one document cannot pick different tasks"* — was held by nothing.
    //
    // Three tasks in document order `[2, 1, 3]` separate all three candidate readings, which is what a
    // fixture has to do to be a gate: sorted picks task 1, the worker's own order picks task 2, and
    // reversed picks task 3. A worker is under no obligation to list tasks in id order — `ConnectHttp`
    // sorts them for this reason — and the card's sentence must not depend on which of the three the
    // document happened to be in.
    val unordered = List(
      task(2, "FAILED", Some("task 2 said")),
      task(1, "FAILED", Some("task 1 said")),
      task(3, "FAILED", Some("task 3 said"))
    )

    val bad = connector("FAILED", unordered, trace = Some("the connector configuration is invalid"))

    assertEquals(bad.reason, Some("the connector configuration is invalid"))
    assertEquals(bad.copy(trace = None).reason, Some("task 1 said"))
  }

  test("a task that is not failed lends no reason, however loud the trace it kept") {
    // The other half of `reason`'s sentence — *"the first **failed** task's reason, in task-id order"* —
    // and the half the id-order case above cannot reach, because every task in that fixture is failed.
    // W8-02 closed the `sortBy` half of this one expression and left the `filter` half measured by
    // nothing: dropping `.filter(_.state.isFailed)` kept all 138 connect cases green.
    //
    // A RUNNING task carrying a `trace` is a document a worker really sends. Connect keeps the trace of a
    // task that failed and was restarted, so the trace outlives the failure it describes. Read as the
    // connector's reason it prints a fault the operator already cleared as the live one, underneath a red
    // pill that came from a different task entirely — and [[ConnectorTask.reason]]'s own promise is
    // *"never a reason invented"*.
    //
    // Task 1 sorts first, so the filter is the only thing standing between the stale trace and the card.
    // The id-order case beside it stays green under the same mutation, which is why this is its own case.
    val stale = List(
      task(1, "RUNNING", Some("stale trace from a restart")),
      task(2, "FAILED", Some("task 2 said"))
    )

    assertEquals(connector("RUNNING", stale).reason, Some("task 2 said"))
  }

  test("a healthy connector has no reason at all") {
    assertEquals(connector("RUNNING", List(task(0, "RUNNING"))).reason, None)
    assert(!connector("RUNNING", List(task(0, "RUNNING"))).isFailed)
  }

  test("a running connector with a stale connector-level trace has no reason when healthy") {
    val healthyWithStaleTrace =
      connector("RUNNING", List(task(0, "RUNNING")), trace = Some("stale connector trace from restart"))

    assert(!healthyWithStaleTrace.isFailed)
    assertEquals(healthyWithStaleTrace.reason, None)
  }

  test("a running connector with a stale connector-level trace falls through to the first failed task") {
    val tasks = List(
      task(2, "FAILED", Some("task 2 live failure")),
      task(1, "FAILED", Some("task 1 live failure"))
    )
    val runningWithFailedTask =
      connector("RUNNING", tasks, trace = Some("stale connector trace from earlier config error"))

    assert(runningWithFailedTask.isFailed)
    assertEquals(runningWithFailedTask.reason, Some("task 1 live failure"))
  }

  test("facts with an unreadable connector say so rather than reporting a shorter list") {
    // `unreadable` is read directly, here and on the wire. `ConnectorFacts.partial` used to wrap this
    // expression and had no production caller — `ConnectMapping.worker` puts the list itself in
    // `ConnectorsDto` — so it was deleted rather than kept as a declaration only a test uses.
    val facts = ConnectorFacts(List(connector("RUNNING", Nil)), List("elastic-sink"))

    assertEquals(facts.unreadable, List("elastic-sink"))
    assertEquals(ConnectorFacts.complete(facts.connectors).unreadable, Nil)
  }

  test("the three operations spell their audit names the way a MutationKind spells one") {
    // Dotted, lower case, most general segment first — so the day `MutationKind` grows these cases,
    // nothing that reads the audit trail has to change. `MutationKindGapSuite` is the other half.
    assertEquals(
      ConnectorOperation.values.map(_.operation).toList,
      List("connect.connector.pause", "connect.connector.resume", "connect.connector.restart")
    )
    assert(ConnectorOperation.values.forall(op => op.operation == op.operation.toLowerCase))
    // `wire` is the worker's own verb and is what `ConnectHttp.operate` builds each path from. There is no
    // `fromWire` any more: the routes bind one operation per endpoint statically, so nothing in the product
    // ever parsed one out of a string and the parser had only this line reading it.
    assertEquals(ConnectorOperation.values.map(_.wire).toList, List("pause", "resume", "restart"))
  }

  test("ConnectorNames.parseSegment accepts valid names and rejects unsafe path segments") {
    assertEquals(ConnectorNames.parseSegment("elastic-sink").map(_.value), Right("elastic-sink"))
    assertEquals(ConnectorNames.parseSegment("orders.v1-sink").map(_.value), Right("orders.v1-sink"))

    val invalid = List(
      "",
      "   ",
      "c" * 256,
      ".",
      "..",
      " . ",
      " .. ",
      "../admin",
      "a/b",
      "a\\b",
      "a?expand=status",
      "a#frag",
      "a\u0000b",
      "a\nb",
      "a\u007fb",
      "a\u0080b",
      "a\u0085b",
      "a\u009fb",
      "a\u2028b",
      "a\u2029b"
    )

    invalid.foreach { raw =>
      ConnectorNames.parseSegment(raw, "customField") match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation, clue = raw)
          assertEquals(error.details.flatMap(_.field), List("customField"), clue = raw)
        case Right(accepted) => fail(s"expected parseSegment rejection for '$raw', got $accepted")
      }
      ConnectorNames.parseConnectName(raw, "customConnect") match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation, clue = raw)
          assertEquals(error.details.flatMap(_.field), List("customConnect"), clue = raw)
        case Right(accepted) => fail(s"expected parseConnectName rejection for '$raw', got $accepted")
      }
    }

    assertEquals(ConnectorNames.parseConnectName("payments").map(_.value), Right("payments"))
    assertEquals(ConnectorNames.parseConnectName("connect.eu-1").map(_.value), Right("connect.eu-1"))

    val overlongCanary = "secret-canary-" + ("z" * 300)
    List(
      ConnectorNames.parseSegment(overlongCanary),
      ConnectorNames.parseConnectName(overlongCanary)
    ).foreach {
      case Left(error) =>
        assert(!error.message.contains("secret-canary"), error.message)
        assert(
          error.details.forall(_.restrictions.forall(!_.contains("secret-canary"))),
          error.details.toString
        )
        assert(error.message.contains(s"${overlongCanary.length} characters"), error.message)
      case Right(accepted) => fail(s"expected overlong rejection, got $accepted")
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Properties: the rules above, over connectors nobody wrote by hand
  // -----------------------------------------------------------------------------------------------

  /** The documented words in every capitalisation a worker has been seen to use, plus words KUI never heard.
    */
  private val stateGen: Gen[ConnectorState] =
    Gen
      .oneOf(
        Gen.oneOf("RUNNING", "Running", "running", "FAILED", "Failed", "failed"),
        Gen.oneOf("PAUSED", "RESTARTING", "UNASSIGNED", "STOPPED", "DESTROYED", ""),
        Arbitrary.arbitrary[String]
      )
      .map(ConnectorState(_))

  /** Traces with leading blank lines and indentation, because the reason is the first *non-blank* line. */
  private val traceGen: Gen[Option[String]] =
    Gen.option(
      Gen
        .listOf(Gen.oneOf(Gen.const(""), Gen.const("  "), Gen.alphaNumStr, Gen.asciiPrintableStr))
        .map(_.mkString("\n"))
    )

  private def taskGen(id: Int): Gen[ConnectorTask] =
    for {
      state <- stateGen
      workerId <- Gen.option(Gen.alphaNumStr)
      trace <- traceGen
    } yield ConnectorTask(TaskId.unsafe(id), state, workerId, trace)

  /** Task ids are distinct, as a worker's status document makes them: ordering by id is only total then. */
  private val tasksGen: Gen[List[ConnectorTask]] =
    Gen
      .listOf(Gen.choose(0, 32))
      .map(_.distinct)
      .flatMap(ids => Gen.sequence[List[ConnectorTask], ConnectorTask](ids.map(taskGen)))

  private val connectorGen: Gen[Connector] =
    for {
      state <- stateGen
      trace <- traceGen
      tasks <- tasksGen
    } yield Connector(
      connect = payments,
      name = ConnectorName.unsafe("orders-sink"),
      kind = ConnectorKind.Sink,
      state = state,
      workerId = Some("10.0.0.1:8083"),
      trace = trace,
      tasks = tasks
    )

  property("the running figure is never negative and never more than the tasks there are") {
    forAll(connectorGen) { connector =>
      assertEquals(connector.taskCount, connector.tasks.size)
      assert(clue(connector.runningTasks) >= 0)
      assert(clue(connector.runningTasks) <= clue(connector.taskCount))
    }
  }

  property("a connector is failed exactly when it or one of its tasks says FAILED, in any capitalisation") {
    forAll(connectorGen) { connector =>
      val said = connector.state.wire.equalsIgnoreCase("FAILED") ||
        connector.tasks.exists(_.state.wire.equalsIgnoreCase("FAILED"))

      assertEquals(connector.isFailed, said)
    }
  }

  property("the order the worker listed the tasks in changes neither the reason nor the figures") {
    forAll(connectorGen, Arbitrary.arbitrary[Long]) { (connector, seed) =>
      val shuffled = connector.copy(tasks = new scala.util.Random(seed).shuffle(connector.tasks))

      assertEquals(shuffled.reason, connector.reason)
      assertEquals(shuffled.isFailed, connector.isFailed)
      assertEquals(shuffled.runningTasks, connector.runningTasks)
    }
  }

  property("a healthy connector never surfaces a reason even when stale traces are present") {
    forAll(connectorGen) { connector =>
      if !connector.isFailed then assertEquals(connector.reason, None)
    }
  }
}
