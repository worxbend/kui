package kui.connect.application

import cats.effect.IO

import kui.connect.domain.{ConnectorFacts, ConnectorOperation}
import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, ConnectorName}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** What the use cases answer, and what they ask the workers before answering it. */
final class ConnectUseCasesSuite extends KuiIOSuite {

  import ConnectRig.*

  private def useCases(
      workers: Map[(ClusterId, kui.kernel.ConnectName), kui.connect.domain.ConnectWorkerPort[IO]],
      sink: ConnectorOperationSink[IO] = ConnectorOperationSink.noop[IO]
  ): IO[ConnectUseCases[IO]] =
    FakeStructuredLogger[IO].map { logger =>
      val source = new Source(workers)
      ConnectUseCases.make[IO](source, MutationGuard.make[IO](source, sink, logger))
    }

  test("a worker that names three connectors and their task states reaches the wire with each task") {
    // The required case, at the layer that assembles the answer. Each connector's *tasks* travel, not a
    // running count computed here: `Connector.runningTasks` is the one place that decides what running
    // means, and the mapping reads it off the domain type.
    val facts = ConnectorFacts.complete(
      List(
        connector("orders-source", tasks = List(task(0, "RUNNING"), task(1, "RUNNING"), task(2, "RUNNING"))),
        connector("elastic-sink", tasks = List(task(0, "RUNNING"), task(1, "FAILED", Some("boom")))),
        connector("archive-sink", state = "PAUSED", tasks = List(task(0, "PAUSED")))
      )
    )

    for {
      worker <- FakeWorker.create(answer = Right(facts))
      other <- FakeWorker.create(answer = Right(ConnectorFacts.complete(Nil)))
      cases <- useCases(Map((cluster, payments) -> worker, (cluster, analytics) -> other))
      answer <- cases.connectors(caller, cluster)
    } yield answer match {
      case Right(ConnectListing.Workers(reports)) =>
        assertEquals(reports.map(_.connect.value), List("payments", "analytics"))

        val read = reports.head.facts.toOption.map(_.connectors).getOrElse(Nil)

        assertEquals(read.map(_.name.value), List("orders-source", "elastic-sink", "archive-sink"))
        assertEquals(
          read.map(_.tasks.map(_.state.wire)),
          List(
            List("RUNNING", "RUNNING", "RUNNING"),
            List("RUNNING", "FAILED"),
            List("PAUSED")
          )
        )
        assertEquals(read.map(_.runningTasks), List(3, 1, 0))
      case other => fail(s"expected a listing over two workers, got $other")
    }
  }

  test("a deployment with no Connect address answers not_configured rather than an empty list") {
    // Required case, application half. The HTTP half — that this is a 200 — is `ConnectRoutesSuite`'s.
    useCases(Map.empty)
      .flatMap(_.connectors(caller, bare))
      .assertEquals(Right(ConnectListing.NotConfigured))
  }

  test("a cluster KUI has never heard of is a failure and not an empty screen") {
    useCases(Map.empty).flatMap(_.connectors(caller, ClusterId.unsafe("nowhere"))).map {
      case Left(error) => assertEquals(error.code, ErrorCode.ClusterNotFound)
      case Right(found) => fail(s"expected a failure, got $found")
    }
  }

  test("a worker that is rebalancing keeps its own row and does not fail the read") {
    // One Connect cluster mid-rebalance must cost one row rather than the screen — the reason the section
    // is per worker. What the row *says* is `ConnectMapping.section`'s decision and is asserted there.
    for {
      answering <- FakeWorker.create()
      cases <- useCases(
        Map(
          (cluster, payments) -> answering,
          (cluster, analytics) -> new FakeWorker(
            Left(rebalancing),
            Right(()),
            answering.asked,
            answering.reads
          )
        )
      )
      answer <- cases.connectors(caller, cluster)
    } yield answer match {
      case Right(ConnectListing.Workers(reports)) =>
        assertEquals(reports.head.facts.map(_.connectors.size), Right(1))
        assertEquals(reports(1).facts.left.map(_.code), Left(ErrorCode.ConnectRebalancing))
      case other => fail(s"expected a listing, got $other")
    }
  }

  test("a Connect cluster that is configured with no client built says so rather than saying nothing") {
    // Configured and unbuilt is a KUI defect; reporting it as "not configured" would hide it behind a
    // screen that looks deliberately switched off.
    useCases(Map.empty).flatMap(_.connectors(caller, cluster)).map {
      case Right(ConnectListing.Workers(reports)) =>
        assertEquals(reports.size, 2)
        assert(reports.forall(_.facts.isLeft))
        assert(
          clue(reports.head.facts.fold(_.message, _.toString)).contains("could not build a client")
        )
      case other => fail(s"expected a listing, got $other")
    }
  }

  test("a restart names the connector the caller asked for, and answers when it was accepted") {
    for {
      worker <- FakeWorker.create()
      cases <- useCases(Map((cluster, payments) -> worker))
      answer <- cases.operate(caller, cluster, payments, elastic, ConnectorOperation.Restart)
      asked <- worker.asked.get
    } yield {
      assertEquals(asked, List((elastic, ConnectorOperation.Restart)))
      assertEquals(answer.map(_.connector), Right(elastic))
      assertEquals(answer.map(_.operation), Right(ConnectorOperation.Restart))
    }
  }

  test("a Connect cluster this deployment does not configure is refused before any worker is asked") {
    for {
      cases <- useCases(Map((cluster, payments) -> new NeverWorker))
      answer <- cases.operate(
        caller,
        cluster,
        kui.kernel.ConnectName.unsafe("ghost"),
        elastic,
        ConnectorOperation.Pause
      )
    } yield answer match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Unsupported)
        assert(clue(error.message).contains("'ghost'"))
      case Right(accepted) => fail(s"expected a refusal, got $accepted")
    }
  }

  test("a worker's own refusal reaches the caller instead of a 200 that says nothing happened") {
    for {
      worker <- FakeWorker.create(accepted = Left(rebalancing))
      cases <- useCases(Map((cluster, payments) -> worker))
      answer <- cases.operate(caller, cluster, payments, elastic, ConnectorOperation.Pause)
    } yield assertEquals(answer.left.map(_.code), Left(ErrorCode.ConnectRebalancing))
  }

  test("a read-only cluster is refused before the worker is called, and the refusal is audited") {
    for {
      sink <- RecordingSink.create
      cases <- useCases(Map((readOnlyCluster, payments) -> new NeverWorker), sink)
      answer <- cases.operate(caller, readOnlyCluster, payments, elastic, ConnectorOperation.Restart)
      written <- sink.written.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(written.map(_.outcome.label), List("refused"))
      assertEquals(written.map(_.resource), List("payments/elastic-sink"))
    }
  }

  test("the connector name in the audit record is the one the RBAC patterns are written against") {
    assertEquals(
      ConnectorOperationRecord.resourceOf(payments, ConnectorName.unsafe("orders-sink")),
      "payments/orders-sink"
    )
  }

  test("operate resolves the cluster profile once instead of re-reading it inside the guard") {
    for {
      lookups <- cats.effect.Ref.of[IO, Int](0)
      worker <- FakeWorker.create()
      logger <- FakeStructuredLogger[IO]
      base = new Source(Map((cluster, payments) -> worker))
      counting = new ClusterConnectSource[IO] {
        def profileOf(id: ClusterId) = lookups.update(_ + 1) *> base.profileOf(id)
        def all = base.all
        def worker(id: ClusterId, connect: kui.kernel.ConnectName) = base.worker(id, connect)
      }
      cases = ConnectUseCases.make[IO](
        counting,
        MutationGuard.make[IO](counting, ConnectorOperationSink.noop[IO], logger)
      )
      answer <- cases.operate(caller, cluster, payments, elastic, ConnectorOperation.Restart)
      count <- lookups.get
    } yield {
      assert(answer.isRight, s"expected success, got $answer")
      assertEquals(count, 1)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Visibility: the read filters by Connect cluster before any worker is asked (ADR-021)
  // -----------------------------------------------------------------------------------------------

  test("a Connect cluster the caller may not see is never asked, and its row is absent") {
    // `NeverWorker` fails the case if it is reached, so this proves the call was not made rather than that
    // its answer was dropped afterwards: a hidden worker's traces are never read on this caller's behalf.
    for {
      analyticsWorker <- FakeWorker.create(
        answer = Right(ConnectorFacts.complete(List(connector("clicks", connect = analytics))))
      )
      cases <- useCases(Map((cluster, payments) -> new NeverWorker, (cluster, analytics) -> analyticsWorker))
      answer <- cases.connectors(caller, cluster, _ == analytics)
      reads <- analyticsWorker.reads.get
    } yield {
      answer match {
        case Right(ConnectListing.Workers(reports)) =>
          assertEquals(reports.map(_.connect), List(analytics))
          assertEquals(
            reports.flatMap(_.facts.toOption.toList.flatMap(_.connectors.map(_.name.value))),
            List("clicks")
          )
        case other => fail(s"expected the analytics row alone, got $other")
      }
      assertEquals(reads, 1)
    }
  }

  test("a caller who may see none of the Connect clusters is answered NotConfigured, and nobody is asked") {
    // Not `Workers(Nil)`, which cannot occur, and not an empty `ok` list, which would say that Connect
    // clusters exist here that this caller may not see.
    useCases(Map((cluster, payments) -> new NeverWorker, (cluster, analytics) -> new NeverWorker))
      .flatMap(_.connectors(caller, cluster, _ => false))
      .assertEquals(Right(ConnectListing.NotConfigured))
  }

  test("a cluster KUI has never heard of is still a failure, whatever the caller may see") {
    useCases(Map.empty).flatMap(_.connectors(caller, ClusterId.unsafe("nowhere"), _ => false)).map {
      case Left(error) => assertEquals(error.code, ErrorCode.ClusterNotFound)
      case Right(found) => fail(s"expected a failure, got $found")
    }
  }

  test("the two-argument read is the filtered read with everything visible, in configuration order") {
    for {
      worker <- FakeWorker.create()
      other <- FakeWorker.create()
      cases <- useCases(Map((cluster, payments) -> worker, (cluster, analytics) -> other))
      unfiltered <- cases.connectors(caller, cluster)
      everything <- cases.connectors(caller, cluster, _ => true)
    } yield {
      assertEquals(unfiltered, everything)
      assertEquals(
        unfiltered.map {
          case ConnectListing.Workers(reports) => reports.map(_.connect)
          case ConnectListing.NotConfigured => Nil
        },
        Right(List(payments, analytics))
      )
    }
  }

  test("an implementation that predates the predicate still hides what the caller may not see") {
    // The trait's default for the three-argument read: it cannot keep a worker from being asked, because
    // only the two-argument read exists to call, but it must never return the hidden row.
    for {
      worker <- FakeWorker.create()
      other <- FakeWorker.create()
      made <- useCases(Map((cluster, payments) -> worker, (cluster, analytics) -> other))
      legacy = new ConnectUseCases[IO] {
        def connectors(principal: kui.security.Principal, id: ClusterId) = made.connectors(principal, id)
        def operate(
            principal: kui.security.Principal,
            id: ClusterId,
            connect: kui.kernel.ConnectName,
            connector: ConnectorName,
            operation: ConnectorOperation
        ) = made.operate(principal, id, connect, connector, operation)
      }
      onlyPayments <- legacy.connectors(caller, cluster, _ == payments)
      nothing <- legacy.connectors(caller, cluster, _ => false)
    } yield {
      assertEquals(
        onlyPayments.map {
          case ConnectListing.Workers(reports) => reports.map(_.connect)
          case ConnectListing.NotConfigured => Nil
        },
        Right(List(payments))
      )
      assertEquals(nothing, Right(ConnectListing.NotConfigured))
    }
  }

  test(
    "connectors and operate use atomic resolve so concurrent removal after profile lookup cannot misclassify as InvalidState"
  ) {
    for {
      worker <- FakeWorker.create()
      logger <- FakeStructuredLogger[IO]
      removed <- cats.effect.Ref.of[IO, Boolean](false)
      base = new Source(Map((cluster, payments) -> worker))
      atomicSource = new ClusterConnectSource[IO] {
        def profileOf(id: ClusterId) = base.profileOf(id)
        def all = base.all
        // Simulate a split worker lookup observing post-removal absence if called separately.
        def worker(id: ClusterId, connect: kui.kernel.ConnectName) = IO.pure(None)
        override def resolve(
            id: ClusterId
        )(using
            monad: cats.Monad[IO]
        ): IO[
          Either[
            kui.kernel.error.KuiError,
            (
                ConnectProfileView,
                kui.kernel.ConnectName => IO[Option[kui.connect.domain.ConnectWorkerPort[IO]]]
            )
          ]
        ] =
          removed.get.flatMap { isRemoved =>
            if isRemoved then
              IO.pure(
                Left(
                  kui.kernel.error.ApplicationError
                    .NotFound("cluster", id.value, ErrorCode.ClusterNotFound)
                )
              )
            else
              base
                .profileOf(id)
                .map(_.map(view => (view, (connect: kui.kernel.ConnectName) => base.worker(id, connect))))
          }
      }
      cases = ConnectUseCases.make[IO](
        atomicSource,
        MutationGuard.make[IO](atomicSource, ConnectorOperationSink.noop[IO], logger)
      )
      listedBeforeRemoval <- cases.connectors(caller, cluster, _ == payments)
      operatedBeforeRemoval <- cases.operate(caller, cluster, payments, elastic, ConnectorOperation.Pause)
      _ <- removed.set(true)
      listedAfterRemoval <- cases.connectors(caller, cluster, _ == payments)
      operatedAfterRemoval <- cases.operate(caller, cluster, payments, elastic, ConnectorOperation.Pause)
    } yield {
      listedBeforeRemoval match {
        case Right(ConnectListing.Workers(reports)) =>
          assertEquals(reports.map(_.facts.isRight), List(true))
        case other => fail(s"expected healthy listing via atomic resolve, got $other")
      }
      assert(
        operatedBeforeRemoval.isRight,
        s"expected operate via atomic resolve to succeed, got $operatedBeforeRemoval"
      )
      assertEquals(listedAfterRemoval.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(operatedAfterRemoval.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }
}
