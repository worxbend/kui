package kui.serde

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*

import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, TopicName}
import kui.serde.SerdeResolution.{PatternRule, Rules}
import kui.testkit.KuiIOSuite

/** The picker's rows, the per-cluster lifetime, what happens when a configured serde cannot work, and what
  * happens when it can again.
  */
final class ClusterSerdesSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod-eu")
  private val topic: TopicName = TopicName.unsafe("orders-v2")

  /** A stand-in for the Schema-Registry serde: a `Resource` whose release is observable, which either builds
    * or reports why it could not.
    */
  private def factory(
      built: Either[String, Unit],
      closed: Option[Ref[IO, Boolean]] = None
  ): SerdeFactory[IO] = new SerdeFactory[IO] {
    val name: SerdeName = SerdeName.SchemaRegistry
    val describe: SerdeDescription = SerdeDescription(name, "reads Avro through a Schema Registry", false)

    def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
      Resource
        .make(IO.unit)(_ => closed.traverse_(_.set(true)))
        .as(built.map(_ => Registry))
  }

  /** A serde that stands in for the registry-backed one. It can read but not write, which is the real
    * asymmetry: a subject that exists can be read from and a subject that does not cannot be written to.
    */
  private object Registry extends SimpleSerde[IO] {
    val name: SerdeName = SerdeName.SchemaRegistry
    val summary: String = "reads Avro through a Schema Registry"
    def decode(headers: List[RawHeader], bytes: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
      Right(DeserializeResult.json("""{"decoded":true}"""))
    def encode(input: String, headers: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
      encodeFailure("not registered")
    override def canSerialize(t: TopicName, target: Target): IO[Boolean] = IO.pure(false)
    def claims(sample: Array[Byte]): Boolean = false
  }

  private val rules = Rules(
    patterns = List(PatternRule("orders.*".r, SerdeName.SchemaRegistry, Target.Value)),
    defaultKey = None,
    defaultValue = None
  )

  private def serdes(
      factories: List[SerdeFactory[IO]] = Nil,
      profileRules: Rules = Rules.empty
  ): Resource[IO, ClusterSerdes[IO]] =
    ClusterSerdes.resource[IO](SerdeProfile(cluster, 1L, profileRules, Map.empty), factories)

  test("the built-ins are there with no configuration at all") {
    serdes().use { cs =>
      IO {
        assertEquals(cs.all.map(_.name), kui.serde.builtin.BuiltinSerdes.names)
        assertEquals(cs.fallback.name, SerdeName.Fallback)
        assert(!cs.all.map(_.name).contains(SerdeName.Fallback), "the fallback is not a candidate")
      }
    }
  }

  test("a configured serde sorts ahead of the built-ins") {
    // Someone went to the trouble of configuring it, so it is more likely to be what they want than a
    // primitive that is always present.
    serdes(List(factory(Right(())))).use { cs =>
      IO(assertEquals(cs.all.map(_.name).head, SerdeName.SchemaRegistry))
    }
  }

  test("a configured serde that could not be built is named, with its reason") {
    // The fact resolution throws away. Without it a browse of `orders-v2` renders the registry's payloads
    // through the fallback and reports "the payload is not valid UTF-8", which is a description of the
    // fallback's own attempt and points the reader at their data instead of at their registry.
    serdes(List(factory(Left("the registry could not be reached"))), rules).use { cs =>
      IO {
        assertEquals(
          cs.unavailableChoice(topic, Target.Value),
          Some((SerdeName.SchemaRegistry, "the registry could not be reached"))
        )
      }
    }
  }

  test("a configured serde that built fine is not reported as unavailable") {
    serdes(List(factory(Right(()))), rules).use { cs =>
      IO(assertEquals(cs.unavailableChoice(topic, Target.Value), None))
    }
  }

  test("nothing configured for the topic is not a degradation and is not reported") {
    // `String` is the floor of resolution, not a fall-back from something the operator asked for, so
    // there is nothing here to tell anybody about.
    serdes(List(factory(Left("the registry could not be reached"))), rules).use { cs =>
      IO {
        assertEquals(cs.unavailableChoice(TopicName.unsafe("audit-log"), Target.Value), None)
        assertEquals(cs.unavailableChoice(topic, Target.Key), None)
      }
    }
  }

  test("resolve follows the configured pattern") {
    serdes(List(factory(Right(()))), rules).use { cs =>
      cs.resolve(topic, Target.Value, None)
        .map(r => assertEquals(r.map(_.name), Right(SerdeName.SchemaRegistry)))
    }
  }

  test("an explicit choice wins") {
    serdes(List(factory(Right(()))), rules).use { cs =>
      cs.resolve(topic, Target.Value, Some(SerdeName.Hex))
        .map(r => assertEquals(r.map(_.name), Right(SerdeName.Hex)))
    }
  }

  test("suggest marks at most one row preferred, and marks the one resolution would pick") {
    serdes(List(factory(Right(()))), rules).use { cs =>
      cs.suggest(topic, Target.Value, SerdeUse.Deserialize).map { rows =>
        assertEquals(rows.count(_.preferred), 1)
        assertEquals(rows.find(_.preferred).map(_.name), Some(SerdeName.SchemaRegistry))
      }
    }
  }

  test("suggest offers only serdes that can do the thing being asked about") {
    // The stand-in registry serde reads and does not write. Offering it on the produce form would be
    // offering a choice that fails on submit.
    serdes(List(factory(Right(())))).use { cs =>
      for {
        reading <- cs.suggest(topic, Target.Value, SerdeUse.Deserialize)
        writing <- cs.suggest(topic, Target.Value, SerdeUse.Serialize)
      } yield {
        assert(reading.exists(_.name == SerdeName.SchemaRegistry))
        assert(!writing.exists(_.name == SerdeName.SchemaRegistry))
      }
    }
  }

  test("a serde whose backing service is down is listed disabled with a reason, not omitted") {
    // A user who configured Avro and finds Avro simply missing has no way to tell a typo from an outage
    // (ADR-032).
    serdes(List(factory(Left("the schema registry at https://sr:8081 did not answer"))), rules).use { cs =>
      cs.suggest(topic, Target.Value, SerdeUse.Deserialize).map { rows =>
        val row = rows.find(_.name == SerdeName.SchemaRegistry)
        assert(row.isDefined, "the unavailable serde must still be listed")
        assertEquals(row.map(_.available), Some(false))
        assert(row.flatMap(_.unavailableReason).exists(_.contains("did not answer")))
        assertEquals(row.map(_.preferred), Some(false))
      }
    }
  }

  test("an unavailable serde is never chosen implicitly: the browse continues on the fallback path") {
    serdes(List(factory(Left("registry unreachable"))), rules).use { cs =>
      cs.resolve(topic, Target.Value, None).map { resolved =>
        assertEquals(resolved.map(_.name), Right(SerdeName.String))
      }
    }
  }

  test("asking for an unavailable serde by name is KUI-SERDE-UNAVAILABLE, before any stream starts") {
    serdes(List(factory(Left("registry unreachable"))), rules).use { cs =>
      cs.resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry)).map { resolved =>
        assertEquals(resolved.swap.toOption.map(_.code), Some(ErrorCode.SerdeUnavailable))
        assert(resolved.swap.exists(_.message.contains("registry unreachable")))
      }
    }
  }

  test("asking for a serde this cluster never had is a different, non-infrastructure error") {
    // The distinction is load-bearing: ADR-039 reports only infrastructure failures to the capability
    // registry, so a user typing a bad serde name must not dim the message feature for everybody else.
    serdes().use { cs =>
      cs.resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry)).map { resolved =>
        assertEquals(resolved.swap.toOption.map(_.code), Some(ErrorCode.Unsupported))
      }
    }
  }

  test("the resource is closed when it is released, which is what a profile change does") {
    // Without this, a rotated Schema Registry credential is never picked up and every profile edit leaks
    // an HTTP client (ADR-016).
    for {
      closed <- Ref.of[IO, Boolean](false)
      _ <- serdes(List(factory(Right(()), Some(closed)))).use(_ => IO.unit)
      _ <- closed.get.assertEquals(true)
    } yield ()
  }

  test("the registry logs and counts one build per cluster version") {
    for {
      builds <- Ref.of[IO, List[SerdeProfile]](Nil)
      metrics = new SerdeRegistryMetrics[IO] {
        def registryBuilt(profile: SerdeProfile): IO[Unit] = builds.update(_ :+ profile)
      }
      registry = SerdeRegistry[IO](Nil, metrics)
      profile = SerdeProfile.unconfigured(cluster, 7L)
      _ <- registry.forCluster(profile).use(cs => IO(assert(cs.all.nonEmpty)))
      recorded <- builds.get
      _ <- IO(assertEquals(recorded.map(_.version), List(7L)))
    } yield ()
  }

  // ------------------------------------------------------------------ recovery after a failed startup build

  /** A factory whose every build is scripted by attempt number, and whose every allocation is logged.
    *
    * `acquire-n` is logged when attempt `n` allocates and `release-n` when that allocation is released, so a
    * case can say exactly which builds are alive at any moment. The scripted outcome runs *after* the
    * allocation, in a cancelable step, the way a real factory's registry probe runs after its HTTP client is
    * open — which is what lets a case cancel a rebuild midway and watch what it had acquired come back.
    */
  final private case class Scripted(factory: SerdeFactory[IO], events: Ref[IO, Vector[String]])

  private def scripted(script: Int => IO[Either[String, Unit]]): IO[Scripted] =
    for {
      attempts <- Ref.of[IO, Int](0)
      events <- Ref.of[IO, Vector[String]](Vector.empty)
    } yield Scripted(
      new SerdeFactory[IO] {
        val name: SerdeName = SerdeName.SchemaRegistry
        val describe: SerdeDescription = SerdeDescription(name, "reads Avro through a Schema Registry", false)

        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.eval(attempts.updateAndGet(_ + 1)).flatMap { attempt =>
            Resource
              .make(events.update(_ :+ s"acquire-$attempt"))(_ => events.update(_ :+ s"release-$attempt"))
              .evalMap(_ => script(attempt))
              .map(_.map(_ => Registry))
          }
      },
      events
    )

  /** Down at startup, up from the first rebuild on: a registry that was restarted alongside KUI. */
  private val downThenUp: Int => IO[Either[String, Unit]] =
    attempt => IO.pure(if attempt == 1 then Left("registry unreachable") else Right(()))

  private val cooldown: FiniteDuration = ClusterSerdes.DefaultRetryAfter

  private def askForRegistry(cs: ClusterSerdes[IO]): IO[Either[kui.kernel.error.KuiError, Serde[IO]]] =
    cs.resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))

  private def assertUnavailable(
      answer: Either[kui.kernel.error.KuiError, Serde[IO]],
      reason: String
  ): Unit = {
    assertEquals(answer.swap.toOption.map(_.code), Some(ErrorCode.SerdeUnavailable), answer.map(_.name))
    assert(answer.swap.exists(_.message.contains(reason)), answer.swap.map(_.message))
  }

  test("a configured serde that was down at startup is used again once its cooldown has passed") {
    // The defect: one failed startup probe disabled the registry serde for the life of the process, so a
    // registry restarted alongside KUI left every Avro topic on the fallback until KUI was restarted too.
    val program = for {
      probe <- scripted(downThenUp)
      _ <- serdes(List(probe.factory), rules).use { cs =>
        for {
          down <- askForRegistry(cs)
          early <- IO.sleep(cooldown - 1.second) >> askForRegistry(cs)
          eventsEarly <- probe.events.get
          explicit <- IO.sleep(1.second) >> askForRegistry(cs)
          implicitly <- cs.resolve(topic, Target.Value, None)
          choice <- cs.unavailableChoiceF(topic, Target.Value)
          candidates <- cs.allF
          rows <- cs.suggest(topic, Target.Value, SerdeUse.Deserialize)
          _ <- IO {
            assertUnavailable(down, "registry unreachable")
            assertUnavailable(early, "registry unreachable")
            assertEquals(eventsEarly, Vector("acquire-1"), "a rebuild ran before its cooldown had passed")

            assertEquals(explicit.map(_.name), Right(SerdeName.SchemaRegistry))
            assertEquals(
              implicitly.map(_.name),
              Right(SerdeName.SchemaRegistry),
              "the pattern is honoured again"
            )
            assertEquals(choice, None, "a recovered serde is still reported as unusable")
            assertEquals(candidates.map(_.name).headOption, Some(SerdeName.SchemaRegistry))
            val registryRows = rows.filter(_.name == SerdeName.SchemaRegistry)
            assertEquals(registryRows.map(_.available), List(true), "the disabled row outlived the recovery")
            assertEquals(registryRows.map(_.preferred), List(true))

            // The pure members are the documented startup snapshot, and stay it.
            assert(!cs.all.exists(_.name == SerdeName.SchemaRegistry))
            assertEquals(
              cs.unavailableChoice(topic, Target.Value),
              Some((SerdeName.SchemaRegistry, "registry unreachable"))
            )
          }
        } yield ()
      }
    } yield ()

    TestControl.executeEmbed(program)
  }

  test("while one caller rebuilds, every other caller is answered at once and no second rebuild starts") {
    // The rebuild is a registry probe bounded by the upstream's timeout. Making every record of every browse
    // wait for it — or start its own — would turn one slow registry into a stalled message service.
    val slowRebuild = 10.seconds
    val program = for {
      probe <- scripted(attempt =>
        if attempt == 1 then IO.pure(Left("registry unreachable"))
        else IO.sleep(slowRebuild).as(Right(()))
      )
      _ <- serdes(List(probe.factory), rules).use { cs =>
        val ask = askForRegistry(cs).timed
        for {
          _ <- IO.sleep(cooldown)
          rebuilding <- ask.start
          _ <- IO.sleep(1.second)
          others <- List.fill(5)(ask).sequence
          rebuilt <- rebuilding.joinWithNever
          events <- probe.events.get
          _ <- IO {
            others.foreach { (took, answer) =>
              assertEquals(took, 0.seconds, "a caller waited on somebody else's rebuild")
              assertUnavailable(answer, "registry unreachable")
            }
            assertEquals(rebuilt._1, slowRebuild)
            assertEquals(rebuilt._2.map(_.name), Right(SerdeName.SchemaRegistry))
            assertEquals(events, Vector("acquire-1", "acquire-2"), "more than one rebuild ran")
          }
        } yield ()
      }
    } yield ()

    TestControl.executeEmbed(program)
  }

  test(
    "a rebuild that fails again reports its own reason, releases what it built, and waits a full cooldown"
  ) {
    val program = for {
      probe <- scripted {
        case 1 => IO.pure(Left("first outage"))
        case 2 => IO.pure(Left("second outage"))
        case _ => IO.pure(Right(()))
      }
      _ <- serdes(List(probe.factory), rules).use { cs =>
        for {
          again <- IO.sleep(cooldown) >> askForRegistry(cs)
          choice <- cs.unavailableChoiceF(topic, Target.Value)
          afterFailure <- probe.events.get
          soon <- IO.sleep(cooldown - 1.second) >> askForRegistry(cs)
          eventsSoon <- probe.events.get
          later <- IO.sleep(1.second) >> askForRegistry(cs)
          _ <- IO {
            assertUnavailable(again, "second outage")
            assertEquals(choice, Some((SerdeName.SchemaRegistry, "second outage")))
            // Released at once: an allocation that could not build a serde serves nobody.
            assertEquals(afterFailure, Vector("acquire-1", "acquire-2", "release-2"))
            assertUnavailable(soon, "second outage")
            assertEquals(eventsSoon, afterFailure, "a failed rebuild was retried before its cooldown")
            assertEquals(later.map(_.name), Right(SerdeName.SchemaRegistry))
          }
        } yield ()
      }
    } yield ()

    TestControl.executeEmbed(program)
  }

  test("a serde swapped in by a rebuild is released when the cluster's serdes are, exactly once") {
    // Nothing else holds the rebuilt allocation. Without the finalizer every recovered registry leaks an
    // HTTP client and two caches each time a profile change replaces this ClusterSerdes.
    val program = for {
      probe <- scripted(downThenUp)
      recovered <- serdes(List(probe.factory), rules).use(cs => IO.sleep(cooldown) >> cs.allF)
      events <- probe.events.get
    } yield {
      assertEquals(recovered.map(_.name).headOption, Some(SerdeName.SchemaRegistry))
      assertEquals(events, Vector("acquire-1", "acquire-2", "release-2", "release-1"))
    }

    TestControl.executeEmbed(program)
  }

  test(
    "cancelling the caller that is rebuilding releases what it acquired and leaves the serde to the next"
  ) {
    // A browse that is closed mid-rebuild must not take the serde's recovery with it, and must not leave a
    // half-built HTTP client behind.
    val program = for {
      probe <- scripted {
        case 1 => IO.pure(Left("registry unreachable"))
        case 2 => IO.never
        case _ => IO.pure(Right(()))
      }
      _ <- serdes(List(probe.factory), rules).use { cs =>
        for {
          _ <- IO.sleep(cooldown)
          stuck <- askForRegistry(cs).start
          _ <- IO.sleep(1.second)
          _ <- stuck.cancel
          afterCancel <- probe.events.get
          next <- askForRegistry(cs)
          events <- probe.events.get
          _ <- IO {
            assertEquals(afterCancel, Vector("acquire-1", "acquire-2", "release-2"))
            assertEquals(next.map(_.name), Right(SerdeName.SchemaRegistry), "the cancelled claim was kept")
            assertEquals(events, afterCancel :+ "acquire-3")
          }
        } yield ()
      }
    } yield ()

    TestControl.executeEmbed(program)
  }

  test("a factory that throws on a rebuild never fails the caller and keeps the reason it had") {
    val program = for {
      probe <- scripted {
        case 1 => IO.pure(Left("registry unreachable"))
        case 2 => IO.raiseError(new IllegalStateException("factory bug"))
        case _ => IO.pure(Right(()))
      }
      _ <- serdes(List(probe.factory), rules).use { cs =>
        for {
          thrown <- IO.sleep(cooldown) >> askForRegistry(cs).attempt
          implicitly <- cs.resolve(topic, Target.Value, None).attempt
          soon <- askForRegistry(cs)
          events <- probe.events.get
          later <- IO.sleep(cooldown) >> askForRegistry(cs)
          _ <- IO {
            thrown match {
              case Right(answer) => assertUnavailable(answer, "registry unreachable")
              case Left(error) => fail(s"a throwing factory failed the caller: $error")
            }
            assertEquals(implicitly.map(_.map(_.name)), Right(Right(SerdeName.String)))
            assertUnavailable(soon, "registry unreachable")
            assertEquals(
              events,
              Vector("acquire-1", "acquire-2", "release-2"),
              "a throw started a retry loop"
            )
            assertEquals(later.map(_.name), Right(SerdeName.SchemaRegistry))
          }
        } yield ()
      }
    } yield ()

    TestControl.executeEmbed(program)
  }

  test("a rebuild that finishes after the serdes were released releases its own allocation") {
    // The finalizer can only release what has been published, and a rebuild in flight has published
    // nothing yet. Publishing into a closed state would hand an HTTP client to nobody.
    val program = for {
      probe <- scripted(attempt =>
        if attempt == 1 then IO.pure(Left("registry unreachable")) else IO.sleep(10.seconds).as(Right(()))
      )
      outcome <- serdes(List(probe.factory), rules).allocated.flatMap { case (cs, close) =>
        for {
          _ <- IO.sleep(cooldown)
          late <- askForRegistry(cs).start
          _ <- IO.sleep(1.second)
          _ <- close
          atClose <- probe.events.get
          _ <- late.joinWithNever
          events <- probe.events.get
        } yield (atClose, events)
      }
    } yield {
      assertEquals(outcome._1, Vector("acquire-1", "acquire-2", "release-1"))
      assertEquals(outcome._2, outcome._1 :+ "release-2", "a rebuild that outlived its owner leaked")
    }

    TestControl.executeEmbed(program)
  }

  test("an implementation that recovers nothing answers the effectful members with its snapshot") {
    // The defaults that keep a hand-written `ClusterSerdes` compiling after the effectful members were added.
    val fixed: ClusterSerdes[IO] = new ClusterSerdes[IO] {
      val all: List[Serde[IO]] = List(Registry)
      def resolve(t: TopicName, target: Target, explicit: Option[SerdeName]) =
        IO.pure(Right(Registry))
      def suggest(t: TopicName, target: Target, use: SerdeUse): IO[List[SerdeSuggestion]] = IO.pure(Nil)
      def unavailableChoice(t: TopicName, target: Target): Option[(SerdeName, String)] =
        Some((SerdeName.Json, "never built"))
      val fallback: Serde[IO] = FallbackSerde[IO]
    }

    for {
      all <- fixed.allF
      choice <- fixed.unavailableChoiceF(topic, Target.Value)
    } yield {
      assertEquals(all.map(_.name), List(SerdeName.SchemaRegistry))
      assertEquals(choice, Some((SerdeName.Json, "never built")))
    }
  }

  test(
    "a factory that raises an exception at startup degrades to Down, releases partial resources, and recovers"
  ) {
    val secretMessage = "password=hunter2@registry.internal"
    val program = for {
      probe <- scripted {
        case 1 => IO.raiseError(new IllegalStateException(secretMessage))
        case _ => IO.pure(Right(()))
      }
      outcome <- serdes(List(probe.factory), rules).use { cs =>
        for {
          down <- askForRegistry(cs)
          implicitChoice <- cs.resolve(topic, Target.Value, None)
          rows <- cs.suggest(topic, Target.Value, SerdeUse.Deserialize)
          eventsAfterStartup <- probe.events.get
          recovered <- IO.sleep(cooldown) >> askForRegistry(cs)
          eventsAfterRecovery <- probe.events.get
        } yield (down, implicitChoice, rows, eventsAfterStartup, recovered, eventsAfterRecovery)
      }
      finalEvents <- probe.events.get
    } yield (outcome, finalEvents)

    TestControl.executeEmbed(program).map {
      case ((down, implicitChoice, rows, afterStartup, recovered, _), finalEvents) =>
        assertUnavailable(down, "IllegalStateException")
        assert(
          down.swap.exists(!_.message.contains("hunter2")),
          s"startup failure reason leaked exception message: $down"
        )
        assertEquals(implicitChoice.map(_.name), Right(SerdeName.String))
        val disabledRow = rows.find(_.name == SerdeName.SchemaRegistry)
        assertEquals(disabledRow.map(_.available), Some(false))
        assert(disabledRow.flatMap(_.unavailableReason).exists(_.contains("IllegalStateException")))
        assertEquals(
          afterStartup,
          Vector("acquire-1", "release-1"),
          "partial allocation inside a throwing startup factory was not released immediately"
        )
        assertEquals(recovered.map(_.name), Right(SerdeName.SchemaRegistry))
        assertEquals(finalEvents, Vector("acquire-1", "release-1", "acquire-2", "release-2"))
    }
  }

  test(
    "a factory that throws synchronously from create at startup degrades to Down without failing siblings"
  ) {
    val throwingFactory: SerdeFactory[IO] = new SerdeFactory[IO] {
      val name: SerdeName = SerdeName.SchemaRegistry
      val describe: SerdeDescription = SerdeDescription(name, "sync throwing factory", false)
      def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
        throw new IllegalArgumentException("secret-token-xyz")
    }

    serdes(List(throwingFactory), rules).use { cs =>
      for {
        explicit <- askForRegistry(cs)
        fallbackChoice <- cs.resolve(topic, Target.Value, None)
      } yield {
        assertUnavailable(explicit, "IllegalArgumentException")
        assert(
          explicit.swap.exists(!_.message.contains("secret-token-xyz")),
          s"synchronous startup exception message leaked: $explicit"
        )
        assertEquals(fallbackChoice.map(_.name), Right(SerdeName.String))
      }
    }
  }

  test("cooldown gate skips rebuilds until earliest nextRetryAt and honors non-positive retryAfter") {
    val zeroRetryProgram = for {
      probe <- scripted {
        case 1 => IO.pure(Left("down-1"))
        case 2 => IO.pure(Left("down-2"))
        case _ => IO.pure(Right(()))
      }
      _ <- ClusterSerdes
        .resource[IO](SerdeProfile(cluster, 1L, rules, Map.empty), List(probe.factory), Duration.Zero)
        .use { cs =>
          for {
            first <- askForRegistry(cs)
            second <- askForRegistry(cs)
            events <- probe.events.get
            _ <- IO {
              assertUnavailable(first, "down-2")
              assertEquals(second.map(_.name), Right(SerdeName.SchemaRegistry))
              assertEquals(events, Vector("acquire-1", "acquire-2", "release-2", "acquire-3"))
            }
          } yield ()
        }
    } yield ()

    val staggeredProgram = for {
      attemptsA <- Ref.of[IO, Int](0)
      attemptsB <- Ref.of[IO, Int](0)
      serdeA = new SimpleSerde[IO] {
        val name: SerdeName = SerdeName.unsafe("CustomA")
        val summary: String = "custom A"
        def decode(h: List[RawHeader], b: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
          Right(DeserializeResult.text("a"))
        def encode(i: String, h: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
          Right(Array.emptyByteArray)
        def claims(sample: Array[Byte]): Boolean = false
      }
      serdeB = new SimpleSerde[IO] {
        val name: SerdeName = SerdeName.unsafe("CustomB")
        val summary: String = "custom B"
        def decode(h: List[RawHeader], b: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
          Right(DeserializeResult.text("b"))
        def encode(i: String, h: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
          Right(Array.emptyByteArray)
        def claims(sample: Array[Byte]): Boolean = false
      }
      factoryA = new SerdeFactory[IO] {
        val name: SerdeName = serdeA.name
        val describe: SerdeDescription = SerdeDescription(name, "custom A", false)
        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.eval(attemptsA.updateAndGet(_ + 1)).map { n =>
            if n == 1 then Left("a-down") else Right(serdeA)
          }
      }
      factoryB = new SerdeFactory[IO] {
        val name: SerdeName = serdeB.name
        val describe: SerdeDescription = SerdeDescription(name, "custom B", false)
        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.eval(attemptsB.updateAndGet(_ + 1)).evalMap {
            case 1 => IO.pure(Left("b-down-1"))
            case 2 => IO.sleep(10.seconds).as(Left("b-down-2"))
            case _ => IO.pure(Right(serdeB))
          }
      }
      _ <- ClusterSerdes
        .resource[IO](SerdeProfile(cluster, 1L, Rules.empty, Map.empty), List(factoryA, factoryB), cooldown)
        .use { cs =>
          for {
            // Multiple calls during cooldown do not trigger rebuilds.
            _ <- List.fill(10)(cs.allF).sequence
            beforeCooldownA <- attemptsA.get
            beforeCooldownB <- attemptsB.get
            // At t = 30s: both due; A recovers immediately, B takes 10s and fails at t = 40s.
            _ <- IO.sleep(cooldown)
            afterFirst <- cs.allF
            midCooldownB <- attemptsB.get
            // At t = 65s (25s after B failed at t = 40s): still inside B's cooldown.
            _ <- IO.sleep(cooldown - 5.seconds)
            _ <- List.fill(5)(cs.allF).sequence
            stillWaitingB <- attemptsB.get
            // At t = 70s (30s after B failed at t = 40s): B recovers.
            _ <- IO.sleep(5.seconds)
            afterSecond <- cs.allF
            finalA <- attemptsA.get
            finalB <- attemptsB.get
            _ <- IO {
              assertEquals(beforeCooldownA, 1)
              assertEquals(beforeCooldownB, 1)
              assert(afterFirst.exists(_.name == serdeA.name))
              assert(!afterFirst.exists(_.name == serdeB.name))
              assertEquals(midCooldownB, 2)
              assertEquals(stillWaitingB, 2)
              assert(afterSecond.exists(_.name == serdeB.name))
              assertEquals(finalA, 2)
              assertEquals(finalB, 3)
            }
          } yield ()
        }
    } yield ()

    TestControl.executeEmbed(zeroRetryProgram) *> TestControl.executeEmbed(staggeredProgram)
  }

  test(
    "suggest isolates throwing candidates into unavailable rows with redacted reasons while preserving healthy rows"
  ) {
    val secret = "token=top-secret-credential"

    def brokenSerdeFactory(
        serdeName: SerdeName,
        failCanDeserialize: Option[() => IO[Boolean]] = None,
        failCanSerialize: Option[() => IO[Boolean]] = None,
        failSchema: Option[() => IO[Option[SchemaDescription]]] = None,
        failParameters: Option[() => IO[List[SerdeParameter]]] = None
    ): SerdeFactory[IO] = new SerdeFactory[IO] {
      val name: SerdeName = serdeName
      val describe: SerdeDescription = SerdeDescription(name, s"desc-${serdeName.value}", false)
      def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
        Resource.pure(
          Right(new SimpleSerde[IO] {
            val name: SerdeName = serdeName
            val summary: String = s"desc-${serdeName.value}"
            def decode(h: List[RawHeader], b: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
              Right(DeserializeResult.text("unused"))
            def encode(i: String, h: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
              Right(Array.emptyByteArray)
            def claims(sample: Array[Byte]): Boolean = false
            override def canDeserialize(t: TopicName, target: Target): IO[Boolean] =
              failCanDeserialize.fold(IO.pure(true))(_())
            override def canSerialize(t: TopicName, target: Target): IO[Boolean] =
              failCanSerialize.fold(IO.pure(true))(_())
            override def schema(t: TopicName, target: Target): IO[Option[SchemaDescription]] =
              failSchema.fold(IO.pure(None))(_())
            override def parameters(t: TopicName, target: Target): IO[List[SerdeParameter]] =
              failParameters.fold(IO.pure(Nil))(_())
          })
        )
    }

    val badCanDeser = brokenSerdeFactory(
      SerdeName.SchemaRegistry,
      failCanDeserialize = Some(() => throw new IllegalStateException(secret))
    )
    val badCanSer = brokenSerdeFactory(
      SerdeName.unsafe("BadCanSer"),
      failCanSerialize = Some(() => IO.raiseError(new IllegalArgumentException(secret)))
    )
    val badSchema = brokenSerdeFactory(
      SerdeName.unsafe("BadSchema"),
      failSchema = Some(() => IO.raiseError(new IllegalStateException(secret)))
    )
    val badParams = brokenSerdeFactory(
      SerdeName.unsafe("BadParams"),
      failParameters = Some(() => throw new UnsupportedOperationException(secret))
    )

    serdes(List(badCanDeser, badCanSer, badSchema, badParams), rules).use { cs =>
      for {
        readRows <- cs.suggest(topic, Target.Value, SerdeUse.Deserialize)
        writeRows <- cs.suggest(topic, Target.Value, SerdeUse.Serialize)
      } yield {
        // Deserialize: badCanDeser, badSchema, badParams fail; built-ins stay available and String is preferred.
        val readByName = readRows.map(r => r.name -> r).toMap
        assertEquals(readByName(SerdeName.SchemaRegistry).available, false)
        assertEquals(readByName(SerdeName.SchemaRegistry).preferred, false)
        assert(
          readByName(SerdeName.SchemaRegistry).unavailableReason.exists(_.contains("IllegalStateException"))
        )
        assertEquals(readByName(SerdeName.unsafe("BadSchema")).available, false)
        assert(
          readByName(SerdeName.unsafe("BadSchema")).unavailableReason
            .exists(_.contains("IllegalStateException"))
        )
        assertEquals(readByName(SerdeName.unsafe("BadParams")).available, false)
        assert(
          readByName(SerdeName.unsafe("BadParams")).unavailableReason
            .exists(_.contains("UnsupportedOperationException"))
        )
        assertEquals(readRows.count(_.preferred), 1)
        assertEquals(readRows.find(_.preferred).map(_.name), Some(SerdeName.String))
        assert(
          readRows.forall(_.unavailableReason.forall(!_.contains(secret))),
          s"exception message leaked into suggest rows: $readRows"
        )

        // Serialize: badCanSer, badSchema, badParams fail; healthy serdes remain available.
        val writeByName = writeRows.map(r => r.name -> r).toMap
        assertEquals(writeByName(SerdeName.unsafe("BadCanSer")).available, false)
        assert(
          writeByName(SerdeName.unsafe("BadCanSer")).unavailableReason
            .exists(_.contains("IllegalArgumentException"))
        )
        assertEquals(writeByName(SerdeName.unsafe("BadSchema")).available, false)
        assertEquals(writeByName(SerdeName.unsafe("BadParams")).available, false)
        assertEquals(writeRows.count(_.preferred), 1)
        assert(writeByName(SerdeName.String).available)
        assert(
          writeRows.forall(_.unavailableReason.forall(!_.contains(secret))),
          s"exception message leaked into serialize suggest rows: $writeRows"
        )
      }
    }
  }

  test("anonymous exceptions in startup and suggest fall back to 'Exception' without leaking FQCNs") {
    val secret = "secret-anon-credential"
    val anonStartupFactory: SerdeFactory[IO] = new SerdeFactory[IO] {
      val name: SerdeName = SerdeName.SchemaRegistry
      val describe: SerdeDescription = SerdeDescription(name, "anonymous startup thrower", false)
      def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
        Resource.eval(IO.raiseError(new RuntimeException(secret) {}))
    }
    val anonSuggestFactory: SerdeFactory[IO] = new SerdeFactory[IO] {
      val name: SerdeName = SerdeName.unsafe("AnonSuggest")
      val describe: SerdeDescription = SerdeDescription(name, "anonymous suggest thrower", false)
      def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
        Resource.pure(
          Right(new SimpleSerde[IO] {
            val name: SerdeName = SerdeName.unsafe("AnonSuggest")
            val summary: String = "anonymous suggest thrower"
            def decode(h: List[RawHeader], b: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
              Right(DeserializeResult.text("unused"))
            def encode(i: String, h: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
              Right(Array.emptyByteArray)
            def claims(sample: Array[Byte]): Boolean = false
            override def canDeserialize(t: TopicName, target: Target): IO[Boolean] =
              IO.raiseError(new IllegalStateException(secret) {})
          })
        )
    }

    serdes(List(anonStartupFactory, anonSuggestFactory), rules).use { cs =>
      for {
        explicit <- askForRegistry(cs)
        rows <- cs.suggest(topic, Target.Value, SerdeUse.Deserialize)
      } yield {
        assertUnavailable(explicit, "(Exception)")
        val startupReason = explicit.swap.map(_.message).getOrElse("")
        assert(!startupReason.contains("ClusterSerdesSuite"), s"leaked FQCN: $startupReason")
        assert(!startupReason.contains("$anon"), s"leaked anonymous class name: $startupReason")
        assert(!startupReason.contains(secret), s"leaked exception message: $startupReason")

        val suggestReason = rows
          .find(_.name == SerdeName.unsafe("AnonSuggest"))
          .flatMap(_.unavailableReason)
          .getOrElse(fail("expected AnonSuggest unavailable row"))
        assert(suggestReason.contains("(Exception)"), s"expected '(Exception)' in: $suggestReason")
        assert(!suggestReason.contains("ClusterSerdesSuite"), s"leaked FQCN: $suggestReason")
        assert(!suggestReason.contains("$anon"), s"leaked anonymous class name: $suggestReason")
        assert(!suggestReason.contains(secret), s"leaked exception message: $suggestReason")
      }
    }
  }

  test("cancelling a rebuild with two due factories restores both slots without wedging the second") {
    val nameA = SerdeName.unsafe("CustomA")
    val nameB = SerdeName.unsafe("CustomB")

    def customSerde(serdeName: SerdeName): Serde[IO] = new SimpleSerde[IO] {
      val name: SerdeName = serdeName
      val summary: String = s"custom ${serdeName.value}"
      def decode(h: List[RawHeader], b: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
        Right(DeserializeResult.text(serdeName.value))
      def encode(i: String, h: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
        Right(Array.emptyByteArray)
      def claims(sample: Array[Byte]): Boolean = false
    }

    val program = for {
      attemptsA <- Ref.of[IO, Int](0)
      attemptsB <- Ref.of[IO, Int](0)
      events <- Ref.of[IO, Vector[String]](Vector.empty)
      factoryA = new SerdeFactory[IO] {
        val name: SerdeName = nameA
        val describe: SerdeDescription = SerdeDescription(name, "custom A", false)
        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.eval(attemptsA.updateAndGet(_ + 1)).flatMap { attempt =>
            Resource
              .make(events.update(_ :+ s"a-acquire-$attempt"))(_ => events.update(_ :+ s"a-release-$attempt"))
              .evalMap { _ =>
                attempt match {
                  case 1 => IO.pure(Left("a-down"))
                  case 2 => IO.never[Either[String, Serde[IO]]]
                  case _ => IO.pure(Right(customSerde(nameA)))
                }
              }
          }
      }
      factoryB = new SerdeFactory[IO] {
        val name: SerdeName = nameB
        val describe: SerdeDescription = SerdeDescription(name, "custom B", false)
        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.eval(attemptsB.updateAndGet(_ + 1)).flatMap { attempt =>
            Resource
              .make(events.update(_ :+ s"b-acquire-$attempt"))(_ => events.update(_ :+ s"b-release-$attempt"))
              .as(if attempt == 1 then Left("b-down") else Right(customSerde(nameB)))
          }
      }
      outcome <- ClusterSerdes
        .resource[IO](SerdeProfile(cluster, 1L, Rules.empty, Map.empty), List(factoryA, factoryB), cooldown)
        .use { cs =>
          for {
            _ <- IO.sleep(cooldown)
            stuck <- cs.allF.start
            _ <- IO.sleep(1.second)
            _ <- stuck.cancel
            afterCancel <- events.get
            recovered <- cs.allF
            afterRecover <- events.get
          } yield (afterCancel, recovered.map(_.name), afterRecover)
        }
      finalEvents <- events.get
    } yield (outcome, finalEvents)

    TestControl.executeEmbed(program).map { case ((afterCancel, recoveredNames, afterRecover), finalEvents) =>
      assertEquals(afterCancel, Vector("a-acquire-1", "b-acquire-1", "a-acquire-2", "a-release-2"))
      assert(recoveredNames.contains(nameA), s"first factory did not recover: $recoveredNames")
      assert(
        recoveredNames.contains(nameB),
        s"second factory stayed wedged in Slot.Retrying after cancellation: $recoveredNames"
      )
      assertEquals(
        afterRecover,
        Vector("a-acquire-1", "b-acquire-1", "a-acquire-2", "a-release-2", "a-acquire-3", "b-acquire-2")
      )
      assert(finalEvents.contains("a-release-3"), s"rebuilt A was not released: $finalEvents")
      assert(finalEvents.contains("b-release-2"), s"rebuilt B was not released: $finalEvents")
    }
  }

  test("unavailableChoice and unavailableChoiceF skip topic regex evaluation when no serdes are down") {
    val evaluations = new java.util.concurrent.atomic.AtomicInteger(0)
    val countingRegex = new scala.util.matching.Regex("orders.*") {
      override def matches(source: CharSequence): Boolean = {
        val _ = evaluations.incrementAndGet()
        super.matches(source)
      }
    }
    val countingRules = Rules(
      patterns = List(PatternRule(countingRegex, SerdeName.SchemaRegistry, Target.Value)),
      defaultKey = None,
      defaultValue = None
    )

    val healthyCheck = serdes(List(factory(Right(()))), countingRules).use { cs =>
      for {
        syncChoice <- IO(cs.unavailableChoice(topic, Target.Value))
        asyncChoice <- cs.unavailableChoiceF(topic, Target.Value)
        count <- IO(evaluations.get())
      } yield {
        assertEquals(syncChoice, None)
        assertEquals(asyncChoice, None)
        assertEquals(count, 0, "regex must not be evaluated when view.unavailable is empty")
      }
    }

    val recoveryProgram = for {
      probe <- scripted(downThenUp)
      _ <- serdes(List(probe.factory), countingRules).use { cs =>
        for {
          whileDown <- cs.unavailableChoiceF(topic, Target.Value)
          countWhileDown <- IO(evaluations.get())
          _ <- IO.sleep(cooldown)
          _ <- cs.allF
          afterRecovery <- cs.unavailableChoiceF(topic, Target.Value)
          countAfterRecovery <- IO(evaluations.get())
          _ <- IO {
            assertEquals(whileDown, Some((SerdeName.SchemaRegistry, "registry unreachable")))
            assertEquals(countWhileDown, 1)
            assertEquals(afterRecovery, None)
            assertEquals(
              countAfterRecovery,
              1,
              "regex must not be evaluated after all serdes recover"
            )
          }
        } yield ()
      }
    } yield ()

    healthyCheck *> TestControl.executeEmbed(recoveryProgram)
  }
}
