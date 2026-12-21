package kui.message.infrastructure

import cats.effect.kernel.Resource
import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref}

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.serde.{SerdeName, Target}
import kui.kernel.{ClusterId, TopicName}
import kui.serde.{
  ClusterSerdes,
  DeserializeFailure,
  DeserializeResult,
  Deserializer,
  RawHeader,
  SchemaDescription,
  Serde,
  SerdeDescription,
  SerdeFactory,
  SerdeMetrics,
  SerdeParameter,
  SerdeProfile,
  SerdeResolution,
  SerializeFailure,
  SerializeFailureReason,
  Serializer,
  SimpleSerde
}
import kui.testkit.KuiIOSuite

/** Which sentence a record's marker carries when a decode did not go the way the operator configured.
  *
  * `ClusterSerdeSource` shipped with no suite: it is reachable only through a browse, and a browse suite
  * asserts records rather than markers. Two mutations were applied one at a time against
  * `./mill services.message.__.test`, each leaving it at 204/204 green — reversing the precedence of the
  * skipped-serde note over the fallback's own complaint, and dropping the `requested.isDefined` guard that
  * keeps the note off a decode the caller explicitly asked for. Both are about one sentence on one row, and
  * that sentence is the only thing that tells an operator whether to go and look at their registry or at
  * their data.
  *
  * The serdes here are built through `ClusterSerdes.resource` from a factory that fails the way a
  * schema-registry serde fails when the registry is down, so the arrangement is the product's own rather than
  * a hand-written stand-in for it.
  */
final class ClusterSerdeSourceSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod")
  private val topic: TopicName = TopicName.unsafe("orders.v1")
  private val registry: SerdeName = SerdeName.unsafe("SchemaRegistry")

  private val Unreachable: String = "the schema registry could not be reached"

  /** Bytes no serde claims and the cluster's configured default cannot read: a lone UTF-8 continuation byte.
    * Auto-detection asks each serde whether the bytes are its own before configuration is consulted, so a
    * payload every serde recognises would never reach the fall-through this case is about.
    */
  private val NotUtf8: Array[Byte] = Array(0xc3.toByte, 0x28.toByte)

  /** A configured serde that cannot be built, which is what a registry being down looks like from here. */
  private val brokenFactory: SerdeFactory[IO] = new SerdeFactory[IO] {
    def name: SerdeName = registry
    def describe: SerdeDescription =
      SerdeDescription(registry, "A registry that is not answering", coveredByIntegrationTest = false)
    def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
      Resource.pure(Left(Unreachable))
  }

  /** `orders.v1`'s values are configured to use the registry serde; the cluster default is `Json`.
    *
    * Both matter: the pattern is what `unavailableChoice` reports, and the default is what resolution falls
    * through to once the pattern's serde turns out not to be usable.
    */
  private val profile: SerdeProfile = SerdeProfile(
    cluster = cluster,
    version = 1L,
    rules = SerdeResolution.Rules(
      patterns = List(SerdeResolution.PatternRule("orders\\..*".r, registry, Target.Value)),
      defaultKey = None,
      defaultValue = Some(SerdeName.Json)
    ),
    properties = Map.empty
  )

  private def sourceOver(use: ClusterSerdeSource[IO] => IO[Unit]): IO[Unit] =
    ClusterSerdes
      .resource[IO](profile, List(brokenFactory))
      .use(serdes => use(new ClusterSerdeSource[IO](Map(cluster -> serdes))))

  test("the serde that could not be used is what the row says, not what the fallback complained about") {
    /*
     * The precedence the file argues for in a paragraph: "the SchemaRegistry serde is configured for this
     * topic and could not be used - the registry could not be reached" names the thing an operator can
     * fix, while the decode failure underneath it describes the consequence and points at the data. Both
     * are present on this record — the configured serde is unusable *and* the serde resolution fell
     * through to cannot read these bytes — and only the first is worth showing.
     */
    sourceOver { source =>
      source
        .decode(cluster, topic, Target.Value, requested = None, bytes = Some(NotUtf8))
        .map { (decoded, marker) =>
          val expected =
            s"the SchemaRegistry serde is configured for this topic and could not be used: $Unreachable"

          assertEquals(marker, Some(expected))
          // The record is still shown: a decode never fails a browse, which is the promise this whole
          // class exists to keep.
          assertEquals(decoded.text.isEmpty, false)
        }
    }
  }

  test("a caller who named a serde is not also told about the one they overrode") {
    /*
     * The `requested.isDefined` guard. An explicit choice that cannot be honoured is refused by `resolve`
     * with its own message, so adding the configured-serde note as well says the same thing twice — and
     * when the explicit choice *worked*, as here, the note is not merely redundant but wrong: it reports
     * a problem with a serde this record was deliberately not decoded with.
     */
    sourceOver { source =>
      source
        .decode(
          cluster,
          topic,
          Target.Value,
          requested = Some(SerdeName.Json),
          bytes = Some("""{"id":"7"}""".getBytes("UTF-8"))
        )
        .map { (decoded, marker) =>
          assertEquals(marker, None)
          assertEquals(decoded.serde, SerdeName.Json)
        }
    }
  }

  /** A stand-in for the registry serde once its registry answers: it claims payloads that start with the
    * Confluent magic byte, which is what auto-detection asks it, and decodes/encodes them with the 5-byte
    * wire header.
    */
  private object RecoveredRegistry extends SimpleSerde[IO] {
    val name: SerdeName = registry
    val summary: String = "A registry that is answering again"
    def decode(headers: List[RawHeader], bytes: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
      Right(DeserializeResult.json("""{"id":"o-1"}"""))
    def encode(input: String, headers: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
      Right(Array[Byte](0, 0, 0, 0, 11) ++ input.getBytes("UTF-8"))
    def claims(sample: Array[Byte]): Boolean = sample.headOption.contains(0.toByte)
  }

  /** Down when the cluster is built, answering from the first rebuild on. A fresh one per call, so its build
    * count belongs to one case.
    */
  private def recoveringFactory(): SerdeFactory[IO] = new SerdeFactory[IO] {
    def name: SerdeName = registry
    def describe: SerdeDescription =
      SerdeDescription(registry, "A registry that comes back", coveredByIntegrationTest = false)
    private val builds = new java.util.concurrent.atomic.AtomicInteger(0)
    def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
      Resource.eval(IO(builds.incrementAndGet())).map { build =>
        if build == 1 then Left(Unreachable) else Right(RecoveredRegistry)
      }
  }

  test("a registry that recovers decodes the topic again and the note about it goes away, with no restart") {
    /*
     * Both reads this class makes of the serdes have to see the recovery. Reading the startup snapshot for
     * either one leaves a recovered registry out of auto-detection — so its records keep rendering through
     * a built-in — or keeps telling the user the registry "could not be used" when it can. The plain JSON
     * record is the second half: the registry does not claim it, so a built-in decodes it either way, and
     * only the note says whether the registry is still believed to be down.
     */
    val framed: Array[Byte] = Array[Byte](0, 0, 0, 0, 11) ++ "o-1".getBytes("UTF-8")
    val plain: Array[Byte] = """{"id":7}""".getBytes("UTF-8")

    val program = ClusterSerdes.resource[IO](profile, List(recoveringFactory())).use { serdes =>
      val source = new ClusterSerdeSource[IO](Map(cluster -> serdes))
      for {
        before <- source.decode(cluster, topic, Target.Value, requested = None, bytes = Some(framed))
        _ <- IO.sleep(ClusterSerdes.DefaultRetryAfter)
        after <- source.decode(cluster, topic, Target.Value, requested = None, bytes = Some(framed))
        unclaimed <- source.decode(cluster, topic, Target.Value, requested = None, bytes = Some(plain))
      } yield (before, after, unclaimed)
    }

    TestControl.executeEmbed(program).map { (before, after, unclaimed) =>
      assertEquals(
        before._2,
        Some(s"the SchemaRegistry serde is configured for this topic and could not be used: $Unreachable")
      )
      assertNotEquals(before._1.serde, registry)

      assertEquals(after._1.serde, registry, "the recovered registry was not auto-detected")
      assertEquals(after._1.text, """{"id":"o-1"}""")
      assertEquals(after._2, None, "the record still says the registry could not be used")

      assertEquals(unclaimed._1.serde, SerdeName.Json)
      assertEquals(unclaimed._2, None, "a recovered registry is still reported as down")
    }
  }

  private def failingSerializerFactory(failure: SerializeFailure): SerdeFactory[IO] =
    new SerdeFactory[IO] {
      def name: SerdeName = failure.serde
      def describe: SerdeDescription =
        SerdeDescription(failure.serde, "Test serde", coveredByIntegrationTest = false)
      def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
        Resource.pure(
          Right(new Serde[IO] {
            def name: SerdeName = failure.serde
            def describe: SerdeDescription =
              SerdeDescription(failure.serde, "Test serde", coveredByIntegrationTest = false)
            def canDeserialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
            def canSerialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(true)
            def preferable(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
            def schema(topic: TopicName, target: Target): IO[Option[SchemaDescription]] = IO.pure(None)
            def parameters(topic: TopicName, target: Target): IO[List[SerdeParameter]] = IO.pure(Nil)
            def deserializer(topic: TopicName, target: Target): IO[Deserializer[IO]] =
              IO.raiseError(new AssertionError("unexpected deserializer call"))
            def serializer(
                topic: TopicName,
                target: Target,
                params: Map[String, String]
            ): IO[Serializer[IO]] =
              IO.pure(new Serializer[IO] {
                def serde: SerdeName = failure.serde
                def serialize(
                    input: String,
                    headers: List[RawHeader]
                ): IO[Either[SerializeFailure, Array[Byte]]] = IO.pure(Left(failure))
              })
          })
        )
    }

  private def recordingMetrics(
      recorded: Ref[IO, List[(SerdeName, TopicName, SerializeFailureReason)]]
  ): SerdeMetrics[IO] = new SerdeMetrics[IO] {
    def deserializeFailed(serde: SerdeName, target: Target, topic: TopicName): IO[Unit] = IO.unit
    def autodetected(serde: SerdeName): IO[Unit] = IO.unit
    def serializeFailed(serde: SerdeName, topic: TopicName, reason: SerializeFailureReason): IO[Unit] =
      recorded.update(_ :+ (serde, topic, reason))
  }

  /** Deserialize-side metrics that remember what they were told, and can be made to fail. */
  private def decodeMetrics(
      failed: Ref[IO, List[(SerdeName, Target, TopicName)]],
      detected: Ref[IO, List[SerdeName]],
      broken: Boolean = false
  ): SerdeMetrics[IO] = new SerdeMetrics[IO] {
    private def orFail(write: IO[Unit]): IO[Unit] =
      if broken then IO.raiseError(new IllegalStateException("metrics backend down")) else write
    def deserializeFailed(serde: SerdeName, target: Target, topic: TopicName): IO[Unit] =
      orFail(failed.update(_ :+ (serde, target, topic)))
    def autodetected(serde: SerdeName): IO[Unit] = orFail(detected.update(_ :+ serde))
    def serializeFailed(serde: SerdeName, topic: TopicName, reason: SerializeFailureReason): IO[Unit] =
      orFail(IO.unit)
  }

  test("a decode that fell back to the fallback counts a deserialize failure against the intended serde") {
    for {
      failed <- Ref.of[IO, List[(SerdeName, Target, TopicName)]](Nil)
      detected <- Ref.of[IO, List[SerdeName]](Nil)
      _ <- ClusterSerdes.resource[IO](profile, List(brokenFactory)).use { serdes =>
        new ClusterSerdeSource[IO](Map(cluster -> serdes), decodeMetrics(failed, detected))
          .decode(cluster, topic, Target.Value, requested = None, bytes = Some(NotUtf8))
          .void
      }
      failures <- failed.get
      detections <- detected.get
    } yield {
      assertEquals(failures, List((SerdeName.Json, Target.Value, topic)))
      assertEquals(detections, Nil, clue = "no serde claimed these bytes")
    }
  }

  test("a payload claimed by auto-detection counts as autodetected and not as a failure") {
    for {
      failed <- Ref.of[IO, List[(SerdeName, Target, TopicName)]](Nil)
      detected <- Ref.of[IO, List[SerdeName]](Nil)
      decoded <- ClusterSerdes.resource[IO](profile, List(brokenFactory)).use { serdes =>
        new ClusterSerdeSource[IO](Map(cluster -> serdes), decodeMetrics(failed, detected))
          .decode(
            cluster,
            topic,
            Target.Value,
            requested = None,
            bytes = Some("""{"id":7}""".getBytes("UTF-8"))
          )
      }
      failures <- failed.get
      detections <- detected.get
    } yield {
      assertEquals(failures, Nil)
      assertEquals(detections, List(decoded._1.serde))
    }
  }

  test("a metrics backend that fails never fails the decode") {
    for {
      failed <- Ref.of[IO, List[(SerdeName, Target, TopicName)]](Nil)
      detected <- Ref.of[IO, List[SerdeName]](Nil)
      outcome <- ClusterSerdes.resource[IO](profile, List(brokenFactory)).use { serdes =>
        new ClusterSerdeSource[IO](Map(cluster -> serdes), decodeMetrics(failed, detected, broken = true))
          .decode(cluster, topic, Target.Value, requested = None, bytes = Some(NotUtf8))
          .attempt
      }
    } yield assert(outcome.isRight, s"a broken counter failed the decode: $outcome")
  }

  test("decode distinguishes absent null payloads from present zero-byte empty payloads") {
    sourceOver { source =>
      for {
        absent <- source.decode(
          cluster,
          topic,
          Target.Value,
          requested = Some(SerdeName.String),
          bytes = None
        )
        empty <- source.decode(
          cluster,
          topic,
          Target.Value,
          requested = Some(SerdeName.String),
          bytes = Some(Array.emptyByteArray)
        )
        refusedAbsent <- source.decode(
          cluster,
          topic,
          Target.Value,
          requested = Some(registry),
          bytes = None
        )
        refusedEmpty <- source.decode(
          cluster,
          topic,
          Target.Value,
          requested = Some(registry),
          bytes = Some(Array.emptyByteArray)
        )
      } yield {
        assertEquals(absent._1.absent, true)
        assertEquals(absent._1.text, "")
        assertEquals(empty._1.absent, false)
        assertEquals(empty._1.text, "")
        assertEquals(refusedAbsent._1.absent, true)
        assertEquals(refusedEmpty._1.absent, false)
      }
    }
  }

  test("serialize preserves typed KuiError taxonomy and records failure reason metrics") {
    val outage = InfrastructureError.Unreachable("schema-registry", "connection refused")
    val cases = List(
      (
        SerializeFailure.registry(registry, outage),
        outage,
        SerializeFailureReason.Registry
      ),
      (
        SerializeFailure.notFound(registry, "missing subject"),
        ApplicationError.Refused(ErrorCode.SchemaNotFound, "missing subject"),
        SerializeFailureReason.Validation
      ),
      (
        SerializeFailure.unsupported(registry, "protobuf writes unsupported"),
        ApplicationError.Refused(ErrorCode.Unsupported, "protobuf writes unsupported"),
        SerializeFailureReason.Encode
      ),
      (
        SerializeFailure.validation(registry, "field 'id' is required"),
        ApplicationError.Invalid("field 'id' is required", Nil),
        SerializeFailureReason.Validation
      ),
      (
        SerializeFailure.encode(registry, "registered schema could not be parsed"),
        ApplicationError.InvalidState("registered schema could not be parsed"),
        SerializeFailureReason.Encode
      ),
      (
        SerializeFailure(registry, "registry unavailable", SerializeFailureReason.Registry, None),
        InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "registry unavailable", Nil),
        SerializeFailureReason.Registry
      )
    )

    cases.foldLeft(IO.unit) { (acc, entry) =>
      val (failure, expectedError, expectedReason) = entry
      acc >> (for {
        recorded <- Ref.of[IO, List[(SerdeName, TopicName, SerializeFailureReason)]](Nil)
        result <- ClusterSerdes
          .resource[IO](profile, List(failingSerializerFactory(failure)))
          .use { serdes =>
            val source = new ClusterSerdeSource[IO](Map(cluster -> serdes), recordingMetrics(recorded))
            source.serialize(cluster, topic, Target.Value, Some(registry), Map.empty, Some("{}"))
          }
        metrics <- recorded.get
      } yield {
        assertEquals(result, Left(expectedError))
        assertEquals(metrics, List((registry, topic, expectedReason)))
      })
    }
  }

  test(
    "decodeWithError attributes refusal, skipped unavailable serde, and decode failure to the failed serde"
  ) {
    sourceOver { source =>
      for {
        // 1. Explicit refusal: requested unavailable registry serde.
        refused <- source.decodeWithError(
          cluster,
          topic,
          Target.Value,
          requested = Some(registry),
          bytes = Some("""{"id":7}""".getBytes("UTF-8"))
        )
        // 2. Skipped unavailable configured serde when fall-through JSON succeeds.
        skippedOnSuccess <- source.decodeWithError(
          cluster,
          topic,
          Target.Value,
          requested = None,
          bytes = Some("""{"id":7}""".getBytes("UTF-8"))
        )
        // 3. Skipped unavailable configured serde when fall-through JSON also fails.
        skippedOnFailure <- source.decodeWithError(
          cluster,
          topic,
          Target.Value,
          requested = None,
          bytes = Some(NotUtf8)
        )
        // 4. Direct decode failure: explicitly requested JSON on invalid bytes.
        directFailure <- source.decodeWithError(
          cluster,
          topic,
          Target.Value,
          requested = Some(SerdeName.Json),
          bytes = Some(NotUtf8)
        )
      } yield {
        assertEquals(refused._1.serde, SerdeName.Fallback)
        assertEquals(refused._2.map(_.target), Some(Target.Value))
        assertEquals(refused._2.map(_.serde), Some(registry))

        assertEquals(skippedOnSuccess._1.serde, SerdeName.Json)
        assertEquals(skippedOnSuccess._2.map(_.target), Some(Target.Value))
        assertEquals(skippedOnSuccess._2.map(_.serde), Some(registry))

        assertEquals(skippedOnFailure._1.serde, SerdeName.Fallback)
        assertEquals(skippedOnFailure._2.map(_.target), Some(Target.Value))
        assertEquals(skippedOnFailure._2.map(_.serde), Some(registry))

        assertEquals(directFailure._1.serde, SerdeName.Fallback)
        assertEquals(directFailure._2.map(_.target), Some(Target.Value))
        assertEquals(directFailure._2.map(_.serde), Some(SerdeName.Json))
      }
    }
  }

  test(
    "autodetection via detectFirst decodes a claimed payload once and preserves metrics and skipped notes"
  ) {
    val countingName = SerdeName.unsafe("CountingProto")
    val magic: Byte = 0x7f.toByte
    val payload: Array[Byte] = Array(magic, 1.toByte, 2.toByte)

    for {
      decodeCalls <- Ref.of[IO, Int](0)
      failed <- Ref.of[IO, List[(SerdeName, Target, TopicName)]](Nil)
      detected <- Ref.of[IO, List[SerdeName]](Nil)
      countingFactory = new SerdeFactory[IO] {
        def name: SerdeName = countingName
        def describe: SerdeDescription =
          SerdeDescription(countingName, "Counting autodetect serde", coveredByIntegrationTest = false)
        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.pure(
            Right(new Serde[IO] with kui.serde.SampleDetector {
              def name: SerdeName = countingName
              def describe: SerdeDescription =
                SerdeDescription(countingName, "Counting autodetect serde", coveredByIntegrationTest = false)
              def canDeserialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(true)
              def canSerialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
              def preferable(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
              def schema(topic: TopicName, target: Target): IO[Option[SchemaDescription]] = IO.pure(None)
              def parameters(topic: TopicName, target: Target): IO[List[SerdeParameter]] = IO.pure(Nil)
              def claims(sample: Array[Byte]): Boolean = sample.headOption.contains(magic)
              def deserializer(topic: TopicName, target: Target): IO[Deserializer[IO]] =
                IO.pure(new Deserializer[IO] {
                  def serde: SerdeName = countingName
                  def deserialize(
                      headers: List[RawHeader],
                      bytes: Array[Byte]
                  ): IO[Either[DeserializeFailure, DeserializeResult]] =
                    decodeCalls.update(_ + 1).as(Right(DeserializeResult.json("""{"decoded":true}""")))
                })
              def serializer(
                  topic: TopicName,
                  target: Target,
                  params: Map[String, String]
              ): IO[Serializer[IO]] =
                IO.raiseError(new AssertionError("unexpected serializer call"))
            })
          )
      }
      result <- ClusterSerdes
        .resource[IO](profile, List(brokenFactory, countingFactory))
        .use { serdes =>
          new ClusterSerdeSource[IO](Map(cluster -> serdes), decodeMetrics(failed, detected))
            .decodeWithError(cluster, topic, Target.Value, requested = None, bytes = Some(payload))
        }
      calls <- decodeCalls.get
      failures <- failed.get
      detections <- detected.get
    } yield {
      assertEquals(calls, 1, "autodetected payload must be decoded once, not re-decoded via withFallback")
      assertEquals(result._1.serde, countingName)
      assertEquals(result._1.text, """{"decoded":true}""")
      assertEquals(result._1.absent, false)
      assertEquals(
        result._2.map(e => (e.target, e.serde)),
        Some((Target.Value, registry)),
        "skipped unavailable configured serde note must still be attached"
      )
      assertEquals(failures, Nil)
      assertEquals(detections, List(countingName))
    }
  }

  test(
    "decode degrades to fallback with class-name-only DecodeError when deserializer construction fails or throws"
  ) {
    import cats.syntax.all.*
    val brokenName = SerdeName.unsafe("BrokenDeser")
    val secretMsg = "https://user:secret@registry.internal:8081/boom"

    def brokenDeserFactory(syncThrow: Boolean): SerdeFactory[IO] =
      new SerdeFactory[IO] {
        def name: SerdeName = brokenName
        def describe: SerdeDescription =
          SerdeDescription(brokenName, "Throws on deserializer()", coveredByIntegrationTest = false)
        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.pure(
            Right(new Serde[IO] {
              def name: SerdeName = brokenName
              def describe: SerdeDescription =
                SerdeDescription(brokenName, "Throws on deserializer()", coveredByIntegrationTest = false)
              def canDeserialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(true)
              def canSerialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
              def preferable(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
              def schema(topic: TopicName, target: Target): IO[Option[SchemaDescription]] = IO.pure(None)
              def parameters(topic: TopicName, target: Target): IO[List[SerdeParameter]] = IO.pure(Nil)
              def deserializer(topic: TopicName, target: Target): IO[Deserializer[IO]] =
                if syncThrow then throw new IllegalStateException(secretMsg)
                else IO.raiseError(new IllegalStateException(secretMsg))
              def serializer(
                  topic: TopicName,
                  target: Target,
                  params: Map[String, String]
              ): IO[Serializer[IO]] =
                IO.raiseError(new AssertionError("unexpected serializer call"))
            })
          )
      }

    List(false, true).traverse_ { syncThrow =>
      for {
        failed <- Ref.of[IO, List[(SerdeName, Target, TopicName)]](Nil)
        detected <- Ref.of[IO, List[SerdeName]](Nil)
        result <- ClusterSerdes
          .resource[IO](profile, List(brokenDeserFactory(syncThrow)))
          .use { serdes =>
            new ClusterSerdeSource[IO](Map(cluster -> serdes), decodeMetrics(failed, detected))
              .decodeWithError(
                cluster,
                topic,
                Target.Value,
                requested = Some(brokenName),
                bytes = Some("hello".getBytes("UTF-8"))
              )
          }
        recordedFailures <- failed.get
      } yield {
        assertEquals(result._1.serde, SerdeName.Fallback)
        assertEquals(result._1.text, "hello")
        assertEquals(
          result._2,
          Some(kui.message.domain.DecodeError(Target.Value, brokenName, "IllegalStateException"))
        )
        assert(!result._2.exists(_.cause.contains(secretMsg)))
        assertEquals(recordedFailures, List((brokenName, Target.Value, topic)))
      }
    }
  }

  test("serialize converts serializer construction and encode exceptions into typed KuiError with metrics") {
    import cats.syntax.all.*
    val brokenName = SerdeName.unsafe("BrokenSer")
    val secretMsg = "https://user:secret@registry.internal:8081/encode-boom"

    enum Mode {
      case SyncFactoryThrow
      case AsyncFactoryFail
      case SyncEncodeThrow
      case AsyncEncodeFail
    }

    def brokenSerFactory(mode: Mode): SerdeFactory[IO] =
      new SerdeFactory[IO] {
        def name: SerdeName = brokenName
        def describe: SerdeDescription =
          SerdeDescription(brokenName, "Failing serializer", coveredByIntegrationTest = false)
        def create(profile: SerdeProfile): Resource[IO, Either[String, Serde[IO]]] =
          Resource.pure(
            Right(new Serde[IO] {
              def name: SerdeName = brokenName
              def describe: SerdeDescription =
                SerdeDescription(brokenName, "Failing serializer", coveredByIntegrationTest = false)
              def canDeserialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
              def canSerialize(topic: TopicName, target: Target): IO[Boolean] = IO.pure(true)
              def preferable(topic: TopicName, target: Target): IO[Boolean] = IO.pure(false)
              def schema(topic: TopicName, target: Target): IO[Option[SchemaDescription]] = IO.pure(None)
              def parameters(topic: TopicName, target: Target): IO[List[SerdeParameter]] = IO.pure(Nil)
              def deserializer(topic: TopicName, target: Target): IO[Deserializer[IO]] =
                IO.raiseError(new AssertionError("unexpected deserializer call"))
              def serializer(
                  topic: TopicName,
                  target: Target,
                  params: Map[String, String]
              ): IO[Serializer[IO]] =
                mode match {
                  case Mode.SyncFactoryThrow => throw new IllegalArgumentException(secretMsg)
                  case Mode.AsyncFactoryFail => IO.raiseError(new IllegalArgumentException(secretMsg))
                  case Mode.SyncEncodeThrow =>
                    IO.pure(new Serializer[IO] {
                      def serde: SerdeName = brokenName
                      def serialize(
                          input: String,
                          headers: List[RawHeader]
                      ): IO[Either[SerializeFailure, Array[Byte]]] =
                        throw new IllegalArgumentException(secretMsg)
                    })
                  case Mode.AsyncEncodeFail =>
                    IO.pure(new Serializer[IO] {
                      def serde: SerdeName = brokenName
                      def serialize(
                          input: String,
                          headers: List[RawHeader]
                      ): IO[Either[SerializeFailure, Array[Byte]]] =
                        IO.raiseError(new IllegalArgumentException(secretMsg))
                    })
                }
            })
          )
      }

    Mode.values.toList.traverse_ { mode =>
      for {
        recorded <- Ref.of[IO, List[(SerdeName, TopicName, SerializeFailureReason)]](Nil)
        result <- ClusterSerdes
          .resource[IO](profile, List(brokenSerFactory(mode)))
          .use { serdes =>
            new ClusterSerdeSource[IO](Map(cluster -> serdes), recordingMetrics(recorded))
              .serialize(cluster, topic, Target.Value, Some(brokenName), Map.empty, Some("{}"))
          }
        metrics <- recorded.get
      } yield {
        assertEquals(result, Left(ApplicationError.InvalidState("IllegalArgumentException")), s"mode=$mode")
        assert(!result.left.exists(_.message.contains(secretMsg)))
        assertEquals(metrics, List((brokenName, topic, SerializeFailureReason.Encode)), s"mode=$mode")
      }
    }
  }

  test(
    "serialize with no explicit serde refuses with SerdeUnavailable when configured SchemaRegistry is down"
  ) {
    for {
      recorded <- Ref.of[IO, List[(SerdeName, TopicName, SerializeFailureReason)]](Nil)
      outcomes <- ClusterSerdes.resource[IO](profile, List(brokenFactory)).use { serdes =>
        val source = new ClusterSerdeSource[IO](Map(cluster -> serdes), recordingMetrics(recorded))
        for {
          implicitProduce <- source.serialize(
            cluster,
            topic,
            Target.Value,
            requested = None,
            properties = Map.empty,
            text = Some("""{"id":"7"}""")
          )
          tombstone <- source.serialize(
            cluster,
            topic,
            Target.Value,
            requested = None,
            properties = Map.empty,
            text = None
          )
          explicitOverride <- source.serialize(
            cluster,
            topic,
            Target.Value,
            requested = Some(SerdeName.Json),
            properties = Map.empty,
            text = Some("""{"id":"7"}""")
          )
        } yield (implicitProduce, tombstone, explicitOverride)
      }
      metrics <- recorded.get
    } yield {
      assertEquals(outcomes._1, Left(InfrastructureError.SerdeUnavailable(registry.value, Unreachable)))
      assertEquals(outcomes._2, Right(None))
      assertEquals(
        outcomes._3.map(_.map(bytes => new String(bytes, "UTF-8"))),
        Right(Some("""{"id":"7"}"""))
      )
      assertEquals(metrics, List((registry, topic, SerializeFailureReason.Registry)))
    }
  }

  test("serialize with no explicit serde recovers once the configured SchemaRegistry comes back") {
    val payload = """{"id":"o-1"}"""
    val expectedFramed = Array[Byte](0, 0, 0, 0, 11) ++ payload.getBytes("UTF-8")

    val program = for {
      recorded <- Ref.of[IO, List[(SerdeName, TopicName, SerializeFailureReason)]](Nil)
      outcomes <- ClusterSerdes.resource[IO](profile, List(recoveringFactory())).use { serdes =>
        val source = new ClusterSerdeSource[IO](Map(cluster -> serdes), recordingMetrics(recorded))
        for {
          before <- source.serialize(cluster, topic, Target.Value, None, Map.empty, Some(payload))
          _ <- IO.sleep(ClusterSerdes.DefaultRetryAfter)
          after <- source.serialize(cluster, topic, Target.Value, None, Map.empty, Some(payload))
        } yield (before, after)
      }
      metrics <- recorded.get
    } yield (outcomes._1, outcomes._2, metrics)

    TestControl.executeEmbed(program).map { case (before, after, metrics) =>
      assertEquals(before, Left(InfrastructureError.SerdeUnavailable(registry.value, Unreachable)))
      assertEquals(after.map(_.map(_.toList)), Right(Some(expectedFramed.toList)))
      assertEquals(metrics, List((registry, topic, SerializeFailureReason.Registry)))
    }
  }

  test(
    "serialize still returns SerdeUnavailable when metrics recording fails on an unavailable configured serde"
  ) {
    val brokenMetrics = new SerdeMetrics[IO] {
      def deserializeFailed(serde: SerdeName, target: Target, topic: TopicName): IO[Unit] = IO.unit
      def autodetected(serde: SerdeName): IO[Unit] = IO.unit
      def serializeFailed(serde: SerdeName, topic: TopicName, reason: SerializeFailureReason): IO[Unit] =
        IO.raiseError(new IllegalStateException("metrics backend down"))
    }

    ClusterSerdes
      .resource[IO](profile, List(brokenFactory))
      .use { serdes =>
        new ClusterSerdeSource[IO](Map(cluster -> serdes), brokenMetrics)
          .serialize(cluster, topic, Target.Value, None, Map.empty, Some("""{"id":"7"}"""))
      }
      .map(result =>
        assertEquals(result, Left(InfrastructureError.SerdeUnavailable(registry.value, Unreachable)))
      )
  }

  test(
    "decode does not acquire fallback deserializer on primary success or tombstone, and preserves properties"
  ) {
    val withPropsName = SerdeName.unsafe("WithProps")
    val withPropsSerde = new Serde[IO] {
      def name: SerdeName = withPropsName
      def describe: SerdeDescription =
        SerdeDescription(withPropsName, "Serde with properties", coveredByIntegrationTest = false)
      def canDeserialize(t: TopicName, target: Target): IO[Boolean] = IO.pure(true)
      def canSerialize(t: TopicName, target: Target): IO[Boolean] = IO.pure(false)
      def preferable(t: TopicName, target: Target): IO[Boolean] = IO.pure(false)
      def schema(t: TopicName, target: Target): IO[Option[SchemaDescription]] = IO.pure(None)
      def parameters(t: TopicName, target: Target): IO[List[SerdeParameter]] = IO.pure(Nil)
      def deserializer(t: TopicName, target: Target): IO[Deserializer[IO]] =
        IO.pure(new Deserializer[IO] {
          def serde: SerdeName = withPropsName
          def deserialize(
              headers: List[RawHeader],
              bytes: Array[Byte]
          ): IO[Either[DeserializeFailure, DeserializeResult]] =
            if bytes.headOption.contains(0x01.toByte) then
              IO.pure(
                Right(
                  DeserializeResult(
                    text = """{"ok":true}""",
                    kind = kui.kernel.serde.PayloadKind.Json,
                    properties = Map(
                      "schemaSubject" -> io.circe.Json.fromString("orders.v1-value"),
                      "schemaId" -> io.circe.Json.fromInt(42)
                    )
                  )
                )
              )
            else IO.pure(Left(DeserializeFailure(withPropsName, "bad magic byte")))
        })
      def serializer(
          t: TopicName,
          target: Target,
          params: Map[String, String]
      ): IO[Serializer[IO]] =
        IO.raiseError(new AssertionError("unexpected serializer call"))
    }

    for {
      fallbackDeserCalls <- Ref.of[IO, Int](0)
      countingFallback = new Serde[IO] {
        private val delegate = kui.serde.FallbackSerde[IO]
        def name: SerdeName = delegate.name
        def describe: SerdeDescription = delegate.describe
        def canDeserialize(t: TopicName, target: Target): IO[Boolean] = delegate.canDeserialize(t, target)
        def canSerialize(t: TopicName, target: Target): IO[Boolean] = delegate.canSerialize(t, target)
        def preferable(t: TopicName, target: Target): IO[Boolean] = delegate.preferable(t, target)
        def schema(t: TopicName, target: Target): IO[Option[SchemaDescription]] = delegate.schema(t, target)
        def parameters(t: TopicName, target: Target): IO[List[SerdeParameter]] =
          delegate.parameters(t, target)
        def deserializer(t: TopicName, target: Target): IO[Deserializer[IO]] =
          fallbackDeserCalls.update(_ + 1) >> delegate.deserializer(t, target)
        def serializer(
            t: TopicName,
            target: Target,
            params: Map[String, String]
        ): IO[Serializer[IO]] = delegate.serializer(t, target, params)
      }
      serdes = new ClusterSerdes[IO] {
        val all: List[Serde[IO]] = List(withPropsSerde)
        def resolve(t: TopicName, target: Target, explicit: Option[SerdeName]) =
          IO.pure(Right(withPropsSerde))
        def suggest(t: TopicName, target: Target, use: kui.kernel.serde.SerdeUse) = IO.pure(Nil)
        def unavailableChoice(t: TopicName, target: Target) = None
        val fallback: Serde[IO] = countingFallback
      }
      source = new ClusterSerdeSource[IO](Map(cluster -> serdes))
      ok <- source.decodeWithError(
        cluster,
        topic,
        Target.Value,
        requested = Some(withPropsName),
        bytes = Some(Array[Byte](0x01))
      )
      tombstone <- source.decodeWithError(
        cluster,
        topic,
        Target.Value,
        requested = Some(withPropsName),
        bytes = None
      )
      callsBeforeFailure <- fallbackDeserCalls.get
      failed <- source.decodeWithError(
        cluster,
        topic,
        Target.Value,
        requested = Some(withPropsName),
        bytes = Some("raw-text".getBytes("UTF-8"))
      )
      callsAfterFailure <- fallbackDeserCalls.get
    } yield {
      assertEquals(ok._1.serde, withPropsName)
      assertEquals(ok._1.properties, Map("schemaSubject" -> "orders.v1-value", "schemaId" -> "42"))
      assertEquals(ok._2, None)
      assertEquals(tombstone._1.absent, true)
      assertEquals(tombstone._1.properties, Map.empty[String, String])
      assertEquals(tombstone._2, None)
      assertEquals(callsBeforeFailure, 0, "fallback deserializer must not be acquired on primary success")
      assertEquals(failed._1.serde, SerdeName.Fallback)
      assertEquals(failed._1.text, "raw-text")
      assertEquals(failed._2.map(_.cause), Some("bad magic byte"))
      assertEquals(callsAfterFailure, 1, "fallback deserializer must be acquired once on primary failure")
    }
  }

  test("choices lists available and unavailable serdes for a known cluster and Nil for an unknown cluster") {
    val unknown = ClusterId.unsafe("missing-cluster")
    sourceOver { source =>
      for {
        knownRead <- source.choices(cluster, topic, Target.Value, kui.kernel.serde.SerdeUse.Deserialize)
        knownWrite <- source.choices(cluster, topic, Target.Value, kui.kernel.serde.SerdeUse.Serialize)
        unknownChoices <- source.choices(unknown, topic, Target.Value, kui.kernel.serde.SerdeUse.Deserialize)
      } yield {
        val readChoices = knownRead.getOrElse(fail(s"expected Right choices, got $knownRead"))
        assert(readChoices.exists(c => c.name == SerdeName.Json && c.available), readChoices.toString)
        val unavailableRow = readChoices.find(_.name == registry)
        assertEquals(unavailableRow.map(_.available), Some(false))
        assertEquals(unavailableRow.flatMap(_.unavailableReason), Some(Unreachable))

        val writeChoices = knownWrite.getOrElse(fail(s"expected Right choices, got $knownWrite"))
        assert(writeChoices.exists(c => c.name == SerdeName.String && c.available), writeChoices.toString)

        assertEquals(unknownChoices, Right(Nil))
      }
    }
  }

  test("unknown cluster returns absent fallback on decodeWithError and Unsupported on serialize") {
    val unknown = ClusterId.unsafe("missing-cluster")
    sourceOver { source =>
      for {
        decoded <- source.decodeWithError(
          unknown,
          topic,
          Target.Value,
          requested = None,
          bytes = Some("hello".getBytes("UTF-8"))
        )
        serialized <- source.serialize(
          unknown,
          topic,
          Target.Value,
          requested = None,
          properties = Map.empty,
          text = Some("hello")
        )
      } yield {
        assertEquals(decoded._1.absent, true)
        assertEquals(decoded._1.serde, SerdeName.Fallback)
        assertEquals(decoded._2, None)
        assertEquals(
          serialized,
          Left(ApplicationError.Unsupported("no serdes are configured for cluster 'missing-cluster'"))
        )
      }
    }
  }

  test("serialize propagates serdes.resolve failures for unknown or unavailable explicit serdes") {
    val nonexistent = SerdeName.unsafe("NoSuchSerde")
    sourceOver { source =>
      for {
        unknownExplicit <- source.serialize(
          cluster,
          topic,
          Target.Value,
          requested = Some(nonexistent),
          properties = Map.empty,
          text = Some("{}")
        )
        unavailableExplicit <- source.serialize(
          cluster,
          topic,
          Target.Value,
          requested = Some(registry),
          properties = Map.empty,
          text = Some("{}")
        )
      } yield {
        assertEquals(unknownExplicit.left.map(_.code), Left(ErrorCode.Unsupported))
        assertEquals(
          unavailableExplicit,
          Left(InfrastructureError.SerdeUnavailable(registry.value, Unreachable))
        )
      }
    }
  }
}
