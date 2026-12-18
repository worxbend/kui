package kui.message.infrastructure

import cats.effect.kernel.Resource
import cats.effect.{IO, Ref}

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.serde.{SerdeName, Target}
import kui.kernel.{ClusterId, TopicName}
import kui.serde.{
  ClusterSerdes,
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
  Serializer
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
}
