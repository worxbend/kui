package kui.serde.confluent

import cats.effect.Async
import cats.syntax.all.*
import com.networknt.schema.Schema as JsonSchemaDocument
import io.circe.Json

import kui.cache.{BoundedCache, CacheStats, TypedBoundedCache}
import kui.kernel.TopicName
import kui.serde.*

/** A schema, parsed once and reused for every record that names it.
  *
  * Parsing is the expensive half of decoding — an Avro schema of a few hundred fields costs far more to parse
  * than one record costs to read — and a schema id is immutable, so a parsed schema is valid for as long as
  * the process runs. The three cases are the three registry schema languages; `Protobuf` carries the field
  * table `ProtoSchema` parsed out of the registry's `.proto` text, which is where the expense is: the wire
  * format names field *numbers*, so every record has to be read against that table and none of it can be
  * recovered from the bytes.
  */
enum ParsedSchema {
  case Avro(schema: org.apache.avro.Schema)
  case Json(schema: JsonSchemaDocument)
  case Protobuf(schema: ProtoFile)

  private[confluent] lazy val avroCompiled: Option[AvroPayload.Compiled] = this match {
    case ParsedSchema.Avro(schema) => Some(AvroPayload.compile(schema))
    case _ => None
  }
}

/** The Schema-Registry serde: `SerdeName.SchemaRegistry`, as `libs/serde` has always named it.
  *
  * One serde covers all three registry formats rather than three serdes covering one each, because a record
  * does not tell the reader which format it is in — it tells the reader a *schema id*, and the format is a
  * property of the schema the registry returns. A user who had to choose "Avro" or "Protobuf" in the picker
  * would be choosing something the record already decided, and choosing it wrongly half the time.
  *
  * ==What "can this serde read this topic?" means here==
  *
  * Decoding uses the schema id in the record, independently of subject naming. `canDeserialize` therefore
  * describes that capability, while `preferable` discovers the conventional topic subject when no sample is
  * available. Sample-based autodetection verifies both the wire header and a successful by-id decode.
  *
  * ==Subject naming==
  *
  * Topic-level discovery uses `<topic>-key` and `<topic>-value`. By-id decoding also supports records written
  * with RecordNameStrategy or TopicRecordNameStrategy. The `subject` produce parameter overrides the
  * conventional subject for writing.
  */
object SchemaRegistrySerde {

  /** The produce-form parameter that overrides the derived subject.
    *
    * It exists because `TopicNameStrategy` is a convention and not a rule: a team that registered its schema
    * under `orders.v2.OrderPlaced` has a perfectly working topic that this serde would otherwise refuse to
    * write to.
    */
  val SubjectParameter: String = "subject"

  /** Canonical picker summary for [[SerdeName.SchemaRegistry]], shared across [[SchemaRegistrySerde]],
    * [[SchemaRegistrySerdeFactory]], and any disabled factory rows so enabled and disabled picker entries
    * display identical copy.
    */
  val PickerSummary: String =
    "Reads and writes payloads carrying a Confluent Schema Registry header, fetching each record's schema " +
      "from the registry by the id in the record (Avro, JSON Schema and Protobuf)."

  /** Canonical [[SerdeDescription]] for [[SerdeName.SchemaRegistry]]. */
  val Description: SerdeDescription =
    SerdeDescription(SerdeName.SchemaRegistry, PickerSummary, coveredByIntegrationTest = false)

  def apply[F[_]: Async](
      registry: SchemaRegistry[F],
      parsed: TypedBoundedCache[F, java.lang.Integer, String, ParsedSchema]
  ): Serde[F] = new Impl[F](registry, parsed)

  /** Source/binary-compatible overload accepting a plain [[BoundedCache]]. Callers that want single-flight
    * coalescing of typed parse errors should pass a [[TypedBoundedCache]] from [[BoundedCache.makeEither]].
    */
  def apply[F[_]: Async](
      registry: SchemaRegistry[F],
      parsed: BoundedCache[F, java.lang.Integer, ParsedSchema]
  ): Serde[F] = new Impl[F](registry, adaptCache(parsed))

  private def adaptCache[F[_]: Async](
      underlying: BoundedCache[F, java.lang.Integer, ParsedSchema]
  ): TypedBoundedCache[F, java.lang.Integer, String, ParsedSchema] =
    new TypedBoundedCache[F, java.lang.Integer, String, ParsedSchema] {
      def get(key: java.lang.Integer): F[Option[ParsedSchema]] = underlying.get(key)
      def getOrLoad(key: java.lang.Integer)(load: => F[ParsedSchema]): F[ParsedSchema] =
        underlying.getOrLoad(key)(load)
      def getOrLoadEither(key: java.lang.Integer)(
          load: => F[Either[String, ParsedSchema]]
      ): F[Either[String, ParsedSchema]] =
        underlying.get(key).flatMap {
          case Some(cached) => Async[F].pure(Right(cached))
          case None =>
            load.flatTap {
              case Right(value) => underlying.put(key, value)
              case Left(_) => Async[F].unit
            }
        }
      def put(key: java.lang.Integer, value: ParsedSchema): F[Unit] = underlying.put(key, value)
      def invalidate(key: java.lang.Integer): F[Unit] = underlying.invalidate(key)
      def invalidateAll: F[Unit] = underlying.invalidateAll
      def stats: F[CacheStats] = underlying.stats
    }

  final private class Impl[F[_]: Async](
      registry: SchemaRegistry[F],
      parsed: TypedBoundedCache[F, java.lang.Integer, String, ParsedSchema]
  ) extends Serde[F]
      with SampleDetector {

    val name: SerdeName = SerdeName.SchemaRegistry

    val describe: SerdeDescription = SchemaRegistrySerde.Description

    def claims(sample: Array[Byte]): Boolean = WireFormat.looksLikeRegistryPayload(sample)

    private def subjectOf(topic: TopicName, target: Target): String =
      SchemaRegistry.subjectFor(topic.value, target.label)

    /** Whether the topic has a subject. A registry that cannot be reached answers "no" here rather than
      * failing: this question is asked while drawing a picker, and a picker that throws is a screen that does
      * not open. The registry being down is reported through the factory's disabled row instead, which is the
      * one place that can say why.
      */
    private def subjectExists(topic: TopicName, target: Target): F[Boolean] =
      registry.latestForSubject(subjectOf(topic, target)).map(_.fold(_ => false, _.isDefined))

    def canDeserialize(topic: TopicName, target: Target): F[Boolean] = true.pure[F]

    def canSerialize(topic: TopicName, target: Target): F[Boolean] = subjectExists(topic, target)

    /** Topic-level preference is separate from decoding capability.
      *
      * `preferable` is the topic-level recommendation used when there is no sample to look at, and for this
      * serde the topic-level fact — "this topic has a registered schema" — genuinely is the recommendation. A
      * topic with a subject is a topic whose producer is registry-aware. When there *is* a sample,
      * auto-detection uses `claims` instead, which reads the magic byte and is stronger evidence.
      */
    def preferable(topic: TopicName, target: Target): F[Boolean] = subjectExists(topic, target)

    def schema(topic: TopicName, target: Target): F[Option[SchemaDescription]] =
      registry.latestForSubject(subjectOf(topic, target)).map {
        case Left(_) => None
        case Right(None) => None
        // A JSON Schema is already the thing the produce form validates against, so it is its own
        // projection. An Avro or Protobuf schema has no JSON Schema projection yet (SD-004), and `None` is
        // what tells the form to fall back to a free editor while the serializer still validates.
        case Right(Some(found)) =>
          val projection = Option.when(found.schemaType == SchemaType.Json)(found.definition)
          Some(found.describe(projection))
      }

    def parameters(topic: TopicName, target: Target): F[List[SerdeParameter]] =
      List(
        SerdeParameter(
          SubjectParameter,
          "The registry subject to write against. Defaults to the topic name followed by '-key' or " +
            "'-value', which is what a producer using the default TopicNameStrategy registers.",
          required = false,
          default = Some(subjectOf(topic, target))
        )
      ).pure[F]

    def deserializer(topic: TopicName, target: Target): F[Deserializer[F]] =
      (new Deserializer[F] {
        val serde: SerdeName = name

        def deserialize(
            headers: List[RawHeader],
            bytes: Array[Byte]
        ): F[Either[DeserializeFailure, DeserializeResult]] =
          WireFormat.readHeader(bytes) match {
            case Left(why) => fail(why).pure[F]
            case Right(schemaId) => decodeFramed(schemaId, bytes, topic, target)
          }
      }: Deserializer[F]).pure[F]

    private def decodeFramed(
        schemaId: Int,
        bytes: Array[Byte],
        topic: TopicName,
        target: Target
    ): F[Either[DeserializeFailure, DeserializeResult]] =
      registry.schemaById(schemaId).flatMap {
        case Left(error) => fail(error.message).pure[F]
        case Right(found) =>
          decodeBody(found, bytes, WireFormat.HeaderSize, bytes.length - WireFormat.HeaderSize).map(
            _.map(text => enrich(DeserializeResult.json(text), found, topic, target)).leftFlatMap(fail)
          )
      }

    /** The record body as JSON text, or why it could not be read.
      *
      * A JSON Schema record never needs its schema compiled to be read: reading does not validate
      * (`JsonSchemaPayload`), so compiling it would only spend CPU and a cache slot — and would refuse to
      * show a record whose schema uses a dialect or `$ref` the validator cannot resolve, which is exactly the
      * kind of record an operator opens the viewer to look at.
      */
    private def decodeBody(
        found: RegistrySchema,
        bytes: Array[Byte],
        offset: Int,
        length: Int
    ): F[Either[String, String]] =
      if found.schemaType == SchemaType.Json then JsonSchemaPayload.decodeSlice(bytes, offset, length).pure[F]
      else
        parseAndCache(found).map(_.flatMap {
          case avro @ ParsedSchema.Avro(schema) =>
            avro.avroCompiled.getOrElse(AvroPayload.compile(schema)).decode(bytes, offset, length)
          case ParsedSchema.Json(_) => JsonSchemaPayload.decodeSlice(bytes, offset, length)
          case ParsedSchema.Protobuf(schema) =>
            ProtobufPayload.decodeSlice(schema, bytes, offset, offset + length)
        })

    /** What the browser needs in order to link a record to its schema (ADR-035).
      *
      * `{type, id, subject}` and nothing more. The schema *text* is deliberately not here: it would be
      * repeated on every record of a page, and the schema panel already fetches it once through [[schema]].
      */
    private def enrich(
        result: DeserializeResult,
        found: RegistrySchema,
        topic: TopicName,
        target: Target
    ): DeserializeResult =
      result.copy(properties =
        Map(
          "type" -> Json.fromString(found.schemaType.label),
          "id" -> Json.fromInt(found.id),
          "subject" -> Json.fromString(subjectOf(topic, target))
        )
      )

    def serializer(topic: TopicName, target: Target, params: Map[String, String]): F[Serializer[F]] = {
      val subject =
        params.get(SubjectParameter).map(_.trim).filter(_.nonEmpty).getOrElse(subjectOf(topic, target))
      (new Serializer[F] {
        val serde: SerdeName = name

        def serialize(input: String, headers: List[RawHeader]): F[Either[SerializeFailure, Array[Byte]]] =
          registry.latestForSubject(subject).flatMap {
            case Left(error) => Left(SerializeFailure.registry(name, error)).pure[F]
            case Right(None) =>
              Left(
                SerializeFailure.notFound(
                  name,
                  s"the registry has no subject '$subject', so KUI does not know what schema to write this " +
                    s"record against. Register one, or set the '$SubjectParameter' parameter to the subject " +
                    "this topic actually uses"
                )
              ).pure[F]
            case Right(Some(found)) => encodeWith(found, input)
          }
      }: Serializer[F]).pure[F]
    }

    private def encodeWith(
        found: RegistrySchema,
        input: String
    ): F[Either[SerializeFailure, Array[Byte]]] =
      parseAndCache(found).map {
        case Left(why) => Left(SerializeFailure.encode(name, why))
        case Right(ParsedSchema.Avro(schema)) =>
          AvroPayload
            .encode(schema, input)
            .map(WireFormat.frame(found.id, _))
            .leftMap(SerializeFailure.validation(name, _))
        case Right(ParsedSchema.Json(schema)) =>
          JsonSchemaPayload
            .encode(schema, input)
            .map(WireFormat.frame(found.id, _))
            .leftMap(SerializeFailure.validation(name, _))
        case Right(ParsedSchema.Protobuf(_)) =>
          Left(SerializeFailure.unsupported(name, protobufWriteUnsupported(found.id)))
      }

    /** Parses a schema, or returns the one already parsed. Only successes are cached: a schema KUI could not
      * parse is a schema whose failure text has to be re-derived if the registry is ever fixed, and caching
      * the failure would keep showing the old message after a corrected version was registered.
      *
      * Read through `getOrLoadEither`, so a page of five hundred records naming one unseen schema id parses
      * it once rather than once per concurrent record while propagating parse failures as typed `Left` values
      * without caching them.
      */
    private def parseAndCache(found: RegistrySchema): F[Either[String, ParsedSchema]] =
      parsed.getOrLoadEither(java.lang.Integer.valueOf(found.id))(Async[F].delay(parseSchema(found)))

    private def parseSchema(found: RegistrySchema): Either[String, ParsedSchema] =
      found.schemaType match {
        case SchemaType.Avro => AvroPayload.parse(found.definition).map(ParsedSchema.Avro(_))
        case SchemaType.Json => JsonSchemaPayload.parse(found.definition).map(ParsedSchema.Json(_))
        case SchemaType.Protobuf => ProtobufPayload.parse(found.definition).map(ParsedSchema.Protobuf(_))
      }

    /** The half of Protobuf support this module does not have, said plainly.
      *
      * Reading is implemented (`ProtoSchema` and `ProtobufPayload`); writing is not. Encoding needs the
      * reverse of the same table plus the canonical-JSON parsing rules for every scalar type, and getting
      * that subtly wrong writes a malformed record into a topic that outlives the mistake — whereas getting a
      * decode wrong shows one bad row on a screen. A named refusal before the write is the honest behaviour
      * until the encoder is written and tested against real producers.
      */
    private def protobufWriteUnsupported(id: Int): String =
      s"schema $id is a Protobuf schema, and KUI can read Protobuf records but cannot yet write one. " +
        "Produce this record with a Protobuf-aware producer, or use a topic whose schema is Avro or " +
        "JSON Schema"

    private def fail(cause: String): Either[DeserializeFailure, DeserializeResult] =
      Left(DeserializeFailure(name, cause))
  }
}
