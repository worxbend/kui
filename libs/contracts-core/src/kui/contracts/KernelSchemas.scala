package kui.contracts

import java.util.Locale

import sttp.tapir.CodecFormat.TextPlain
import sttp.tapir.{Codec as TapirCodec, DecodeResult, FieldName, Schema, SchemaType, Validator}

import kui.kernel.*
import kui.kernel.browse.{Direction, IsolationLevel}
import kui.kernel.search.SearchMode
import kui.kernel.serde.SerdeName

/** The reason a path or query parameter was refused, carried through Tapir's decode failure.
  *
  * Tapir's own `DecodeResult.Error` takes a `Throwable`, so the kernel's `ValidationError` travels inside
  * one. `libs/http`'s interceptor (HTTP-001) matches on this type to render the failure as a `KUI-VALIDATION`
  * envelope with the offending field named, rather than as a generic 400 with no detail.
  */
final case class KernelDecodeFailure(error: ValidationError) extends Exception(error.message)

/** The Tapir half of the kernel's wire form: what an identifier looks like in generated documentation, and
  * how it is read out of a path or a query string.
  *
  * The path codecs matter more than they look. Without one, `/clusters/{clusterId}` takes a `String` and the
  * endpoint validates it by hand — or, more often, does not, and an invalid id reaches a Kafka client and
  * comes back as a 500. With one, a malformed id is refused by the transport, with the same message the smart
  * constructor would have given, and every endpoint gets that for free.
  */
object KernelSchemas {

  /** Turns a smart constructor's answer into Tapir's, keeping the validation message so that `libs/http` can
    * render it as the `details` of a `KUI-VALIDATION` envelope.
    */
  def decodeResult[A](raw: String, result: Either[ValidationError, A]): DecodeResult[A] =
    result match {
      case Right(value) => DecodeResult.Value(value)
      case Left(error) => DecodeResult.Error(raw, KernelDecodeFailure(error))
    }

  /** Builds a `TextPlain` Tapir codec backed by a kernel smart constructor. */
  def stringCodec[A](
      from: String => Either[ValidationError, A],
      encode: A => String
  ): TapirCodec[String, A, TextPlain] =
    TapirCodec.string.mapDecode(raw => decodeResult(raw, from(raw)))(encode)

  /** Builds an integer `TextPlain` Tapir codec backed by a kernel smart constructor. */
  def intCodec[A](
      from: Int => Either[ValidationError, A],
      encode: A => Int
  ): TapirCodec[String, A, TextPlain] =
    TapirCodec.int.mapDecode(raw => decodeResult(raw.toString, from(raw)))(encode)

  /** Builds a long `TextPlain` Tapir codec backed by a kernel smart constructor. */
  def longCodec[A](
      from: Long => Either[ValidationError, A],
      encode: A => Long
  ): TapirCodec[String, A, TextPlain] =
    TapirCodec.long.mapDecode(raw => decodeResult(raw.toString, from(raw)))(encode)

  private def relabelValidationError(field: String)(error: ValidationError): ValidationError = error match {
    case ValidationError.Format(_, expected, got) => ValidationError.Format(field, expected, got)
    case ValidationError.Range(_, min, max, got) => ValidationError.Range(field, min, max, got)
    case ValidationError.Invariant(_, rule) => ValidationError.Invariant(field, rule)
  }

  /** Relabels the `ValidationError` field name emitted by a `TextPlain` Tapir codec when an endpoint binds a
    * kernel type under a different wire parameter name (such as `direction` for `SortOrder`, `group` for
    * `GroupId`, or `topic` for `TopicName`).
    */
  def forField[A](field: String)(
      codec: TapirCodec[String, A, TextPlain]
  ): TapirCodec[String, A, TextPlain] =
    new TapirCodec[String, A, TextPlain] {
      override def rawDecode(l: String): DecodeResult[A] =
        codec.rawDecode(l) match {
          case DecodeResult.Error(original, KernelDecodeFailure(error)) =>
            DecodeResult.Error(original, KernelDecodeFailure(relabelValidationError(field)(error)))
          case other => other
        }

      override def encode(h: A): String = codec.encode(h)
      override def schema: Schema[A] = codec.schema
      override def format: TextPlain = codec.format
    }

  /** Appends a field to a product schema whose value is derived rather than stored. */
  def withComputedField[T, F](
      schema: Schema[T],
      name: FieldName,
      fieldSchema: Schema[F]
  )(get: T => Option[F]): Schema[T] =
    schema.schemaType match {
      case product: SchemaType.SProduct[T] =>
        schema.copy(
          schemaType = product.copy(
            fields = product.fields :+ SchemaType.SProductField[T, F](name, fieldSchema, get)
          )
        )
      case _ => schema
    }

  /** Constrains a string field schema to a single wire discriminator literal. */
  def discriminatorConstraint(value: String): Schema[String] => Schema[String] =
    _.validate(Validator.enumeration(List(value), Some(_)))

  /** Prepends a required single-value discriminator field to a product schema. */
  def withDiscriminatorField[T](
      schema: Schema[T],
      fieldName: FieldName,
      discriminatorValue: String
  ): Schema[T] =
    schema.schemaType match {
      case product: SchemaType.SProduct[T] =>
        val field = SchemaType.SProductField[T, String](
          fieldName,
          discriminatorConstraint(discriminatorValue)(Schema.string),
          _ => Some(discriminatorValue)
        )
        schema.copy(schemaType = product.copy(fields = field :: product.fields))
      case _ => schema
    }

  /** Builds a discriminated `SCoproduct` schema linking each wire discriminator literal to its named variant
    * schema.
    */
  def discriminatedCoproduct[A](
      name: String,
      discriminatorField: FieldName,
      variants: List[(String, Schema[?])]
  )(
      subtypeValue: A => Option[SchemaType.SchemaWithValue[?]]
  ): Schema[A] = {
    val mapping: Map[String, SchemaType.SRef[?]] = variants.flatMap { (wireValue, schema) =>
      schema.name.map(sname => wireValue -> SchemaType.SRef[Any](sname))
    }.toMap

    Schema[A](
      schemaType = SchemaType.SCoproduct[A](
        subtypes = variants.map(_._2),
        discriminator = Some(SchemaType.SDiscriminator(discriminatorField, mapping))
      )(subtypeValue),
      name = Some(Schema.SName(name))
    )
  }

  given Schema[ClusterId] =
    Schema.string[ClusterId].description("a lowercase slug: ^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$")

  /** Path and query codec: `/clusters/{clusterId}` and friends. A value the smart constructor refuses becomes
    * a decode failure carrying the validation message, so the endpoint answers `400 KUI-VALIDATION` instead
    * of failing somewhere deeper as a 500.
    */
  given TapirCodec[String, ClusterId, TextPlain] = stringCodec(ClusterId.from, _.value)

  given Schema[KafkaClusterId] =
    Schema.string[KafkaClusterId].description("the cluster id the brokers report")

  given TapirCodec[String, KafkaClusterId, TextPlain] = stringCodec(KafkaClusterId.from, _.value)

  given Schema[TopicName] = Schema
    .string[TopicName]
    .description("a Kafka topic name: 1-249 characters from [a-zA-Z0-9._-], not '.' or '..'")

  given TapirCodec[String, TopicName, TextPlain] = stringCodec(TopicName.from, _.value)

  given Schema[GroupId] = Schema.string[GroupId].description("a consumer group id")

  given TapirCodec[String, GroupId, TextPlain] = stringCodec(GroupId.from, _.value)

  given Schema[Subject] = Schema.string[Subject].description("a schema registry subject")

  given TapirCodec[String, Subject, TextPlain] = stringCodec(Subject.from, _.value)

  given Schema[ConnectName] =
    Schema.string[ConnectName].description("the configured name of a Kafka Connect cluster")

  given TapirCodec[String, ConnectName, TextPlain] = stringCodec(ConnectName.from, _.value)

  given Schema[ConnectorName] = Schema.string[ConnectorName].description("a connector name")

  given TapirCodec[String, ConnectorName, TextPlain] = stringCodec(ConnectorName.from, _.value)

  given Schema[CorrelationId] =
    Schema.string[CorrelationId].description("the id that ties a response to its log lines")

  given TapirCodec[String, CorrelationId, TextPlain] = stringCodec(CorrelationId.from, _.value)

  given Schema[ServiceId] =
    Schema.string[ServiceId].description("a KUI service: cluster, topic, message, ...")

  given TapirCodec[String, ServiceId, TextPlain] = stringCodec(ServiceId.from, _.value)

  given Schema[UserName] = Schema.string[UserName].description("an authenticated user or machine account")

  given TapirCodec[String, UserName, TextPlain] = stringCodec(UserName.from, _.value)

  given Schema[RoleName] = Schema.string[RoleName].description("an RBAC role name")

  given TapirCodec[String, RoleName, TextPlain] = stringCodec(RoleName.from, _.value)

  given Schema[Host] = Schema.string[Host].description("a host name or IP address")

  given TapirCodec[String, Host, TextPlain] = stringCodec(Host.from, _.value)

  given Schema[PartitionId] = Schema.schemaForInt.as[PartitionId].description("a partition number, from 0")

  given TapirCodec[String, PartitionId, TextPlain] = intCodec(PartitionId.from, _.value)

  given Schema[BrokerId] = Schema.schemaForInt.as[BrokerId].description("a broker node id, from 0")

  given TapirCodec[String, BrokerId, TextPlain] = intCodec(BrokerId.from, _.value)

  given Schema[SchemaId] = Schema.schemaForInt.as[SchemaId].description("a schema registry schema id")

  given TapirCodec[String, SchemaId, TextPlain] = intCodec(SchemaId.from, _.value)

  given Schema[TaskId] = Schema.schemaForInt.as[TaskId].description("a connector task number, from 0")

  given TapirCodec[String, TaskId, TextPlain] = intCodec(TaskId.from, _.value)

  given Schema[Port] = Schema.schemaForInt.as[Port].description("a TCP port, 1-65535")

  given TapirCodec[String, Port, TextPlain] = intCodec(Port.from, _.value)

  given Schema[PositiveInt] =
    Schema.schemaForInt.as[PositiveInt].description("a whole number greater than zero")

  given TapirCodec[String, PositiveInt, TextPlain] = intCodec(PositiveInt.from, _.value)

  given Schema[Offset] =
    Schema.schemaForLong.as[Offset].description("a record's position in a partition, from 0")

  given TapirCodec[String, Offset, TextPlain] = longCodec(Offset.from, _.value)

  given Schema[ByteSize] = Schema.schemaForLong.as[ByteSize].description("a number of bytes")

  given TapirCodec[String, ByteSize, TextPlain] = longCodec(ByteSize.from, _.value)

  given Schema[PageToken] = Schema.string[PageToken].description("An opaque continuation token")

  given pageTokenCodec: TapirCodec[String, PageToken, TextPlain] = stringCodec(PageToken.from, _.value)

  given Schema[SerdeName] =
    Schema.string[SerdeName].description("a serde name: ^[A-Za-z][A-Za-z0-9_.-]{0,63}$")

  given serdeNameCodec: TapirCodec[String, SerdeName, TextPlain] = stringCodec(SerdeName.from, _.value)

  given Schema[SearchMode] = Schema.string[SearchMode].description("plain or fts")

  given searchModeCodec: TapirCodec[String, SearchMode, TextPlain] = stringCodec(
    raw => SearchMode.fromWire(raw).toRight(ValidationError.Format("mode", "'plain' or 'fts'", raw)),
    _.wire
  )

  given Schema[Direction] = Schema.string[Direction].description("FORWARD or BACKWARD")

  /** `FORWARD` or `BACKWARD`, case-insensitively and trimmed, because a hand-written URL should not fail on
    * capitals.
    */
  given directionCodec: TapirCodec[String, Direction, TextPlain] =
    stringCodec(raw => Direction.from(raw.trim.toUpperCase(Locale.ROOT)), _.wire)

  given Schema[IsolationLevel] =
    Schema.string[IsolationLevel].description("READ_UNCOMMITTED or READ_COMMITTED")

  /** `READ_UNCOMMITTED` or `READ_COMMITTED`, case-insensitively and trimmed. */
  given isolationLevelCodec: TapirCodec[String, IsolationLevel, TextPlain] =
    stringCodec(raw => IsolationLevel.from(raw.trim.toUpperCase(Locale.ROOT)), _.wire)

  given Schema[SortOrder] = Schema.string[SortOrder].description("asc or desc")

  /** Builds a `SortOrder` query or path codec whose `KernelDecodeFailure` blames `field`. */
  def sortOrderCodec(field: String): TapirCodec[String, SortOrder, TextPlain] =
    stringCodec(
      raw => SortOrder.fromWire(raw).toRight(ValidationError.Format(field, "'asc' or 'desc'", raw)),
      _.wire
    )

  given TapirCodec[String, SortOrder, TextPlain] = sortOrderCodec("sort")

  given [A: Schema] => Schema[Page[A]] = Schema
    .derived[Page[A]]
    .description("One page of a list, with the total the page was cut from")
}
