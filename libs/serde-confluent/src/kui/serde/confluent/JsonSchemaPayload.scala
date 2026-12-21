package kui.serde.confluent

import java.nio.charset.StandardCharsets

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import scala.util.matching.Regex
import scala.util.{Failure, Success}

import com.networknt.schema.{
  InputFormat,
  InvalidSchemaRefException,
  Schema as JsonSchemaDocument,
  SchemaException,
  SchemaRegistry as JsonSchemaRegistry,
  SpecificationVersion
}
import org.typelevel.jawn.{Facade, Parser}

import kui.serde.builtin.Payloads

/** JSON Schema payloads: the bytes are JSON, and the schema decides whether they are *allowed*.
  *
  * The asymmetry between the two directions is deliberate and is the whole content of this file.
  *
  *   - **Reading** does not validate. A record that is already in the topic is there whether or not it
  *     matches its schema, and a viewer that refused to show it would hide the one record an operator opened
  *     the screen to investigate — which is very often the malformed one. So decoding strips the five-byte
  *     header and returns the JSON.
  *   - **Writing** validates, and refuses. Producing a record KUI could not read back would put bytes in a
  *     topic that outlive the mistake, and the schema is right there.
  *
  * ==On the two `SchemaRegistry` types==
  *
  * `com.networknt.schema.SchemaRegistry` is this library's *local* schema store — a factory that turns schema
  * text into a validator — and has nothing to do with `kui.serde.confluent.SchemaRegistry`, which is the
  * Confluent registry over HTTP. The import renames it so that no reader of this file has to hold both
  * meanings of the word at once.
  *
  * The library validates straight from a `String`, so KUI never constructs a Jackson tree and this module
  * needs no Jackson dependency of its own. Well-formedness is checked with jawn's streaming `NullFacade` (on
  * the classpath via `circe-parser`), which applies the exact same RFC 8259 grammar without allocating a
  * Circe `Json` AST.
  */
object JsonSchemaPayload {

  /** Exact paths of the 19 JSON Schema meta-schema documents bundled in `json-schema-validator`. */
  private val BuiltInMetaSchemaPaths: Set[String] = Set(
    "draft-04/schema",
    "draft-06/schema",
    "draft-07/schema",
    "draft/2019-09/schema",
    "draft/2019-09/meta/applicator",
    "draft/2019-09/meta/content",
    "draft/2019-09/meta/core",
    "draft/2019-09/meta/format",
    "draft/2019-09/meta/meta-data",
    "draft/2019-09/meta/validation",
    "draft/2020-12/schema",
    "draft/2020-12/meta/applicator",
    "draft/2020-12/meta/content",
    "draft/2020-12/meta/core",
    "draft/2020-12/meta/format-annotation",
    "draft/2020-12/meta/format-assertion",
    "draft/2020-12/meta/meta-data",
    "draft/2020-12/meta/unevaluated",
    "draft/2020-12/meta/validation"
  )

  private val AllowedBuiltInMetaSchemaIris: Set[String] =
    BuiltInMetaSchemaPaths.flatMap { path =>
      Set(
        s"http://json-schema.org/$path",
        s"https://json-schema.org/$path",
        s"http://json-schema.org/$path#",
        s"https://json-schema.org/$path#"
      )
    }

  /** Draft 2020-12 as the assumed dialect when a schema does not declare one.
    *
    * A schema that *does* declare `$schema` is validated against the dialect it names; this only settles the
    * case where the registry holds a bare schema object, and 2020-12 is the current draft.
    *
    * External schema loading is fail-closed via an explicit allowlist of the 19 bundled JSON Schema draft
    * meta-schema IRIs (with remote fetches disabled). `MetaSchemaIdResolver` rewrites any
    * `http(s)://json-schema.org/<path>` to `classpath:<path>`, so a denylist on `classpath:`/`resource:`
    * alone would still allow arbitrary JVM classpath reads via `json-schema.org`. The library's unbounded
    * internal schema cache is disabled so schema caching stays bounded in KUI's own cache layer.
    */
  private val registry: JsonSchemaRegistry =
    JsonSchemaRegistry.withDefaultDialect(
      SpecificationVersion.DRAFT_2020_12,
      builder => {
        val _ = builder
          .schemaCacheEnabled(false)
          .schemaLoader { loader =>
            val _ = loader
              .fetchRemoteResources(false)
              .allow(iri => isAllowedBuiltInMetaSchema(iri.toString))
          }
      }
    )

  private[confluent] def isAllowedBuiltInMetaSchema(raw: String): Boolean =
    AllowedBuiltInMetaSchemaIris.contains(raw)

  def parse(definition: String): Either[String, JsonSchemaDocument] =
    try Right(registry.getSchema(definition))
    catch {
      case NonFatal(failure) =>
        Left(s"the registry's JSON Schema could not be parsed: ${sanitizeSchemaFailure(failure)}")
    }

  /** The payload, as text, with no judgement passed on it beyond "is this JSON at all". */
  def decode(body: Array[Byte]): Either[String, String] =
    decodeSlice(body, 0, body.length)

  /** Decodes a slice of a framed payload directly without copying the body bytes. */
  private[confluent] def decodeSlice(bytes: Array[Byte], offset: Int, length: Int): Either[String, String] =
    decodeUtf8Strict(bytes, offset, length).flatMap { text =>
      checkJsonSyntax(text)
        .map(_ => text)
        .left
        .map(failure =>
          "the payload after the Schema Registry header is not valid JSON, although the record claims a " +
            s"JSON Schema: $failure"
        )
    }

  private def decodeUtf8Strict(bytes: Array[Byte], offset: Int, length: Int): Either[String, String] =
    Payloads
      .asUtf8Slice(bytes, offset, length)
      .toRight(
        "the payload after the Schema Registry header is not valid UTF-8, although the record claims a " +
          "JSON Schema"
      )

  /** Text to bytes, refused unless the schema accepts it.
    *
    * Every violation is reported, not the first. A form that fixes one error per submit is a form that takes
    * five submits to fill in, and the validator already knows all of them.
    */
  def encode(schema: JsonSchemaDocument, json: String): Either[String, Array[Byte]] =
    validateJsonInput(json).flatMap { _ =>
      try {
        val problems = schema.validate(json, InputFormat.JSON).asScala.toList.map(_.getMessage)
        if problems.isEmpty then Right(json.getBytes(StandardCharsets.UTF_8))
        else Left(s"this does not match the topic's JSON Schema: ${problems.mkString("; ")}")
      } catch {
        case NonFatal(failure) =>
          Left(
            s"this could not be checked against the topic's JSON Schema: ${sanitizeSchemaFailure(failure)}"
          )
      }
    }

  private val PositionPattern: Regex = """\(line (\d+), column (\d+)\)$""".r

  /** Validates that `json` is a single syntactically valid RFC 8259 JSON value with no trailing tokens.
    *
    * Errors report at most line and column numbers — never raw input tokens — so malformed produce payloads
    * cannot reflect secrets or user data back through `SerializeFailure.cause`.
    */
  private[confluent] def validateJsonInput(json: String): Either[String, Unit] =
    if json.trim.isEmpty then Left("this is not valid JSON: input is empty")
    else
      checkJsonSyntax(json).left.map { failure =>
        val at = PositionPattern
          .findFirstMatchIn(failure)
          .map(found => s" at line ${found.group(1)}, column ${found.group(2)}")
          .getOrElse("")
        if failure.startsWith("expected eof") || failure.startsWith("expected whitespace or eof") then
          s"this is not valid JSON: unexpected trailing content$at"
        else s"this is not valid JSON$at"
      }

  private def checkJsonSyntax(text: String): Either[String, Unit] =
    Parser.parseFromString[Unit](text)(using Facade.NullFacade) match {
      case Success(_) => Right(())
      case Failure(failure) => Left(message(failure))
    }

  private val MaxCauseInspectionDepth: Int = 16

  /** Sanitizes unexpected `json-schema-validator` / Jackson exceptions so raw file or token excerpts are
    * never echoed to callers while preserving clear diagnostics for blocked or unresolvable `$ref`s.
    */
  private def sanitizeSchemaFailure(failure: Throwable): String = {
    @tailrec
    def inspect(current: Throwable | Null, remaining: Int): String =
      Option(current) match {
        case None => failure.getClass.getSimpleName
        case Some(err) =>
          err match {
            case schemaErr: SchemaException
                if Option(schemaErr.getMessage).exists(_.contains("not allowed to be loaded")) =>
              "referenced schema is not allowed to be loaded"
            case _: InvalidSchemaRefException =>
              "referenced schema could not be resolved"
            case _ if remaining > 0 =>
              val next = err.getCause
              if next eq err then failure.getClass.getSimpleName
              else inspect(next, remaining - 1)
            case _ =>
              failure.getClass.getSimpleName
          }
      }

    inspect(failure, MaxCauseInspectionDepth)
  }

  private def message(failure: Throwable): String =
    Option(failure.getMessage).filter(_.nonEmpty).getOrElse(failure.getClass.getSimpleName)
}
