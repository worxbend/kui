package kui.ksql.infrastructure

import scala.annotation.tailrec

import cats.syntax.all.*
import io.circe.{parser, HCursor, Json}

import kui.http.upstream.UpstreamClient
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.ksql.domain.*

/** Pure JSON and SQL-schema codecs for ksqlDB `/ksql` and `/query` responses. */
private[infrastructure] object KsqlJsonCodec {

  def malformed(why: String): KuiError =
    InfrastructureError.Remote(
      ErrorCode.UpstreamKsql,
      s"the ksqlDB cluster answered something KUI could not understand: $why",
      Nil
    )

  def entitiesOf(body: String): Either[KuiError, List[Json]] =
    parser
      .parse(body)
      .left
      .map(_ => malformed("it is not JSON"))
      .flatMap(json =>
        json.asArray
          .map(_.toList)
          .toRight(malformed("its answer is not the array of entities the /ksql endpoint returns"))
      )

  def decodePullQuery(body: String): Either[KuiError, StatementOutcome] =
    parser.parse(body).left.map(_ => malformed("its query answer is not JSON")).flatMap { json =>
      json.asArray match {
        case None =>
          decodeFrame(json) match {
            case Some(Left(error)) => Left(error)
            case _ =>
              Left(malformed("its query answer is not the JSON array of frames the /query endpoint returns"))
          }
        case Some(elements) if elements.isEmpty =>
          Right(StatementOutcome.Rows(Nil, Nil))
        case Some(elements) =>
          val rows = List.newBuilder[List[Option[String]]]

          @tailrec
          def decodeElements(
              index: Int,
              columns: Option[List[String]],
              recognized: Boolean
          ): Either[KuiError, StatementOutcome] =
            if index >= elements.size then
              if recognized then Right(StatementOutcome.Rows(columns.getOrElse(Nil), rows.result()))
              else Left(malformed("its query answer carried no recognized query frames"))
            else
              decodeFrame(elements(index)) match {
                case Some(Left(error)) => Left(error)
                case Some(Right(QueryFrame.Header(names))) =>
                  decodeElements(index + 1, columns.orElse(Some(names)), recognized = true)
                case Some(Right(QueryFrame.Row(row))) =>
                  val _ = rows += row.values
                  decodeElements(index + 1, columns, recognized = true)
                case Some(Right(QueryFrame.Ended(_))) =>
                  decodeElements(index + 1, columns, recognized = true)
                case None =>
                  decodeElements(index + 1, columns, recognized)
              }

          decodeElements(0, None, recognized = false)
      }
    }

  /** What a name looks like when the server returned a row and did not name it.
    *
    * A sentence rather than an empty string, because this lands in `unreadable`, which is drawn as a list of
    * names on a screen — and an empty row there says nothing at all.
    */
  def unnamed(kind: String): String = s"(a $kind the ksqlDB cluster did not name)"

  /** Every entity of a listing response, turned into objects.
    *
    * A row KUI cannot describe goes to `unreadable` rather than being dropped, and an entity whose `@type`
    * this build has never seen is **ignored**: it is a listing this client did not ask for, which a future
    * ksqlDB could add to the answer, and counting it as unreadable would put a permanent false row on the
    * screen of every deployment that upgraded.
    */
  def objectsFrom(entities: List[Json]): KsqlObjects = {
    val read = entities.flatMap(entityOf)

    KsqlObjects.of(
      items = read.collect { case Right(item) => item },
      unreadable = read.collect { case Left(name) => name }
    )
  }

  private def entityOf(entity: Json): List[Either[String, KsqlObject]] = {
    val cursor = entity.hcursor
    val kind = cursor.get[String]("@type").toOption.getOrElse("")

    def rows(field: String): List[Json] =
      cursor.downField(field).focus.flatMap(_.asArray).map(_.toList).getOrElse(Nil)

    kind match {
      case "streams" => rows("streams").map(streamOf)
      case "tables" => rows("tables").map(tableOf)
      case "queries" => rows("queries").map(queryOf)
      case "kafka_topics" | "kafka_topics_extended" => rows("topics").map(topicOf)
      case _ => Nil
    }
  }

  private def streamOf(row: Json): Either[String, KsqlObject] = {
    val cursor = row.hcursor
    val name = cursor.get[String]("name").toOption.map(_.trim).filter(_.nonEmpty)

    (name, cursor.get[String]("topic").toOption.map(_.trim).filter(_.nonEmpty)) match {
      case (Some(named), Some(topic)) => Right(KsqlObject.Stream(named, topic, format(cursor)))
      case (named, _) => Left(named.getOrElse(unnamed("stream")))
    }
  }

  private def tableOf(row: Json): Either[String, KsqlObject] = {
    val cursor = row.hcursor
    val name = cursor.get[String]("name").toOption.map(_.trim).filter(_.nonEmpty)

    (name, cursor.get[String]("topic").toOption.map(_.trim).filter(_.nonEmpty)) match {
      case (Some(named), Some(topic)) =>
        // `isWindowed` is absent on ksqlDB releases before 0.10 and on some compatible servers. A table
        // KUI cannot tell is windowed is reported as not windowed, and that is the only defaulted fact on
        // this wire: the alternative is dropping the row, and a table missing from a list looks like a
        // table that is not there. ADR-055 §3 records it.
        Right(
          KsqlObject.Table(named, topic, format(cursor), cursor.get[Boolean]("isWindowed").getOrElse(false))
        )
      case (named, _) => Left(named.getOrElse(unnamed("table")))
    }
  }

  private def queryOf(row: Json): Either[String, KsqlObject] = {
    val cursor = row.hcursor
    val id = cursor
      .get[String]("id")
      .toOption
      .orElse(cursor.downField("id").get[String]("id").toOption)
      .map(_.trim)
      .filter(_.nonEmpty)

    (id, cursor.get[String]("queryString").toOption.map(_.trim).filter(_.nonEmpty)) match {
      case (Some(identifier), Some(text)) =>
        Right(
          KsqlObject.Query(
            identifier,
            cursor.get[List[String]]("sinks").getOrElse(Nil),
            text
          )
        )
      case (identifier, _) => Left(identifier.getOrElse(unnamed("query")))
    }
  }

  /** `{"name": "orders", "replicaInfo": [3, 3, 3]}` — one entry per partition, each the replica count.
    *
    * So the partition count is the array's length and the replication factor is its first entry. A topic
    * whose partitions have different replica counts — which happens mid-reassignment — reports the first,
    * because a replication factor is a property of the topic and this is the only one ksqlDB publishes;
    * `services/topic` is where a per-partition view belongs and it already has one.
    */
  private def topicOf(row: Json): Either[String, KsqlObject] = {
    val cursor = row.hcursor
    val name = cursor.get[String]("name").toOption.map(_.trim).filter(_.nonEmpty)
    val replicas = cursor.get[List[Int]]("replicaInfo").toOption.filter(_.nonEmpty)

    (name, replicas) match {
      case (Some(named), Some(counts)) => Right(KsqlObject.Topic(named, counts.size, counts.head))
      case (named, _) => Left(named.getOrElse(unnamed("topic")))
    }
  }

  private def format(cursor: HCursor): Option[String] =
    cursor
      .get[String]("valueFormat")
      .toOption
      .orElse(cursor.get[String]("format").toOption)
      .map(_.trim)
      .filter(_.nonEmpty)

  /** What a statement that was not a query produced.
    *
    * ksqlDB answers `{"@type":"currentStatus","commandStatus":{"status":…,"message":…}}` for everything it
    * applies, and the message is its own sentence — *"Stream created and running"* — which is what the screen
    * shows. Anything else is an entity this client did not ask for, and the honest answer is to name the
    * document rather than to invent a sentence about what happened.
    */
  def statusFrom(entities: List[Json]): StatementOutcome =
    entities.lastOption match {
      case None =>
        StatementOutcome.Status("the ksqlDB cluster accepted the statement and said nothing about it", None)
      case Some(entity) =>
        val cursor = entity.hcursor
        val kind = cursor.get[String]("@type").toOption

        cursor.downField("commandStatus").get[String]("message").toOption match {
          case Some(message) =>
            StatementOutcome.Status(message, cursor.get[String]("commandId").toOption.orElse(kind))
          case None =>
            cursor.get[String]("message").toOption match {
              case Some(message) => StatementOutcome.Status(message, kind)
              case None =>
                StatementOutcome.Status(
                  s"the ksqlDB cluster answered a ${kind.getOrElse("document")} rather than a status; " +
                    "the object list is where its contents are drawn",
                  kind
                )
            }
        }
    }

  /** HTTP acceptance is not command completion. Unknown command states fail closed.
    *
    * The supported baseline's status API documents TERMINATED as a query started by the command and
    * subsequently stopped, not a rejected command. Keep its message/ID as an applied statement's status:
    * https://github.com/confluentinc/ksql/blob/v0.14.0-ksqldb/docs/developer-guide/ksqldb-rest-api/status-endpoint.md
    * RUNNING is also declared in that release's CommandStatus.Status, but the REST guide does not promise
    * completion for it. Preserve it conservatively as pending (audit Unknown), never an upstream failure:
    * https://github.com/confluentinc/ksql/blob/v0.14.0-ksqldb/ksqldb-rest-model/src/main/java/io/confluent/ksql/rest/entity/CommandStatus.java
    */
  def commandOutcome(entities: List[Json]): Either[KuiError, StatementOutcome] = {
    val decoded = entities.traverse { entity =>
      val cursor = entity.hcursor
      val command = cursor.downField("commandStatus")
      val id = cursor.get[String]("commandId").toOption
      val message = command.get[String]("message").getOrElse("the command has not reported a result")
      // The versioned /ksql examples omit @type. Field presence (even null/malformed) is enough to
      // require command state; a listing discriminator must not bypass that requirement.
      if command.succeeded || cursor.downField("commandId").succeeded ||
        cursor.downField("commandSequenceNumber").succeeded ||
        cursor.get[String]("@type").toOption.contains("currentStatus")
      then
        command.get[String]("status").toOption match {
          case Some("SUCCESS" | "TERMINATED") => Right(StatementOutcome.Status(message, id))
          case Some("QUEUED" | "PARSING" | "EXECUTING" | "RUNNING") =>
            Right(StatementOutcome.Pending(message, id))
          case Some("ERROR") =>
            val safeMessage =
              UpstreamClient
                .sanitizeUpstreamMessage(message)
                .getOrElse("the command has not reported a result")
            Left(InfrastructureError.Remote(ErrorCode.UpstreamKsql, safeMessage, Nil))
          case _ =>
            Left(
              InfrastructureError.Remote(
                ErrorCode.UpstreamKsql,
                "ksqlDB returned an unknown command status",
                Nil
              )
            )
        }
      else
        errorIn(entity) match {
          case Some(error) =>
            val safeError =
              UpstreamClient
                .sanitizeUpstreamMessage(error)
                .getOrElse("the ksqlDB cluster reported a command error")
            Left(InfrastructureError.Remote(ErrorCode.UpstreamKsql, safeError, Nil))
          case None => Right(statusFrom(List(entity)))
        }
    }
    decoded.map(results =>
      results
        .collectFirst { case pending: StatementOutcome.Pending => pending }
        .orElse(results.lastOption)
        .getOrElse(StatementOutcome.Pending("ksqlDB accepted the request without a completion status", None))
    )
  }

  /** One line of a chunked `/query` response, as a frame.
    *
    * The response is a JSON array written incrementally, so each line is one element with the array's
    * punctuation around it: a leading `[` on the first, a trailing `,` on all but the last, a trailing `]` on
    * the last. Stripping those is what makes each line independently parseable, which is the whole reason
    * this is read line by line rather than decoded as a document — a document has to be complete, and a push
    * query's never is.
    */
  def frameOf(line: String): Option[Either[KuiError, QueryFrame]] = {
    val trimmed = line.trim.stripPrefix("[").stripSuffix(",").stripSuffix("]").trim

    if trimmed.isEmpty then None
    else
      parser.parse(trimmed) match {
        case Left(_) =>
          Some(
            Left(
              InfrastructureError.Remote(
                ErrorCode.UpstreamKsql,
                "the ksqlDB cluster sent a query frame KUI could not parse",
                Nil
              )
            )
          )
        case Right(json) => decodeFrame(json)
      }
  }

  private def decodeFrame(json: Json): Option[Either[KuiError, QueryFrame]] =
    json.hcursor.get[String]("errorMessage").toOption.orElse(errorIn(json)) match {
      case Some(raw) =>
        val message =
          UpstreamClient.sanitizeUpstreamMessage(raw).getOrElse("the ksqlDB cluster reported a query error")
        Some(Left(InfrastructureError.Remote(ErrorCode.UpstreamKsql, message, Nil)))
      case None => frameOfJson(json).map(Right(_))
    }

  private def errorIn(json: Json): Option[String] =
    json.hcursor
      .downField("errorMessage")
      .get[String]("message")
      .toOption
      .orElse(
        json.hcursor
          .get[String]("@type")
          .toOption
          .filter(_.endsWith("error"))
          .flatMap(_ => json.hcursor.get[String]("message").toOption)
      )

  /** `{"header":{…}}`, `{"row":{"columns":[…]}}` or `{"finalMessage":…}`; anything else is skipped. */
  def frameOfJson(json: Json): Option[QueryFrame] = {
    val cursor = json.hcursor

    cursor.downField("header").get[String]("schema").toOption match {
      case Some(schema) => Some(QueryFrame.Header(columnsOf(schema)))
      case None =>
        cursor.downField("row").downField("columns").focus.flatMap(_.asArray) match {
          case Some(columns) => Some(QueryFrame.Row(QueryRow(columns.toList.map(cellOf))))
          case None =>
            // `finalMessage` is ksqlDB saying the query is over on its own terms: a `LIMIT` was reached,
            // or the server is shutting down. It is `exhausted` and not `budget`, which is the difference
            // ADR-035's `done` reason carries.
            cursor.get[String]("finalMessage").toOption.map(_ => QueryFrame.Ended(exhausted = true))
        }
    }
  }

  /** One cell, rendered.
    *
    * A JSON `null` is a **SQL NULL** and becomes `None`, which reaches the browser as `null` rather than as
    * the four characters `null` — a cell with no value and a cell holding the text "null" are different
    * facts. A string is its own text, and anything else — a number, a boolean, a nested array or struct — is
    * its compact JSON, because ksqlDB's own CLI prints those the same way and a table drawing them needs a
    * string.
    */
  def cellOf(value: Json): Option[String] =
    if value.isNull then None else Some(value.asString.getOrElse(value.noSpaces))

  /** The column names out of a ksqlDB schema string.
    *
    * `` `K` STRING KEY, `V` ARRAY<STRUCT<`A` INT, `B` INT>> `` is one column pair, and a naive split on `,`
    * would make five columns out of two. So the split is depth-aware over `<>` and `()` (clamped at zero so
    * unmatched closers cannot break later commas) and ignores commas inside a quoted identifier, and each
    * segment's name is parsed from index 0 as either a leading backticked identifier (unescaping doubled
    * backticks) or an unquoted identifier up to whitespace, `<`, or `(`.
    */
  def columnsOf(schema: String): List[String] = {
    val columns = List.newBuilder[String]
    val length = schema.length

    def addSegment(from: Int, until: Int): Unit = {
      val trimmed = schema.substring(from, until).trim
      if trimmed.nonEmpty then {
        val _ = columns += nameOf(trimmed)
      }
    }

    @tailrec
    def scan(index: Int, segmentStart: Int, depth: Int, quoted: Boolean): List[String] =
      if index >= length then {
        addSegment(segmentStart, length)
        columns.result()
      } else
        schema.charAt(index) match {
          case '`' =>
            scan(index + 1, segmentStart, depth, !quoted)
          case _ if quoted =>
            scan(index + 1, segmentStart, depth, quoted)
          case '<' | '(' =>
            scan(index + 1, segmentStart, depth + 1, quoted)
          case '>' | ')' =>
            scan(index + 1, segmentStart, math.max(0, depth - 1), quoted)
          case ',' if depth == 0 =>
            addSegment(segmentStart, index)
            scan(index + 1, index + 1, depth, quoted)
          case _ =>
            scan(index + 1, segmentStart, depth, quoted)
        }

    scan(0, 0, 0, quoted = false)
  }

  private def nameOf(segment: String): String =
    if segment.startsWith("`") then {
      val name = new StringBuilder

      @tailrec
      def scanQuoted(at: Int): String =
        if at >= segment.length then name.result()
        else if segment.charAt(at) == '`' then
          if at + 1 < segment.length && segment.charAt(at + 1) == '`' then {
            val _ = name.append('`')
            scanQuoted(at + 2)
          } else name.result()
        else {
          val _ = name.append(segment.charAt(at))
          scanQuoted(at + 1)
        }

      scanQuoted(1)
    } else segment.takeWhile(c => !c.isWhitespace && c != '<' && c != '(')
}
