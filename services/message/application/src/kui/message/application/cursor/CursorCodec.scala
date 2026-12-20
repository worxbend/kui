package kui.message.application.cursor

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{DateTimeException, Instant}
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import scala.annotation.tailrec
import scala.util.control.NonFatal

import cats.effect.Sync
import cats.syntax.all.*

import kui.kernel.browse.{Direction, IsolationLevel}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.serde.SerdeName
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName}
import kui.message.domain.FilterRef

/** Encodes and decodes the opaque `cursor` a browse hands back and takes again.
  *
  * The wire form is `base64url(payload) "." base64url(HMAC-SHA256(payload, cursorKey))`, and the payload is a
  * hand-written, explicitly versioned line of delimited fields. It is hand-written on purpose: a cursor is a
  * compatibility surface held by browsers that are already open, and a derived codec would let renaming a
  * field silently invalidate every one of them at the next deployment.
  *
  * The signature is verified **before** the payload is parsed. That order is not stylistic — a codec that
  * parses first is a codec an attacker can drive with a malformed payload it never had to sign.
  */
trait CursorCodec[F[_]] {

  /** `Left(KUI-CURSOR-TOO-LARGE)` above the configured size, with a hint to browse fewer partitions.
    *
    * The cursor grows about twenty bytes per partition, so a thousand-partition topic mints something no
    * query string should carry. Refusing is ADR-026's documented behaviour; truncating would produce a cursor
    * that decodes cleanly and resumes in the wrong place on the partitions it dropped.
    */
  def encode(cursor: BrowseCursor): F[Either[KuiError, String]]

  /** Verifies, then parses, then checks the version, the expiry and finally the binding.
    *
    * A cursor minted for another topic is `KUI-CURSOR-INVALID` — not a browse of that other topic. The cursor
    * names its own cluster and topic and the URL names them too, and quietly preferring the cursor's would
    * let a link browse something the path did not ask for.
    */
  def decode(raw: String, expected: (ClusterId, TopicName), now: Instant): F[Either[KuiError, BrowseCursor]]
}

object CursorCodec {

  /** About four hundred partitions' worth. Above this the caller is told to browse a subset. */
  val DefaultMaxBytes: Int = 8 * 1024

  private val Separator: Char = '.'
  private val Field: Char = '|'
  private val Pair: Char = ':'
  private val Entry: Char = ','
  private val Absent: String = ""
  private val Algorithm: String = "HmacSHA256"
  private val UrlEncoder: Base64.Encoder = Base64.getUrlEncoder.withoutPadding
  private val UrlDecoder: Base64.Decoder = Base64.getUrlDecoder

  /** @param key
    *   the shared signing key, `kui.streaming.cursorKey`. Every replica of the service must have the same
    *   one, or a cursor minted by one is rejected by the next — which is precisely the failure this whole
    *   type exists to remove. It is a `Secret`, so it cannot reach a log or an error message through a
    *   `toString` nobody wrote on purpose
    */
  def hmacSha256[F[_]: Sync](key: Secret[Array[Byte]], maxBytes: Int = DefaultMaxBytes): CursorCodec[F] = {
    require(key.value.nonEmpty, "cursor signing key must not be empty")
    val keySpec = new SecretKeySpec(key.value, Algorithm)

    new CursorCodec[F] {

      def encode(cursor: BrowseCursor): F[Either[KuiError, String]] =
        Sync[F].delay {
          validateForEncode(cursor).flatMap { _ =>
            val payload = render(cursor).getBytes(StandardCharsets.UTF_8)
            val encoded =
              s"${UrlEncoder.encodeToString(payload)}$Separator${UrlEncoder.encodeToString(sign(payload))}"
            if encoded.length > maxBytes then
              Left(
                ApplicationError.Refused(
                  ErrorCode.CursorTooLarge,
                  s"this topic has too many partitions to page through in one cursor " +
                    s"(${cursor.perPartitionNext.size}); browse a subset of its partitions"
                )
              )
            else Right(encoded)
          }
        }

      def decode(
          raw: String,
          expected: (ClusterId, TopicName),
          now: Instant
      ): F[Either[KuiError, BrowseCursor]] =
        Sync[F].delay {
          for {
            payload <- verified(raw)
            cursor <- parse(payload)
            _ <- notExpired(cursor, now)
            _ <- boundTo(cursor, expected)
          } yield cursor
        }

      /** Splits, decodes and checks the signature, returning the payload bytes only if they were signed. */
      private def verified(raw: String): Either[KuiError, String] =
        // A valid cursor is base64url ASCII, so its character count is also its encoded byte count. Reject
        // before `split` and Base64 decoding allocate from an untrusted query parameter.
        if raw.length > maxBytes then Left(invalid(s"it exceeds the $maxBytes-byte limit"))
        else verifiedWithinLimit(raw)

      private def verifiedWithinLimit(raw: String): Either[KuiError, String] = {
        val parts = splitLiteral(raw, Separator)
        parts match {
          case encodedPayload :: encodedSignature :: Nil =>
            val decoded =
              try Right((UrlDecoder.decode(encodedPayload), UrlDecoder.decode(encodedSignature)))
              catch {
                case NonFatal(_) => Left(invalid("it is not two base64url segments"))
              }

            decoded.flatMap { (payload, signature) =>
              if MessageDigest.isEqual(sign(payload), signature) then
                Right(new String(payload, StandardCharsets.UTF_8))
              else Left(invalid("its signature does not match"))
            }
          case _ => Left(invalid("it is not two base64url segments separated by a dot"))
        }
      }

      private def sign(payload: Array[Byte]): Array[Byte] = {
        // A `Mac` is not thread-safe and this is the hottest path in the service, so one is created per
        // call rather than shared behind a lock that every browse would queue on.
        val mac = Mac.getInstance(Algorithm)
        mac.init(keySpec)
        mac.doFinal(payload)
      }
    }
  }

  private def validateForEncode(cursor: BrowseCursor): Either[KuiError, Unit] =
    for {
      _ <- Either.cond(
        cursor.v == BrowseCursor.Version,
        (),
        invalid(s"it is version '${cursor.v}' and this build mints version ${BrowseCursor.Version}")
      )
      _ <- Either.cond(
        cursor.limit >= 1,
        (),
        invalid("its limit is not a positive integer")
      )
      _ <- cursor.filterId.traverse_(id =>
        FilterRef.of(id, None).leftMap(_ => invalid("its filter id is malformed"))
      )
    } yield ()

  /** The payload, one line, version first.
    *
    * Every value in it is drawn from an alphabet that excludes the three delimiters: a cluster id is a slug,
    * a Kafka topic name is letters, digits, `.`, `_` and `-`, a serde name is letters, digits, `_`, `.` and
    * `-`, and a filter id is hexadecimal. So no field needs escaping, and the parser can be a `split`.
    */
  private[cursor] def render(cursor: BrowseCursor): String = {
    val offsets = cursor.perPartitionNext.toList
      .sortBy((partition, _) => partition.value)
      .map((partition, offset) => s"${partition.value}$Pair${offset.value}")
      .mkString(Entry.toString)

    List(
      cursor.v.toString,
      cursor.cluster.value,
      cursor.topic.value,
      cursor.direction.wire,
      offsets,
      cursor.filterId.getOrElse(Absent),
      cursor.keySerde.fold(Absent)(_.value),
      cursor.valueSerde.fold(Absent)(_.value),
      cursor.limit.toString,
      cursor.isolation.wire,
      cursor.expiresAt.getEpochSecond.toString
    ).mkString(Field.toString)
  }

  private[cursor] def parse(payload: String): Either[KuiError, BrowseCursor] = {
    // Literal character splitting preserves trailing empty segments (matching `split(..., -1)`) without
    // compiling a regular expression on every decode.
    val fields = splitLiteral(payload, Field)
    fields match {
      case List(
            version,
            cluster,
            topic,
            direction,
            offsets,
            filterId,
            keySerde,
            valueSerde,
            limit,
            isolation,
            expiry
          ) =>
        for {
          _ <- knownVersion(version)
          parsedCluster <- ClusterId
            .from(cluster)
            .leftMap(_ => invalid("its cluster id is malformed"))
          parsedTopic <- TopicName
            .from(topic)
            .leftMap(_ => invalid("its topic name is malformed"))
          parsedDirection <- Direction
            .from(direction)
            .leftMap(_ => invalid("its direction is not one KUI mints"))
          parsedIsolation <- IsolationLevel
            .from(isolation)
            .leftMap(_ => invalid("its isolation level is not one KUI mints"))
          parsedOffsets <- offsetsOf(offsets)
          parsedFilterId <- Option
            .when(filterId.nonEmpty)(filterId)
            .traverse(id => FilterRef.of(id, None).bimap(_ => invalid("its filter id is malformed"), _.id))
          parsedKeySerde <- Option
            .when(keySerde.nonEmpty)(keySerde)
            .traverse(SerdeName.fromString)
            .leftMap(_ => invalid("its key serde is malformed"))
          parsedValueSerde <- Option
            .when(valueSerde.nonEmpty)(valueSerde)
            .traverse(SerdeName.fromString)
            .leftMap(_ => invalid("its value serde is malformed"))
          parsedLimit <- positiveInt(limit, "limit")
          parsedExpirySeconds <- numeric(expiry, "expiry")
          parsedExpiry <- instantOf(parsedExpirySeconds)
        } yield BrowseCursor(
          v = BrowseCursor.Version,
          cluster = parsedCluster,
          topic = parsedTopic,
          direction = parsedDirection,
          perPartitionNext = parsedOffsets,
          filterId = parsedFilterId,
          keySerde = parsedKeySerde,
          valueSerde = parsedValueSerde,
          limit = parsedLimit,
          isolation = parsedIsolation,
          expiresAt = parsedExpiry
        )
      case other => Left(invalid(s"it has ${other.size} fields rather than 11"))
    }
  }

  private def knownVersion(version: String): Either[KuiError, Unit] =
    if version == BrowseCursor.Version.toString then Right(())
    else
      // Not ignored. A cursor from a later release carries a field this build does not know about, and
      // reading it as though the field were absent starts the browse somewhere the user did not ask for.
      Left(invalid(s"it is version '$version' and this build mints version ${BrowseCursor.Version}"))

  private def offsetsOf(raw: String): Either[KuiError, Map[PartitionId, Offset]] =
    if raw.isEmpty then Right(Map.empty)
    else
      splitLiteral(raw, Entry)
        .foldLeftM(Map.empty[PartitionId, Offset]) { (acc, pair) =>
          splitLiteral(pair, Pair) match {
            case partition :: offset :: Nil =>
              for {
                p <- partition.toIntOption.toRight(invalid("its partition is not a valid integer"))
                partitionId <- PartitionId
                  .from(p)
                  .leftMap(_ => invalid("it carries a negative partition or offset"))
                o <- numeric(offset, "offset")
                offsetValue <- Offset
                  .from(o)
                  .leftMap(_ => invalid("it carries a negative partition or offset"))
                _ <- Either.cond(
                  !acc.contains(partitionId),
                  (),
                  invalid("its offset map names a partition twice")
                )
              } yield acc.updated(partitionId, offsetValue)
            case _ => Left(invalid("its offset map is malformed"))
          }
        }

  private def positiveInt(raw: String, what: String): Either[KuiError, Int] =
    raw.toIntOption.filter(_ >= 1).toRight(invalid(s"its $what is not a positive integer"))

  private def numeric(raw: String, what: String): Either[KuiError, Long] =
    raw.toLongOption.toRight(invalid(s"its $what is not a number"))

  private def instantOf(epochSeconds: Long): Either[KuiError, Instant] =
    try Right(Instant.ofEpochSecond(epochSeconds))
    catch {
      case _: DateTimeException => Left(invalid("its expiry is out of range"))
    }

  private def notExpired(cursor: BrowseCursor, now: Instant): Either[KuiError, Unit] =
    if cursor.expiresAt.isAfter(now) then Right(())
    else
      // Its own code, not `INVALID`: the browser's response to an expired cursor is to re-issue the browse
      // from the filter bar and show the user a refreshed page, which is what they wanted from "next". Its
      // response to an invalid one is to report a problem.
      Left(
        ApplicationError.Refused(
          ErrorCode.CursorExpired,
          "this page link has expired; the browse has been restarted from the current position"
        )
      )

  private def boundTo(cursor: BrowseCursor, expected: (ClusterId, TopicName)): Either[KuiError, Unit] = {
    val (cluster, topic) = expected
    if cursor.cluster == cluster && cursor.topic == topic then Right(())
    else Left(invalid("it was issued for a different cluster or topic"))
  }

  private def splitLiteral(raw: String, separator: Char): List[String] = {
    val out = List.newBuilder[String]

    @tailrec
    def loop(start: Int): List[String] = {
      val at = raw.indexOf(separator.toInt, start)
      if at < 0 then {
        val _ = out += raw.substring(start)
        out.result()
      } else {
        val _ = out += raw.substring(start, at)
        loop(at + 1)
      }
    }

    loop(0)
  }

  private def invalid(why: String): KuiError =
    ApplicationError.Refused(ErrorCode.CursorInvalid, s"this page link cannot be used: $why")
}
