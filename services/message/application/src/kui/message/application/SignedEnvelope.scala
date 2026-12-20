package kui.message.application

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import scala.annotation.tailrec

import kui.kernel.Secret

/** Size-bounded HMAC-SHA256 signed envelope (`base64url(payload).base64url(mac)`) shared by browse cursors
  * and purge confirmation tokens.
  *
  * Signatures are always checked in constant time over the raw decoded payload bytes before any UTF-8
  * decoding or payload parsing runs, so unauthenticated input can never drive downstream parsers.
  */
final private[application] class SignedEnvelope private (
    keySpec: SecretKeySpec,
    val maxBytes: Int
) {

  def seal(payload: Array[Byte]): String = {
    val signature = sign(payload)
    s"${SignedEnvelope.encodeBase64Url(payload)}${SignedEnvelope.Separator}${SignedEnvelope.encodeBase64Url(signature)}"
  }

  def sealUtf8(payload: String): String =
    seal(payload.getBytes(StandardCharsets.UTF_8))

  def verify(raw: String): Either[SignedEnvelope.VerifyFailure, Array[Byte]] =
    if raw.length > maxBytes then Left(SignedEnvelope.VerifyFailure.TooLarge(maxBytes))
    else
      SignedEnvelope.splitLiteral(raw, SignedEnvelope.Separator) match {
        case encodedPayload :: encodedSignature :: Nil =>
          for {
            payload <- SignedEnvelope
              .decodeBase64Url(encodedPayload)
              .toRight(SignedEnvelope.VerifyFailure.InvalidBase64)
            signature <- SignedEnvelope
              .decodeBase64Url(encodedSignature)
              .toRight(SignedEnvelope.VerifyFailure.InvalidBase64)
            _ <- Either.cond(
              MessageDigest.isEqual(sign(payload), signature),
              (),
              SignedEnvelope.VerifyFailure.SignatureMismatch
            )
          } yield payload
        case _ => Left(SignedEnvelope.VerifyFailure.MalformedSegments)
      }

  private def sign(payload: Array[Byte]): Array[Byte] = {
    // A `Mac` is not thread-safe, so one is created per call rather than contending on a shared lock.
    val mac = Mac.getInstance(SignedEnvelope.Algorithm)
    mac.init(keySpec)
    mac.doFinal(payload)
  }
}

private[application] object SignedEnvelope {

  val DefaultMaxBytes: Int = 8 * 1024

  private val Algorithm: String = "HmacSHA256"
  private val Separator: Char = '.'
  private val UrlEncoder: Base64.Encoder = Base64.getUrlEncoder.withoutPadding
  private val UrlDecoder: Base64.Decoder = Base64.getUrlDecoder

  enum VerifyFailure {
    case TooLarge(limit: Int)
    case MalformedSegments
    case InvalidBase64
    case SignatureMismatch
  }

  object VerifyFailure {
    given CanEqual[VerifyFailure, VerifyFailure] = CanEqual.derived
  }

  def make(
      key: Secret[Array[Byte]],
      maxBytes: Int = DefaultMaxBytes,
      emptyKeyMessage: String = "signing key must not be empty"
  ): SignedEnvelope = {
    require(key.value.nonEmpty, emptyKeyMessage)
    new SignedEnvelope(new SecretKeySpec(key.value, Algorithm), maxBytes)
  }

  def encodeBase64Url(bytes: Array[Byte]): String =
    UrlEncoder.encodeToString(bytes)

  def decodeBase64Url(raw: String): Option[Array[Byte]] =
    try Some(UrlDecoder.decode(raw))
    catch {
      case _: IllegalArgumentException => None
    }

  /** Literal single-character split preserving trailing empty segments (like `split(..., -1)`) without
    * compiling a regex.
    */
  def splitLiteral(raw: String, separator: Char): List[String] = {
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
}
