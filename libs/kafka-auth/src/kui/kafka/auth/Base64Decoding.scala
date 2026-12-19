package kui.kafka.auth

import java.util.Base64

import scala.util.Try

import kui.kernel.{Secret, ValidationError}

/** Shared Base64 decoding for inline TLS stores so PEM rendering and JKS/PKCS12 materialization apply the
  * exact same whitespace-stripping and redacted error contract.
  */
private[auth] object Base64Decoding {

  def decodeBytes(base64: Secret[String], field: String): Either[ValidationError, Array[Byte]] =
    Try(Base64.getDecoder.decode(base64.value.replaceAll("\\s", ""))).toEither.left
      .map(_ => ValidationError.Format(field, "valid base64", "<the configured value>"))
}
