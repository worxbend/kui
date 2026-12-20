package kui.connect.contract

import munit.FunSuite
import sttp.tapir.{DecodeResult, EndpointInput}

import kui.contracts.KernelDecodeFailure
import kui.kernel.ValidationError

/** Boundary decode guarantees on `ConnectEndpoints` path parameters. */
final class ConnectEndpointsSuite extends FunSuite {

  private def pathCaptures(input: EndpointInput[?]): List[EndpointInput.PathCapture[?]] =
    input match {
      case capture: EndpointInput.PathCapture[?] => List(capture)
      case EndpointInput.Pair(left, right, _, _) => pathCaptures(left) ++ pathCaptures(right)
      case EndpointInput.MappedPair(wrapped, _) => pathCaptures(wrapped)
      case _ => Nil
    }

  private val invalidSegments: List[(String, String)] = List(
    "empty" -> "",
    "blank spaces" -> "   ",
    "blank tabs" -> "\t\n",
    "dot" -> ".",
    "double dot" -> "..",
    "padded dot" -> " . ",
    "padded double dot" -> " .. ",
    "forward slash" -> "a/b",
    "backslash" -> "a\\b",
    "question mark" -> "a?b",
    "hash" -> "a#b",
    "nul control" -> "a\u0000b",
    "newline control" -> "a\nb",
    "del control" -> "a\u007fb",
    "c1 control" -> "a\u0085b",
    "unicode line separator" -> "a\u2028b",
    "unicode paragraph separator" -> "a\u2029b",
    "oversize 256 chars" -> ("x" * 256)
  )

  private val validSegments: List[String] = List(
    "payments",
    "orders.v1-sink",
    "..leading-dots-with-name",
    "trailing-dot.",
    "a" * 255
  )

  test("connectName and connectorName codecs reject invalid segments with KernelDecodeFailure") {
    val codecs = List(
      (ConnectEndpoints.ConnectNameParam, ConnectEndpoints.connectNameCodec),
      (ConnectEndpoints.ConnectorNameParam, ConnectEndpoints.connectorNameCodec)
    )

    codecs.foreach { (param, codec) =>
      invalidSegments.foreach { (label, raw) =>
        codec.decode(raw) match {
          case DecodeResult.Error(_, KernelDecodeFailure(error: ValidationError.Format)) =>
            assertEquals(error.fieldName, param, clue = s"$param / $label")
            if raw.length > 255 then {
              assert(
                !error.message.contains("x" * 50),
                clue = s"$param / $label reflected oversize input: ${error.message}"
              )
              assert(error.message.contains("256 characters"), clue = error.message)
            }
          case other =>
            fail(s"expected KernelDecodeFailure(ValidationError.Format) for $param/$label, got $other")
        }
      }

      validSegments.foreach { valid =>
        assertEquals(codec.decode(valid), DecodeResult.Value(valid), clue = s"$param / $valid")
      }
    }
  }

  test("every write endpoint attaches the validating codecs to connectName and connectorName") {
    ConnectEndpoints.writes.foreach { endpoint =>
      val captures = pathCaptures(endpoint.input)
      val byName = captures.flatMap(capture => capture.name.map(_ -> capture)).toMap

      List(ConnectEndpoints.ConnectNameParam, ConnectEndpoints.ConnectorNameParam).foreach { param =>
        val capture = byName.getOrElse(param, fail(s"${endpoint.info.name} missing path capture $param"))
        val decoded = capture.codec.decode("a/b")
        decoded match {
          case DecodeResult.Error(_, KernelDecodeFailure(error: ValidationError.Format)) =>
            assertEquals(error.fieldName, param)
          case other =>
            fail(s"${endpoint.info.name} path capture $param did not reject 'a/b': $other")
        }
      }
    }
  }
}
