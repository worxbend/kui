package kui.kernel.cluster

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.ValidationError
import kui.testkit.{ClusterGenerators, KuiSuite}

/** What `BootstrapServers` accepts, what it refuses, and which field it blames.
  *
  * The `fieldName` assertions are not decoration. CFGOP-001 accumulates every configuration failure into one
  * startup message keyed by field, so an error that blames the wrong field sends an operator to the wrong
  * line of their YAML.
  */
final class BootstrapServersSuite extends KuiSuite {

  /** The result reduced to two comparable strings: the joined value on the right, the blamed field on the
    * left. Comparing that keeps a failure message readable and keeps the opaque type out of the assertion.
    */
  private def parsed(raw: String): Either[String, String] =
    BootstrapServers.from(raw).left.map(_.fieldName).map(_.value)

  private def hosts(raw: String): Either[String, List[String]] =
    BootstrapServers.from(raw).left.map(_.fieldName).map(_.hosts)

  test("acceptsAHostPortList") {
    assertEquals(parsed("a:9092,b:9093"), Right("a:9092,b:9093"))
  }

  test("trimsWhitespaceAroundEntries") {
    assertEquals(hosts("a:9092, b:9092 ,\tc:9092"), Right(List("a:9092", "b:9092", "c:9092")))
  }

  test("preservesOrder") {
    assertEquals(hosts("z:9092,a:9092"), Right(List("z:9092", "a:9092")))
  }

  test("rejectsEmpty") {
    assertEquals(parsed(""), Left("bootstrapServers"))
    assertEquals(parsed("   "), Left("bootstrapServers"))
  }

  test("rejectsEntryWithoutAPort") {
    assertEquals(parsed("a"), Left("bootstrapServers"))
    assertEquals(parsed("a:9092,b"), Left("bootstrapServers"))
    assertEquals(parsed("a:"), Left("bootstrapServers"))
  }

  test("rejectsPortOutOfRange") {
    assertEquals(parsed("a:0"), Left("bootstrapServers"))
    assertEquals(parsed("a:65536"), Left("bootstrapServers"))
    assertEquals(parsed("a:notanumber"), Left("bootstrapServers"))
  }

  test("rejectsDuplicates") {
    assertEquals(parsed("a:9092,a:9092"), Left("bootstrapServers"))
  }

  test("rejectsLeadingZeroPortsAsFormatWhileKeepingZeroPortAsRange") {
    List(
      "broker-1:09092",
      "broker-1:0000009092",
      "broker-1:00",
      "broker-1:9092,broker-1:09092"
    ).foreach { raw =>
      BootstrapServers.from(raw) match {
        case Left(ValidationError.Format("bootstrapServers", _, _)) => ()
        case other => fail(s"expected Format error on bootstrapServers for '$raw', got $other")
      }
    }

    BootstrapServers.from("broker-1:0") match {
      case Left(ValidationError.Range("bootstrapServers", Some("1"), Some("65535"), "0")) => ()
      case other => fail(s"expected Range error for port 0, got $other")
    }
  }

  test("rejectsCaseInsensitiveDuplicateHostsWhilePreservingOriginalSpelling") {
    assertEquals(parsed("Broker-1:9092,Broker-2:9093"), Right("Broker-1:9092,Broker-2:9093"))

    BootstrapServers.from("Broker-1:9092,broker-1:9092") match {
      case Left(ValidationError.Invariant("bootstrapServers", rule)) =>
        assert(rule.contains("broker-1:9092"), rule)
      case other => fail(s"expected Invariant duplicate error, got $other")
    }

    BootstrapServers.from("Broker-A:9092,Broker-B:9093,BROKER-B:9093,broker-a:9092,broker-b:9093") match {
      case Left(ValidationError.Invariant("bootstrapServers", rule)) =>
        assertEquals(rule, "the same broker is listed more than once: BROKER-B:9093, broker-a:9092")
      case other =>
        fail(s"expected Invariant duplicate error preserving first-seen duplicate order, got $other")
    }

    BootstrapServers.from("[2001:DB8::1]:9092,[2001:db8::1]:9092") match {
      case Left(ValidationError.Invariant("bootstrapServers", _)) => ()
      case other => fail(s"expected Invariant duplicate error for mixed-case IPv6 literal, got $other")
    }
  }

  test("acceptsABracketedIpv6Literal") {
    assertEquals(hosts("[::1]:9092"), Right(List("[::1]:9092")))
    assertEquals(hosts("[::1]:9092,broker:9092"), Right(List("[::1]:9092", "broker:9092")))
  }

  test("rejectsAnIpv6LiteralThatHasNoPort") {
    assertEquals(parsed("::1"), Left("bootstrapServers"))
    assertEquals(parsed("a:9092,::1"), Left("bootstrapServers"))
    assertEquals(parsed("[::1]"), Left("bootstrapServers"))
  }

  test("rejectsAnUnbracketedHostThatContainsMoreThanOneColon") {
    assertEquals(parsed("host:name:9092"), Left("bootstrapServers"))
    assertEquals(parsed("[]:9092"), Left("bootstrapServers"))
    assertEquals(parsed("[broker]:9092"), Left("bootstrapServers"))
    assertEquals(parsed("[[::1]]:9092"), Left("bootstrapServers"))
    assertEquals(parsed("bro[ker]:9092"), Left("bootstrapServers"))
  }

  test("rejectsHostsWithWhitespacePathSeparatorsControlCharsOrExcessLength") {
    List(
      "broker 1:9092",
      "broker\t1:9092",
      "broker/x:9092",
      "broker\\x:9092",
      "broker\u0000:9092",
      "broker\n:9092",
      s"${"a" * 254}:9092"
    ).foreach { raw =>
      BootstrapServers.from(raw) match {
        case Left(ValidationError.Format("bootstrapServers", _, _)) => ()
        case other => fail(s"expected Format error on bootstrapServers for '$raw', got $other")
      }
    }
  }

  test("rejectsNonAsciiDigitsInPortAsFormatAndOverflowingAsciiDigitsAsRange") {
    val arabicPort = "broker:\u0669\u0660\u0669\u0662"
    BootstrapServers.from(arabicPort) match {
      case Left(ValidationError.Format("bootstrapServers", _, _)) => ()
      case other => fail(s"expected Format error for non-ASCII digits, got $other")
    }

    val devanagariPort = "broker:\u096f\u0966\u096f\u0968"
    BootstrapServers.from(devanagariPort) match {
      case Left(ValidationError.Format("bootstrapServers", _, _)) => ()
      case other => fail(s"expected Format error for Devanagari digits, got $other")
    }

    BootstrapServers.from("broker:99999999999999") match {
      case Left(ValidationError.Range("bootstrapServers", Some("1"), Some("65535"), "99999999999999")) => ()
      case other => fail(s"expected Range error for overflowing ASCII digits, got $other")
    }
  }

  property("valueRoundTripsThroughFromForEveryGeneratedList") {
    forAll(ClusterGenerators.genBootstrapServers) { servers =>
      assertEquals(parsed(servers.value), Right(servers.value))
    }
  }

  property("everyRejectionBlamesTheBootstrapServersField") {
    val bad: Gen[String] = Gen.oneOf("", "  ", "a", "a:", "a:0", "a:70000", "a:9092,a:9092", ":9092")

    forAll(bad)(raw => assertEquals(parsed(raw), Left("bootstrapServers")))
  }
}
