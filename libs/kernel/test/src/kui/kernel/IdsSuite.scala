package kui.kernel

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.serde.{SerdeName, Target}
import kui.testkit.Generators

/** What the identifiers of KERN-001 promise, checked rather than described.
  *
  * The two kinds of test here answer two different questions. The properties answer "does this hold for every
  * value", which is the only honest way to talk about a validation rule. The tables answer "does this exact
  * input produce this exact error", which is what stops a future refactor quietly widening a rule: a table
  * row is a decision someone has to delete on purpose.
  */
final class IdsSuite extends ScalaCheckSuite {

  property("a value that survives from() unwraps to exactly the string it was built from") {
    forAll(Generators.validSlug) { raw =>
      assertEquals(ClusterId.from(raw).map(_.value), Right(raw))
    }
  }

  property("a topic name that survives from() unwraps to exactly the string it was built from") {
    forAll(Generators.validTopicName) { raw =>
      assertEquals(TopicName.from(raw).map(_.value), Right(raw))
    }
  }

  property("a correlation id round-trips through from() and value") {
    forAll(Generators.validCorrelationId) { raw =>
      assertEquals(CorrelationId.from(raw).map(_.value), Right(raw))
    }
  }

  property("a partition id round-trips through from() and value") {
    forAll(Gen.chooseNum(0, Int.MaxValue)) { raw =>
      assertEquals(PartitionId.from(raw).map(_.value), Right(raw))
    }
  }

  property("an offset round-trips through from() and value") {
    forAll(Gen.chooseNum(0L, Long.MaxValue)) { raw =>
      assertEquals(Offset.from(raw).map(_.value), Right(raw))
    }
  }

  /** Every shape ADR-031's slug rule exists to refuse. Each row names the reason, so a failure says which
    * rule stopped holding rather than only which string broke.
    */
  private val rejectedClusterIds: List[(String, String)] = List(
    "" -> "empty",
    "-leading" -> "starts with a dash",
    "trailing-" -> "ends with a dash",
    "Prod" -> "contains an uppercase letter",
    "prod eu" -> "contains a space",
    "prod.eu" -> "contains a dot",
    "prod_eu" -> "contains an underscore",
    "prod/eu" -> "contains a path separator",
    "prod:eu" -> "contains a colon",
    "prödü" -> "contains a non-ASCII letter",
    "a" * 65 -> "is longer than 64 characters",
    "-" -> "is a lone dash"
  )

  rejectedClusterIds.foreach { row =>
    test(s"a cluster id that ${row._2} is rejected as a format error") {
      val expected = ValidationError.Format(
        "clusterId",
        "a lowercase slug of 1 to 64 letters, digits and dashes, starting and ending with a letter or a digit",
        row._1
      )
      assertEquals(ClusterId.from(row._1), Left(expected))
    }
  }

  test("a topic name may use every character Kafka allows") {
    val legal = List("orders", "orders.v2", "orders_v2", "orders-v2", "A1._-", "x" * 249)
    legal.foreach { name =>
      assertEquals(TopicName.from(name).map(_.value), Right(name), clue = name)
    }
  }

  test("'.' and '..' are refused as topic names even though every character in them is legal") {
    assert(TopicName.from(".").isLeft)
    assert(TopicName.from("..").isLeft)
    assertEquals(TopicName.from("...").map(_.value), Right("..."))
  }

  test("a topic name longer than Kafka's 249-character limit is refused") {
    assert(TopicName.from("x" * 250).isLeft)
  }

  /** Kafka's protocol `STRING` bound: the longest group id a broker can hold, and so list. */
  private val GroupIdProtocolBound: Int = 32767

  test("a group id may be any length Kafka's protocol can carry") {
    // A 255-character cap once refused ids that Kafka accepted and listed. The consumer service then
    // encoded rows that the gateway's own decoder rejected, and one such row failed the whole page.
    val legal = List("g", "team/orders consumer", "x" * 256, "x" * 300, "x" * GroupIdProtocolBound)
    legal.foreach { raw =>
      assertEquals(GroupId.from(raw).map(_.value), Right(raw), clue = raw.length)
    }
  }

  test("the empty group id and one past the protocol bound are refused as format errors") {
    val expected = s"1 to $GroupIdProtocolBound characters"
    val tooLong = "x" * (GroupIdProtocolBound + 1)

    assertEquals(GroupId.from(""), Left(ValidationError.Format("groupId", expected, "")))
    assertEquals(GroupId.from(tooLong), Left(ValidationError.Format("groupId", expected, tooLong)))
  }

  property("every hand-written invalid topic name is refused") {
    forAll(Generators.invalidTopicName) { raw =>
      assert(TopicName.from(raw).isLeft, s"'$raw' should not be a legal topic name")
    }
  }

  property("every hand-written invalid cluster id is refused") {
    forAll(Generators.invalidClusterId) { raw =>
      assert(ClusterId.from(raw).isLeft, s"'$raw' should not be a legal cluster id")
    }
  }

  test("a String is not a TopicName and a TopicName is not a String") {
    assert(
      compileErrors("""val topic: TopicName = "orders"""").nonEmpty,
      "a bare String must not typecheck as a TopicName"
    )
    assert(
      compileErrors("""val raw: String = TopicName.unsafe("orders")""").nonEmpty,
      "a TopicName must not typecheck as a String"
    )
  }

  test("two identifiers over the same primitive are not interchangeable") {
    assert(
      compileErrors("""val group: GroupId = TopicName.unsafe("orders")""").nonEmpty,
      "a TopicName must not typecheck as a GroupId"
    )
  }

  test("identifiers sort by their underlying value") {
    val ids = List(ClusterId.unsafe("prod-us"), ClusterId.unsafe("dev"), ClusterId.unsafe("prod-eu"))
    assertEquals(ids.sorted.map(_.value), List("dev", "prod-eu", "prod-us"))
  }

  test("ClusterId.slug derives ADR-031 slugs with transport-neutral errors and bounded length") {
    assertEquals(ClusterId.slug("Production EU").map(_.value), Right("production-eu"))
    assertEquals(ClusterId.slug("prod  /  eu").map(_.value), Right("prod-eu"))
    assertEquals(ClusterId.slug("kafka_1").map(_.value), Right("kafka-1"))
    assertEquals(ClusterId.slug("  Staging  ").map(_.value), Right("staging"))
    assertEquals(ClusterId.slug("a" * 100).map(_.value), Right("a" * ClusterId.MaxLength))
    assertEquals(ClusterId.slug(("a" * 63) + " b").map(_.value), Right("a" * 63))

    List("***", "производство", "", "   ").foreach { unsluggable =>
      ClusterId.slug(unsluggable) match {
        case Left(problem) =>
          assert(problem.contains(s"'$unsluggable'"), problem)
          assert(!problem.contains("kui.clusters"), s"slug error must stay transport-neutral: $problem")
        case Right(id) => fail(s"expected failure for '$unsluggable', got '${id.value}'")
      }
    }
  }

  property("every ClusterId.slug output satisfies ClusterId.from") {
    val names =
      Gen.nonEmptyListOf(Gen.oneOf(Gen.alphaNumChar, Gen.const(' '), Gen.oneOf('-', '_', '/', '.', 'é')))

    forAll(names.map(_.mkString)) { name =>
      ClusterId.slug(name) match {
        case Right(id) => ClusterId.from(id.value) == Right(id)
        case Left(_) => true
      }
    }
  }

  test("bounded 1..255 string identifiers validate boundaries, field names, and ordering") {
    def assertBounded[A](
        field: String,
        from: String => Either[ValidationError, A],
        unwrap: A => String
    )(using Ordering[A]): Unit = {
      val max = "x" * 255
      val tooLong = "x" * 256
      val expected = "1 to 255 characters"

      assertEquals(from("a").map(unwrap), Right("a"), clue = field)
      assertEquals(from(max).map(unwrap), Right(max), clue = field)
      assertEquals(from(""), Left(ValidationError.Format(field, expected, "")), clue = field)
      assertEquals(from(tooLong), Left(ValidationError.Format(field, expected, tooLong)), clue = field)

      val unsorted = List("z-item", "a-item", "m-item").map(raw => from(raw).toOption.get)
      assertEquals(unsorted.sorted.map(unwrap), List("a-item", "m-item", "z-item"), clue = field)
    }

    assertBounded("kafkaClusterId", KafkaClusterId.from, _.value)
    assertBounded("subject", Subject.from, _.value)
    assertBounded("connectName", ConnectName.from, _.value)
    assertBounded("connectorName", ConnectorName.from, _.value)
    assertBounded("userName", UserName.from, _.value)
    assertBounded("roleName", RoleName.from, _.value)
  }

  test("ServiceId enforces the lowercase slug contract, names 'serviceId', and orders lexicographically") {
    List("a", "topic", "schema-registry", "a" * 64).foreach { raw =>
      assertEquals(ServiceId.from(raw).map(_.value), Right(raw), clue = raw)
    }

    List("", "-lead", "trail-", "Topic", "a_b", "a" * 65).foreach { raw =>
      ServiceId.from(raw) match {
        case Left(ValidationError.Format(field, _, got)) =>
          assertEquals(field, "serviceId")
          assertEquals(got, raw)
        case other => fail(s"expected Format error for ServiceId '$raw', got $other")
      }
    }

    val services = List(ServiceId.unsafe("topic"), ServiceId.unsafe("cluster"), ServiceId.unsafe("message"))
    assertEquals(services.sorted.map(_.value), List("cluster", "message", "topic"))
  }

  test("CorrelationId refuses empty, over-long, and illegal characters, naming 'correlationId'") {
    assertEquals(CorrelationId.from("a").map(_.value), Right("a"))
    assertEquals(CorrelationId.from("A" * 64).map(_.value), Right("A" * 64))
    List("", "has space", "has_underscore", "a/b", "a" * 65).foreach { raw =>
      CorrelationId.from(raw) match {
        case Left(ValidationError.Format(field, _, got)) =>
          assertEquals(field, "correlationId")
          assertEquals(got, raw)
        case other => fail(s"expected Format error for CorrelationId '$raw', got $other")
      }
    }
  }

  test("non-negative numeric identifiers accept zero, reject negatives with exact fieldName, and sort") {
    def assertNonNegativeInt[A](
        field: String,
        from: Int => Either[ValidationError, A],
        unwrap: A => Int
    )(using Ordering[A]): Unit = {
      assertEquals(from(0).map(unwrap), Right(0), clue = field)
      assertEquals(from(Int.MaxValue).map(unwrap), Right(Int.MaxValue), clue = field)
      assertEquals(from(-1), Left(ValidationError.Range(field, Some("0"), None, "-1")), clue = field)
      assertEquals(
        from(Int.MinValue),
        Left(ValidationError.Range(field, Some("0"), None, Int.MinValue.toString)),
        clue = field
      )
      val unsorted = List(10, 0, 3).map(raw => from(raw).toOption.get)
      assertEquals(unsorted.sorted.map(unwrap), List(0, 3, 10), clue = field)
    }

    assertNonNegativeInt("partitionId", PartitionId.from, _.value)
    assertNonNegativeInt("brokerId", BrokerId.from, _.value)
    assertNonNegativeInt("schemaId", SchemaId.from, _.value)
    assertNonNegativeInt("taskId", TaskId.from, _.value)

    assertEquals(Offset.from(0L).map(_.value), Right(0L))
    assertEquals(Offset.from(-1L), Left(ValidationError.Range("offset", Some("0"), None, "-1")))
    assertEquals(
      Offset.from(Long.MinValue),
      Left(ValidationError.Range("offset", Some("0"), None, Long.MinValue.toString))
    )
    assertEquals(
      List(Offset.unsafe(20L), Offset.unsafe(0L), Offset.unsafe(5L)).sorted.map(_.value),
      List(0L, 5L, 20L)
    )
  }

  test("SerdeName.from validates with a structured ValidationError and fromString delegates to it") {
    List("String", "Int64", "SchemaRegistry", "my_custom.serde-1", "A" + "x" * 63).foreach { raw =>
      assertEquals(SerdeName.from(raw).map(_.value), Right(raw), clue = raw)
      assertEquals(SerdeName.fromString(raw).map(_.value), Right(raw), clue = raw)
    }

    List("", "1bad", "_bad", "bad name", "bad/name", "a" * 65).foreach { raw =>
      val error = SerdeName.from(raw)
      error match {
        case Left(err @ ValidationError.Format(field, _, got)) =>
          assertEquals(field, "serdeName")
          assertEquals(got, raw)
          assertEquals(SerdeName.fromString(raw), Left(err.message))
        case other => fail(s"expected Format error for '$raw', got $other")
      }
    }
  }

  test("SerdeName constants, Ordering[SerdeName], and Target.label match the Kafbat vocabulary") {
    val constants: List[(SerdeName, String)] = List(
      SerdeName.Fallback -> "Fallback",
      SerdeName.String -> "String",
      SerdeName.Int32 -> "Int32",
      SerdeName.Int64 -> "Int64",
      SerdeName.UInt32 -> "UInt32",
      SerdeName.UInt64 -> "UInt64",
      SerdeName.Uuid -> "UUID",
      SerdeName.Base64 -> "Base64",
      SerdeName.Hex -> "Hex",
      SerdeName.Json -> "Json",
      SerdeName.SchemaRegistry -> "SchemaRegistry"
    )

    assertEquals(constants.map(_._1.value), constants.map(_._2))
    assertEquals(constants.map(_._1).distinct.size, constants.size)
    constants.foreach { (serde, wire) =>
      assertEquals(SerdeName.from(wire), Right(serde), clue = wire)
    }

    val unsorted = List(SerdeName.Uuid, SerdeName.Base64, SerdeName.SchemaRegistry, SerdeName.Fallback)
    assertEquals(unsorted.sorted.map(_.value), List("Base64", "Fallback", "SchemaRegistry", "UUID"))

    assertEquals(Target.Key.label, "key")
    assertEquals(Target.Value.label, "value")
    assertEquals(Target.values.toList.map(_.label), List("key", "value"))
  }

  test("ASCII identifier smart constructors reject trailing newlines and control characters") {
    val withTrailingNewlines = List("abc\n", "abc\r\n", "a\nb", "a\tb", "a\u0000b")

    withTrailingNewlines.foreach { bad =>
      assert(ClusterId.from(bad).isLeft, s"ClusterId must reject '$bad'")
      assert(ServiceId.from(bad).isLeft, s"ServiceId must reject '$bad'")
      assert(TopicName.from(bad).isLeft, s"TopicName must reject '$bad'")
      assert(CorrelationId.from(bad).isLeft, s"CorrelationId must reject '$bad'")
      assert(SerdeName.from(bad).isLeft, s"SerdeName must reject '$bad'")
    }

    // Single- and two-character slug boundaries
    List("a", "0", "a0", "9z", "a-0", "a" + ("-" * 62) + "z").foreach { ok =>
      assertEquals(ClusterId.from(ok).map(_.value), Right(ok), clue = ok)
      assertEquals(ServiceId.from(ok).map(_.value), Right(ok), clue = ok)
    }
    List("--", "-a", "a-", "a" + ("-" * 63) + "z").foreach { bad =>
      assert(ClusterId.from(bad).isLeft, clue = bad)
      assert(ServiceId.from(bad).isLeft, clue = bad)
    }
  }

  test("UserName and RoleName reject blank strings, control characters, and Unicode line separators") {
    val rejected = List(
      " ",
      "   ",
      "\t",
      "\u3000",
      "ada\n",
      "ada\r\nbob",
      "ada\u0000bob",
      "\u001b[31mada",
      "ada\u2028bob",
      "ada\u2029bob"
    )

    rejected.foreach { bad =>
      UserName.from(bad) match {
        case Left(ValidationError.Format(field, _, got)) =>
          assertEquals(field, "userName")
          assertEquals(got, bad)
        case other => fail(s"expected UserName rejection for '$bad', got $other")
      }
      RoleName.from(bad) match {
        case Left(ValidationError.Format(field, _, got)) =>
          assertEquals(field, "roleName")
          assertEquals(got, bad)
        case other => fail(s"expected RoleName rejection for '$bad', got $other")
      }
    }

    List("ada", "Ada Lovelace", "Platform Admin", "Änne", "role:prod/ops").foreach { ok =>
      assertEquals(UserName.from(ok).map(_.value), Right(ok), clue = ok)
      assertEquals(RoleName.from(ok).map(_.value), Right(ok), clue = ok)
    }
  }
}
