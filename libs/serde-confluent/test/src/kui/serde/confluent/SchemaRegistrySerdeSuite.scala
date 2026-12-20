package kui.serde.confluent

import cats.data.NonEmptyList
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*

import kui.cache.{BoundedCache, CacheMetrics, TypedBoundedCache}
import kui.config.SafeUrl
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, TopicName}
import kui.serde.{
  DeserializeResult,
  PayloadKind,
  Serde,
  SerdeAutodetect,
  SerdeName,
  SerializeFailure,
  SerializeFailureReason,
  Target
}
import kui.testkit.KuiIOSuite

/** The serde end to end, against a registry that is a `Map` rather than a server.
  *
  * Everything below is a statement about what a *user* sees: a decoded record, a picker row that is or is not
  * offered, a sentence when something cannot work. The registry is faked at its own interface — three methods
  * — rather than at HTTP, so these tests say nothing about wire details that `SchemaRegistryHttpSuite`
  * already pins.
  */
final class SchemaRegistrySerdeSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod-eu")
  private val topic: TopicName = TopicName.unsafe("orders-v2")

  private val avroDefinition: String =
    """{"type":"record","name":"OrderPlaced","fields":[{"name":"id","type":"string"}]}"""

  private val avroSchema = RegistrySchema(11, SchemaType.Avro, avroDefinition)
  private val jsonSchema =
    RegistrySchema(
      12,
      SchemaType.Json,
      """{"type":"object","required":["id"],"properties":{"id":{"type":"string"}}}"""
    )
  private val protobufSchema =
    RegistrySchema(13, SchemaType.Protobuf, "syntax = \"proto3\"; message OrderPlaced { string id = 1; }")

  /** A registry that answers from two maps and counts what it was asked.
    *
    * The count is not decoration: "one registry call per distinct schema id, not one per record" is the
    * property the by-id cache exists for, and it can only be observed from the registry's side.
    */
  private def fake(
      byId: Map[Int, RegistrySchema],
      bySubject: Map[String, RegistrySchema],
      calls: Ref[IO, Int],
      failure: Option[KuiError] = None
  ): SchemaRegistry[IO] = new SchemaRegistry[IO] {
    def schemaById(id: Int): IO[Either[KuiError, RegistrySchema]] =
      calls.update(_ + 1) *> IO.pure(
        failure
          .toLeft(())
          .flatMap(_ =>
            byId.get(id).toRight(InfrastructureError.Unreachable("schema-registry", "no such id"))
          )
      )
    def latestForSubject(subject: String): IO[Either[KuiError, Option[RegistrySchema]]] =
      IO.pure(failure.toLeft(bySubject.get(subject)))
  }

  private def serde(registry: SchemaRegistry[IO]): Resource[IO, Serde[IO]] =
    BoundedCache
      .makeEither[IO, java.lang.Integer, String, ParsedSchema](
        "test.parsed",
        cluster,
        64L,
        None,
        CacheMetrics.noop[IO]
      )
      .map(parsed => SchemaRegistrySerde[IO](registry, parsed))

  private def avroRecord(id: String): Array[Byte] = {
    val schema = AvroPayload.parse(avroDefinition).fold(why => fail(why), identity)
    val body = AvroPayload.encode(schema, s"""{"id":"$id"}""").fold(why => fail(why), identity)
    WireFormat.frame(avroSchema.id, body)
  }

  private def decode(registry: SchemaRegistry[IO], bytes: Array[Byte]) =
    serde(registry).use(s => s.deserializer(topic, Target.Value).flatMap(_.deserialize(Nil, bytes)))

  test("an Avro record decodes to JSON and carries its schema's type, id and subject") {
    for {
      calls <- Ref.of[IO, Int](0)
      result <- decode(fake(Map(11 -> avroSchema), Map.empty, calls), avroRecord("o-1"))
    } yield result match {
      case Right(DeserializeResult(text, kind, properties)) =>
        assertEquals(text, """{"id":"o-1"}""")
        assertEquals(kind, PayloadKind.Json)
        assertEquals(properties.get("type").flatMap(_.asString), Some("AVRO"))
        assertEquals(properties.get("id").flatMap(_.asNumber).flatMap(_.toInt), Some(11))
        assertEquals(properties.get("subject").flatMap(_.asString), Some("orders-v2-value"))
      case Left(failure) => fail(s"expected a decode, got: ${failure.cause}")
    }
  }

  test("a page of records written by one producer costs one registry call, not one per record") {
    // The property belongs to `CachingSchemaRegistry`, so the serde is built over a cached registry here
    // rather than over the bare fake. This is the single reason that cache exists: a page of five hundred
    // records carries five hundred copies of one schema id, and one registry call is the difference between
    // a screen that draws and a registry that is knocked over by somebody scrolling.
    for {
      calls <- Ref.of[IO, Int](0)
      bare = fake(Map(11 -> avroSchema), Map.empty, calls)
      seen <- CachingSchemaRegistry
        .resource[IO](
          bare,
          SchemaRegistryConfig(NonEmptyList.one(SafeUrl.unsafe("http://registry:8081"))),
          cluster,
          CacheMetrics.noop[IO]
        )
        .flatMap(cached =>
          BoundedCache
            .makeEither[IO, java.lang.Integer, String, ParsedSchema](
              "test.parsed",
              cluster,
              64L,
              None,
              CacheMetrics.noop[IO]
            )
            .map(parsed => SchemaRegistrySerde[IO](cached, parsed))
        )
        .use(s =>
          s.deserializer(topic, Target.Value).flatMap { decoder =>
            List("a", "b", "c", "d", "e").traverse_(id => decoder.deserialize(Nil, avroRecord(id)))
          }
        ) *> calls.get
    } yield assertEquals(seen, 1)
  }

  test("a registry failure is never cached, so a registry that comes back is used again") {
    // The mistake this guards against is one line long and invisible: caching the `Either` rather than the
    // value turns one refused connection into an entry that keeps answering "down" long after the registry
    // is up.
    for {
      calls <- Ref.of[IO, Int](0)
      cached <- CachingSchemaRegistry
        .resource[IO](
          fake(Map.empty, Map.empty, calls),
          SchemaRegistryConfig(NonEmptyList.one(SafeUrl.unsafe("http://registry:8081"))),
          cluster,
          CacheMetrics.noop[IO]
        )
        .use(registry => registry.schemaById(11) *> registry.schemaById(11) *> calls.get)
    } yield assertEquals(cached, 2)
  }

  test("a JSON Schema record decodes to the JSON it carries, without being validated on the way in") {
    // The payload is missing the required `id`. It is in the topic; a viewer that refused to show it would
    // hide exactly the record somebody opened the screen to find.
    val record = WireFormat.frame(12, """{"unexpected":true}""".getBytes("UTF-8"))
    for {
      calls <- Ref.of[IO, Int](0)
      result <- decode(fake(Map(12 -> jsonSchema), Map.empty, calls), record)
    } yield assertEquals(result.map(_.text), Right("""{"unexpected":true}"""))
  }

  test("a JSON Schema record with invalid UTF-8 fails decoding while valid multi-byte and U+FFFD succeed") {
    val schemaIdWithHighBit = RegistrySchema(128, SchemaType.Json, jsonSchema.definition)
    val invalidUtf8Body =
      """{"name":"""".getBytes("UTF-8") ++ Array[Byte](0xc3.toByte, 0x28.toByte) ++ """"}""".getBytes("UTF-8")
    val multibyteBody = """{"name":"Łódź € 中 🚀"}""".getBytes("UTF-8")
    val validReplacementBody =
      """{"name":"""".getBytes("UTF-8") ++
        Array[Byte](0xef.toByte, 0xbf.toByte, 0xbd.toByte) ++
        """"}""".getBytes("UTF-8")

    for {
      calls <- Ref.of[IO, Int](0)
      reg = fake(Map(12 -> jsonSchema, 128 -> schemaIdWithHighBit), Map.empty, calls)
      invalidResult <- decode(reg, WireFormat.frame(12, invalidUtf8Body))
      multibyteResult <- decode(reg, WireFormat.frame(128, multibyteBody))
      replacementResult <- decode(reg, WireFormat.frame(128, validReplacementBody))
    } yield {
      assert(invalidResult.isLeft, s"expected invalid UTF-8 decode failure, got $invalidResult")
      assert(invalidResult.left.exists(_.cause.contains("not valid UTF-8")), invalidResult.toString)
      assertEquals(multibyteResult.map(_.text), Right("""{"name":"Łódź € 中 🚀"}"""))
      assertEquals(replacementResult.map(_.text), Right("{\"name\":\"\uFFFD\"}"))
    }
  }

  /** A parsed-schema cache that counts the loads it actually runs, and refuses `get`/`put`/`getOrLoad`
    * outright: the serde must read through `getOrLoadEither`, which coalesces concurrent misses with typed
    * parse failures.
    */
  private def countingCache(
      underlying: TypedBoundedCache[IO, java.lang.Integer, String, ParsedSchema],
      loads: Ref[IO, Int]
  ): TypedBoundedCache[IO, java.lang.Integer, String, ParsedSchema] =
    new TypedBoundedCache[IO, java.lang.Integer, String, ParsedSchema] {
      def get(key: java.lang.Integer): IO[Option[ParsedSchema]] =
        IO.raiseError(new AssertionError("the serde used get instead of getOrLoadEither"))
      def getOrLoad(key: java.lang.Integer)(load: => IO[ParsedSchema]): IO[ParsedSchema] =
        IO.raiseError(new AssertionError("the serde used getOrLoad instead of getOrLoadEither"))
      def getOrLoadEither(key: java.lang.Integer)(
          load: => IO[Either[String, ParsedSchema]]
      ): IO[Either[String, ParsedSchema]] =
        underlying.getOrLoadEither(key)(loads.update(_ + 1) *> load)
      def put(key: java.lang.Integer, value: ParsedSchema): IO[Unit] =
        IO.raiseError(new AssertionError("the serde used put instead of getOrLoadEither"))
      def invalidate(key: java.lang.Integer): IO[Unit] = underlying.invalidate(key)
      def invalidateAll: IO[Unit] = underlying.invalidateAll
      def stats: IO[kui.cache.CacheStats] = underlying.stats
    }

  private def parsedCache: Resource[IO, TypedBoundedCache[IO, java.lang.Integer, String, ParsedSchema]] =
    BoundedCache.makeEither[IO, java.lang.Integer, String, ParsedSchema](
      "test.parsed",
      cluster,
      64L,
      None,
      CacheMetrics.noop[IO]
    )

  test("concurrent records naming one unseen schema id parse it once, not once per record") {
    for {
      calls <- Ref.of[IO, Int](0)
      loads <- Ref.of[IO, Int](0)
      results <- parsedCache.use { underlying =>
        val serde = SchemaRegistrySerde[IO](
          fake(Map(11 -> avroSchema), Map.empty, calls),
          countingCache(underlying, loads)
        )
        serde.deserializer(topic, Target.Value).flatMap { decoder =>
          (1 to 20).toList.parTraverse(i => decoder.deserialize(Nil, avroRecord(s"o-$i")))
        }
      }
      parsedTimes <- loads.get
    } yield {
      assert(results.forall(_.isRight), results.toString)
      assertEquals(parsedTimes, 1)
    }
  }

  test("concurrent valid and malformed Avro records reuse the compiled codec without poisoning") {
    val malformed = WireFormat.frame(avroSchema.id, Array[Byte](-1, -1, -1, -1, -1))
    for {
      calls <- Ref.of[IO, Int](0)
      loads <- Ref.of[IO, Int](0)
      outcome <- parsedCache.use { underlying =>
        val serde = SchemaRegistrySerde[IO](
          fake(Map(11 -> avroSchema), Map.empty, calls),
          countingCache(underlying, loads)
        )
        serde.deserializer(topic, Target.Value).flatMap { decoder =>
          val mixed = (1 to 60).toList.parTraverse { i =>
            if i % 3 == 0 then decoder.deserialize(Nil, malformed).map(res => (i, false, res))
            else decoder.deserialize(Nil, avroRecord(s"o-$i")).map(res => (i, true, res))
          }
          val followUp = (61 to 70).toList
            .parTraverse(i => decoder.deserialize(Nil, avroRecord(s"o-$i")).map(res => (i, res)))
          (mixed, followUp).tupled
        }
      }
      parsedTimes <- loads.get
    } yield {
      assertEquals(parsedTimes, 1)
      outcome._1.foreach { (i, expectValid, result) =>
        if expectValid then assertEquals(result.map(_.text), Right(s"""{"id":"o-$i"}"""))
        else assert(result.isLeft, s"expected malformed record at $i to fail, got $result")
      }
      outcome._2.foreach { (i, result) =>
        assertEquals(result.map(_.text), Right(s"""{"id":"o-$i"}"""))
      }
    }
  }

  test("a schema that cannot be parsed fails the record with the parser's reason and is not cached") {
    val broken =
      RegistrySchema(21, SchemaType.Avro, """{"type":"record","name":"Broken","fields":[{"name":1}]}""")
    val record = WireFormat.frame(21, Array[Byte](2, 'x'.toByte))

    for {
      calls <- Ref.of[IO, Int](0)
      loads <- Ref.of[IO, Int](0)
      outcome <- parsedCache.use { underlying =>
        val serde =
          SchemaRegistrySerde[IO](fake(Map(21 -> broken), Map.empty, calls), countingCache(underlying, loads))
        serde.deserializer(topic, Target.Value).flatMap { decoder =>
          (decoder.deserialize(Nil, record), decoder.deserialize(Nil, record)).tupled
            .product(underlying.stats)
        }
      }
      parsedTimes <- loads.get
    } yield {
      val first = outcome._1._1
      val second = outcome._1._2
      val stats = outcome._2
      val expected = AvroPayload.parse(broken.definition).left.toOption
      assert(expected.isDefined, "the fixture schema parsed, so the case proves nothing")
      assertEquals(first.left.map(_.cause), Left(expected.getOrElse("")))
      assertEquals(second.left.map(_.cause), Left(expected.getOrElse("")))
      assertEquals(parsedTimes, 2, "a parse failure was cached, so a corrected schema would never be seen")
      assertEquals(stats.size, 0L)
    }
  }

  test("a JSON Schema record is read without compiling its schema, even one the validator cannot compile") {
    // Reading never validates, so the schema text is irrelevant to a read. A schema the validator cannot
    // compile must therefore not cost the operator the record — nor occupy a cache slot.
    val uncompilable = RegistrySchema(22, SchemaType.Json, "this is not a JSON Schema {")
    val record = WireFormat.frame(22, """{"id":"o-1"}""".getBytes("UTF-8"))

    for {
      calls <- Ref.of[IO, Int](0)
      loads <- Ref.of[IO, Int](0)
      outcome <- parsedCache.use { underlying =>
        val serde =
          SchemaRegistrySerde[IO](
            fake(Map(22 -> uncompilable), Map.empty, calls),
            countingCache(underlying, loads)
          )
        serde.deserializer(topic, Target.Value).flatMap(_.deserialize(Nil, record)).product(underlying.stats)
      }
      parsedTimes <- loads.get
    } yield {
      assert(JsonSchemaPayload.parse(uncompilable.definition).isLeft, "the fixture schema compiled")
      outcome._1 match {
        case Right(decoded) =>
          assertEquals(decoded.text, """{"id":"o-1"}""")
          assertEquals(decoded.properties.get("type").flatMap(_.asString), Some("JSON"))
          assertEquals(decoded.properties.get("id").flatMap(_.asNumber).flatMap(_.toInt), Some(22))
        case Left(failure) => fail(s"expected a decoded record, got ${failure.cause}")
      }
      assertEquals(parsedTimes, 0, "the read path compiled a JSON Schema it does not use")
      assertEquals(outcome._2.size, 0L)
    }
  }

  test("a Protobuf record decodes against the .proto text the registry returned") {
    // The body is Confluent's Protobuf framing: `00` for "the first message of the schema", then
    // `0a 03 6f 2d 31` — field 1, length-delimited, three bytes, "o-1".
    val body = Array[Byte](0, 0x0a, 0x03, 'o'.toByte, '-'.toByte, '1'.toByte)
    for {
      calls <- Ref.of[IO, Int](0)
      result <- decode(fake(Map(13 -> protobufSchema), Map.empty, calls), WireFormat.frame(13, body))
    } yield result match {
      case Right(decoded) =>
        assert(decoded.text.contains("\"id\""), decoded.text)
        assert(decoded.text.contains("o-1"), decoded.text)
      case Left(failure) => fail(s"expected a decoded record, got ${failure.cause}")
    }
  }

  test("producing a Protobuf record is refused before the write, with the reason") {
    // Reading Protobuf works; writing it does not, and a record KUI encoded wrongly would outlive the
    // mistake in the topic. The refusal happens before anything is sent.
    for {
      calls <- Ref.of[IO, Int](0)
      registry = fake(Map(13 -> protobufSchema), Map(s"${topic.value}-value" -> protobufSchema), calls)
      written <- serde(registry).use(
        _.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"id":"o-1"}""", Nil))
      )
    } yield written match {
      case Left(failure) => assert(failure.cause.contains("cannot yet write"), failure.cause)
      case Right(_) => fail("expected the write to be refused")
    }
  }

  test("a payload with no registry header fails on the record and names the serdes to try instead") {
    for {
      calls <- Ref.of[IO, Int](0)
      result <- decode(fake(Map.empty, Map.empty, calls), """{"plain":"json"}""".getBytes("UTF-8"))
      seen <- calls.get
    } yield {
      assert(result.left.exists(_.cause.contains("String")), result)
      // Nothing was asked of the registry: the header settled it.
      assertEquals(seen, 0)
    }
  }

  test("a registry that fails mid-browse puts its sentence on the record, not on the stream") {
    for {
      calls <- Ref.of[IO, Int](0)
      registry = fake(Map.empty, Map.empty, calls, Some(InfrastructureError.AuthFailed("schema-registry")))
      result <- decode(registry, avroRecord("o-1"))
    } yield assert(result.isLeft, result)
  }

  test("decoding capability is independent of subject naming while preference is not") {
    for {
      calls <- Ref.of[IO, Int](0)
      withSubject = fake(Map.empty, Map("orders-v2-value" -> avroSchema), calls)
      without = fake(Map.empty, Map.empty, calls)
      yes <- serde(withSubject).use(_.canDeserialize(topic, Target.Value))
      no <- serde(without).use(_.preferable(topic, Target.Value))
      keyToo <- serde(withSubject).use(_.canDeserialize(topic, Target.Key))
    } yield {
      assert(yes)
      assert(!no)
      assert(keyToo)
    }
  }

  test("a registry that cannot be reached leaves the picker drawable rather than throwing") {
    for {
      calls <- Ref.of[IO, Int](0)
      registry = fake(Map.empty, Map.empty, calls, Some(InfrastructureError.AuthFailed("schema-registry")))
      offered <- serde(registry).use(_.preferable(topic, Target.Value))
    } yield assert(!offered)
  }

  test("schema-ID autodetection decodes RecordNameStrategy without a topic subject") {
    for {
      calls <- Ref.of[IO, Int](0)
      registry = fake(Map(11 -> avroSchema), Map("OrderPlaced" -> avroSchema), calls)
      ranked <- serde(registry).use(s =>
        SerdeAutodetect.rank(List(s), topic, Target.Value, Some(avroRecord("o-1")))
      )
      noSample <- serde(registry).use(s => SerdeAutodetect.rank(List(s), topic, Target.Value, None))
    } yield {
      assertEquals(ranked, List(SerdeName.SchemaRegistry))
      assertEquals(noSample, Nil)
    }
  }

  test("the schema panel shows a JSON Schema as its own produce-form projection, and an Avro one as none") {
    for {
      calls <- Ref.of[IO, Int](0)
      avro <- serde(fake(Map.empty, Map("orders-v2-value" -> avroSchema), calls))
        .use(_.schema(topic, Target.Value))
      json <- serde(fake(Map.empty, Map("orders-v2-value" -> jsonSchema), calls))
        .use(_.schema(topic, Target.Value))
    } yield {
      assertEquals(avro.map(_.schemaType), Some("AVRO"))
      assertEquals(avro.flatMap(_.jsonSchema), None)
      assertEquals(json.flatMap(_.jsonSchema), Some(jsonSchema.definition))
    }
  }

  test("producing writes the header of the subject's latest schema in front of the encoded body") {
    for {
      calls <- Ref.of[IO, Int](0)
      registry = fake(Map(11 -> avroSchema), Map("orders-v2-value" -> avroSchema), calls)
      bytes <- serde(registry).use(s =>
        s.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"id":"o-9"}""", Nil))
      )
      written = bytes.fold(failure => fail(failure.cause), identity)
      decoded <- decode(registry, written)
    } yield assertEquals(decoded.map(_.text), Right("""{"id":"o-9"}"""))
  }

  test("producing to a topic whose subject is not registered says so and says what to do") {
    for {
      calls <- Ref.of[IO, Int](0)
      result <- serde(fake(Map.empty, Map.empty, calls)).use(s =>
        s.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"id":"o-9"}""", Nil))
      )
    } yield assert(result.left.exists(_.cause.contains("subject")), result)
  }

  test("the subject parameter overrides the derived one, for a topic that does not follow the convention") {
    for {
      calls <- Ref.of[IO, Int](0)
      registry = fake(Map(11 -> avroSchema), Map("orders.v2.OrderPlaced" -> avroSchema), calls)
      result <- serde(registry).use(s =>
        s.serializer(
          topic,
          Target.Value,
          Map(SchemaRegistrySerde.SubjectParameter -> "orders.v2.OrderPlaced")
        ).flatMap(_.serialize("""{"id":"o-9"}""", Nil))
      )
    } yield assert(result.isRight, result)
  }

  test("the parameter the produce form renders defaults to the conventional subject") {
    for {
      calls <- Ref.of[IO, Int](0)
      params <- serde(fake(Map.empty, Map.empty, calls)).use(_.parameters(topic, Target.Value))
    } yield {
      assertEquals(params.map(_.name), List(SchemaRegistrySerde.SubjectParameter))
      assertEquals(params.headOption.flatMap(_.default), Some("orders-v2-value"))
    }
  }

  test("producing classifies registry outages, missing subjects, unsupported writes, and validation errors") {
    val outage = InfrastructureError.Unreachable("schema-registry", "connection refused")
    val brokenSchema = RegistrySchema(14, SchemaType.Avro, "not valid avro schema")

    for {
      calls <- Ref.of[IO, Int](0)
      outageResult <- serde(fake(Map.empty, Map.empty, calls, Some(outage))).use(s =>
        s.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"id":"o-1"}""", Nil))
      )
      missingResult <- serde(fake(Map.empty, Map.empty, calls)).use(s =>
        s.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"id":"o-1"}""", Nil))
      )
      protobufResult <- serde(
        fake(Map(13 -> protobufSchema), Map(s"${topic.value}-value" -> protobufSchema), calls)
      ).use(s => s.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"id":"o-1"}""", Nil)))
      validationResult <- serde(
        fake(Map(12 -> jsonSchema), Map(s"${topic.value}-value" -> jsonSchema), calls)
      ).use(s => s.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"wrong":1}""", Nil)))
      unparseableResult <- serde(
        fake(Map(14 -> brokenSchema), Map(s"${topic.value}-value" -> brokenSchema), calls)
      ).use(s => s.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize("""{"id":"o-1"}""", Nil)))
    } yield {
      outageResult match {
        case Left(failure) =>
          assertEquals(failure.reason, SerializeFailureReason.Registry)
          assertEquals(failure.toKuiError, outage)
          assert(failure.toKuiError.isInstanceOf[InfrastructureError])
        case Right(_) => fail("expected registry outage failure")
      }

      missingResult match {
        case Left(failure) =>
          assertEquals(failure.reason, SerializeFailureReason.Validation)
          assertEquals(failure.toKuiError.code, ErrorCode.SchemaNotFound)
          assert(failure.toKuiError.isInstanceOf[ApplicationError])
        case Right(_) => fail("expected missing subject failure")
      }

      protobufResult match {
        case Left(failure) =>
          assertEquals(failure.reason, SerializeFailureReason.Encode)
          assertEquals(failure.toKuiError.code, ErrorCode.Unsupported)
          assert(failure.toKuiError.isInstanceOf[ApplicationError])
        case Right(_) => fail("expected unsupported Protobuf write failure")
      }

      validationResult match {
        case Left(failure) =>
          assertEquals(failure.reason, SerializeFailureReason.Validation)
          assertEquals(failure.toKuiError.code, ErrorCode.Validation)
        case Right(_) => fail("expected JSON Schema validation failure")
      }

      unparseableResult match {
        case Left(failure) =>
          assertEquals(failure.reason, SerializeFailureReason.Encode)
          assertEquals(failure.toKuiError, ApplicationError.InvalidState(failure.cause))
          assertEquals(failure.toKuiError.code, ErrorCode.InvalidState)
          assert(failure.toKuiError.isInstanceOf[ApplicationError])
        case Right(_) => fail("expected unparseable schema encode failure")
      }

      // Compatibility: 2-arg apply, 2-arg auxiliary constructor, and copy remain source/binary compatible.
      val compatApply = SerializeFailure(SerdeName.SchemaRegistry, "bad payload")
      val compatCtor = new SerializeFailure(SerdeName.SchemaRegistry, "bad payload")
      assertEquals(compatApply, compatCtor)
      assertEquals(compatApply.reason, SerializeFailureReason.Validation)
      assertEquals(compatApply.toKuiError, ApplicationError.Invalid("bad payload", Nil))
      assertEquals(compatApply.copy(cause = "updated").toKuiError, ApplicationError.Invalid("updated", Nil))
    }
  }

  test("SchemaRegistrySerde remains source-compatible with a plain BoundedCache without caching failures") {
    val broken =
      RegistrySchema(25, SchemaType.Avro, """{"type":"record","name":"Broken","fields":[{"name":1}]}""")
    val badRecord = WireFormat.frame(25, Array[Byte](2, 'x'.toByte))

    for {
      calls <- Ref.of[IO, Int](0)
      reg = fake(Map(11 -> avroSchema, 25 -> broken), Map.empty, calls)
      outcome <- BoundedCache
        .make[IO, java.lang.Integer, ParsedSchema]("test.plain", cluster, 64L, None, CacheMetrics.noop[IO])
        .use { plainCache =>
          val compatSerde = SchemaRegistrySerde[IO](reg, plainCache)
          compatSerde.deserializer(topic, Target.Value).flatMap { decoder =>
            for {
              ok <- decoder.deserialize(Nil, avroRecord("compat-1"))
              bad <- decoder.deserialize(Nil, badRecord)
              cachedGood <- plainCache.get(java.lang.Integer.valueOf(11))
              cachedBad <- plainCache.get(java.lang.Integer.valueOf(25))
            } yield (ok, bad, cachedGood, cachedBad)
          }
        }
    } yield {
      assertEquals(outcome._1.map(_.text), Right("""{"id":"compat-1"}"""))
      assert(outcome._2.isLeft, outcome._2.toString)
      assert(outcome._3.isDefined)
      assertEquals(outcome._4, None)
    }
  }
}
