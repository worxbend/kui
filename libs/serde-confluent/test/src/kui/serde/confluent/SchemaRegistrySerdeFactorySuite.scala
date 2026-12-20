package kui.serde.confluent

import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import io.circe.Json
import sttp.client4.Backend
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.model.StatusCode

import kui.cache.{BoundedCache, CacheMetrics}
import kui.config.{SafeUrl, UpstreamAuthConfig, UrlPolicy}
import kui.http.upstream.UpstreamCredentials
import kui.kernel.error.{InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Secret, ServiceId, TopicName}
import kui.observability.Telemetry
import kui.serde.SerdeResolution.{PatternRule, Rules}
import kui.serde.{ClusterSerdes, Deserializers, SerdeName, SerdeProfile, SerdeUse, Target}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The seam itself: what `ClusterSerdes` gets when the registry is up, and what it gets when it is not.
  *
  * This is the suite that matters most, because the failure it guards against is silent. A factory that threw
  * on an unreachable registry would take a cluster down at startup; one that returned nothing would leave an
  * operator who configured Avro staring at a picker with no Avro in it and no way to tell a typo from an
  * outage (ADR-032). Neither of those looks like a bug until somebody is on call.
  */
final class SchemaRegistrySerdeFactorySuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod-eu")
  private val topic: TopicName = TopicName.unsafe("orders-v2")
  private val profile: SerdeProfile = SerdeProfile.unconfigured(cluster, version = 1L)

  private def url(raw: String): SafeUrl =
    SafeUrl.from(raw, UrlPolicy.Dev).fold(error => fail(error.message), identity)

  // `UrlPolicy.Dev` for the same reason the stub listens on loopback: `Strict` refuses `localhost`
  // outright, so a strict config would fail on the address before any of this file's subject matter -
  // the probe, the disabled row, the refusal - had a chance to happen.
  private val config: SchemaRegistryConfig =
    SchemaRegistryConfig(urls = NonEmptyList.one(url("http://localhost:8081")), urlPolicy = UrlPolicy.Dev)

  private def factory(backend: Backend[IO]) =
    for {
      logger <- FakeStructuredLogger[IO]
    } yield SchemaRegistrySerdeFactory[IO](
      config,
      backend,
      Telemetry.noop[IO],
      ServiceId.unsafe("message"),
      logger,
      CacheMetrics.noop[IO]
    )

  private def answering(status: StatusCode, body: String): Backend[IO] =
    BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust(body, status): sttp.client4.Response[StubBody]))

  private val refusing: Backend[IO] =
    BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.raiseError[sttp.client4.Response[StubBody]](new java.net.ConnectException("refused"))
      )

  test("a registry that answers the probe with a 404 is a working registry") {
    // 404 for a subject nobody registered is the *healthy* answer: the registry replied.
    factory(answering(StatusCode.NotFound, "")).flatMap { built =>
      built.create(profile).use(result => IO(assert(result.isRight, result)))
    }
  }

  test("a registry that cannot be reached yields a reason, not an exception and not an absence") {
    factory(refusing).flatMap { built =>
      built.create(profile).use {
        case Left(reason) => IO(assert(reason.contains("could not be reached"), reason))
        case Right(_) => IO(fail("a refused connection must not produce a working serde"))
      }
    }
  }

  test("a registry that rejects KUI's credentials also yields a reason") {
    factory(answering(StatusCode.Unauthorized, "")).flatMap { built =>
      built.create(profile).use {
        case Left(reason) => IO(assert(reason.nonEmpty, reason))
        case Right(_) => IO(fail("a rejected credential must not produce a working serde"))
      }
    }
  }

  test("an unreachable registry becomes a disabled picker row, not a missing one") {
    factory(refusing).flatMap { built =>
      ClusterSerdes
        .resource[IO](profile, List(built))
        .use(_.suggest(topic, Target.Value, SerdeUse.Deserialize))
        .map { rows =>
          val registryRow = rows.find(_.name == SerdeName.SchemaRegistry)
          assert(registryRow.isDefined, rows.map(_.name))
          assertEquals(registryRow.map(_.available), Some(false))
          assert(registryRow.flatMap(_.unavailableReason).exists(_.nonEmpty))
        }
    }
  }

  test("asking for the serde by name while its registry is down is KUI-SERDE-UNAVAILABLE, never Fallback") {
    // The live defect this module closes: before it existed, the picker offered `SchemaRegistry` and
    // resolution quietly handed back `Fallback`, so a user saw Base64 and no explanation.
    factory(refusing).flatMap { built =>
      ClusterSerdes
        .resource[IO](profile, List(built))
        .use(_.resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry)))
        .map {
          case Left(error) => assertEquals(error.code.wire, "KUI-SERDE-UNAVAILABLE")
          case Right(serde) => fail(s"expected a refusal, got ${serde.name}")
        }
    }
  }

  // ------------------------------------------------------------------ a registry that comes back

  private val avroDefinition: String =
    """{"type":"record","name":"OrderPlaced","fields":[{"name":"id","type":"string"}]}"""

  private val schemaId: Int = 11

  /** A registry that refuses every connection until `up` is set, and from then on answers like a healthy one:
    * the schema by id for the one schema it has, and 404 for everything else — the probe's subject included.
    */
  private def recovering(up: Ref[IO, Boolean]): Backend[IO] = {
    val schema = Json
      .obj("schema" -> Json.fromString(avroDefinition), "schemaType" -> Json.fromString("AVRO"))
      .noSpaces
    BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        up.get.flatMap { answering =>
          if !answering then
            IO.raiseError[sttp.client4.Response[StubBody]](new java.net.ConnectException("refused"))
          else if request.uri.path == List("schemas", "ids", schemaId.toString) then
            IO.pure(ResponseStub.adjust(schema, StatusCode.Ok): sttp.client4.Response[StubBody])
          else IO.pure(ResponseStub.adjust("", StatusCode.NotFound): sttp.client4.Response[StubBody])
        }
      }
  }

  private def framedAvro(id: String): Array[Byte] = {
    val schema = AvroPayload.parse(avroDefinition).fold(why => fail(why), identity)
    val body = AvroPayload.encode(schema, s"""{"id":"$id"}""").fold(why => fail(why), identity)
    WireFormat.frame(schemaId, body)
  }

  test("a registry that was down at startup is decoding again once it answers, without restarting KUI") {
    // The rolling-deploy case: KUI and its registry restart together, KUI's probe loses the race, and every
    // Avro, Protobuf and JSON-Schema topic used to stay on the fallback until KUI was restarted a second
    // time. The factory is the real one, so this is the probe, the caches and the decode end to end.
    val routed = SerdeProfile(
      cluster,
      version = 1L,
      Rules(List(PatternRule("orders.*".r, SerdeName.SchemaRegistry, Target.Value)), None, None),
      Map.empty
    )
    val record = framedAvro("o-1")

    val program = for {
      up <- Ref.of[IO, Boolean](false)
      built <- factory(recovering(up))
      outcome <- ClusterSerdes.resource[IO](routed, List(built)).use { serdes =>
        for {
          down <- serdes.resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
          noteWhileDown <- serdes.unavailableChoiceF(topic, Target.Value)
          _ <- up.set(true)
          _ <- IO.sleep(ClusterSerdes.DefaultRetryAfter)
          recovered <- serdes.resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
          noteAfter <- serdes.unavailableChoiceF(topic, Target.Value)
          decoded <- recovered.traverse { serde =>
            for {
              primary <- serde.deserializer(topic, Target.Value)
              fallback <- serdes.fallback.deserializer(topic, Target.Value)
              result <- Deserializers.withFallback(primary, fallback, Nil, Some(record))
            } yield result
          }
        } yield (down, noteWhileDown, recovered.map(_.name), noteAfter, decoded)
      }
    } yield outcome

    TestControl.executeEmbed(program).map { (down, noteWhileDown, recovered, noteAfter, decoded) =>
      assertEquals(down.swap.toOption.map(_.code.wire), Some("KUI-SERDE-UNAVAILABLE"))
      assertEquals(noteWhileDown.map(_._1), Some(SerdeName.SchemaRegistry))

      assertEquals(recovered, Right(SerdeName.SchemaRegistry))
      assertEquals(noteAfter, None, "a recovered registry is still reported as unusable")
      decoded match {
        case Right((result, failure)) =>
          assertEquals(failure.map(_.cause), None, "the record went through the fallback")
          assertEquals(result.text, """{"id":"o-1"}""")
          assertEquals(result.kind, kui.serde.PayloadKind.Json)
        case Left(error) => fail(s"the recovered registry serde was refused: ${error.message}")
      }
    }
  }

  // ------------------------------------------------------------------ resource ownership on probe failure

  private def stubRegistry(probeResult: IO[Either[KuiError, Option[RegistrySchema]]]): SchemaRegistry[IO] =
    new SchemaRegistry[IO] {
      def schemaById(id: Int): IO[Either[KuiError, RegistrySchema]] =
        IO.pure(Left(InfrastructureError.Unreachable("schema-registry", "unused in test")))
      def latestForSubject(subject: String): IO[Either[KuiError, Option[RegistrySchema]]] =
        probeResult
    }

  test("a failed probe releases registry resources immediately and never allocates the parsed cache") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      acquireRegistry = Resource.make(
        events
          .update(_ :+ "registry:acquire")
          .as(
            stubRegistry(
              IO.pure(Left(InfrastructureError.Unreachable("schema-registry", "connection refused")))
            )
          )
      )(_ => events.update(_ :+ "registry:release"))
      acquireParsed = Resource
        .make(events.update(_ :+ "parsed:acquire"))(_ => events.update(_ :+ "parsed:release"))
        .flatMap(_ =>
          BoundedCache.makeEither[IO, java.lang.Integer, String, ParsedSchema](
            "serde.registry.parsed",
            cluster,
            16L,
            ttl = None,
            CacheMetrics.noop[IO]
          )
        )
      allocated <- SchemaRegistrySerdeFactory.assemble[IO](acquireRegistry, acquireParsed).allocated
      outcome = allocated._1
      releaseOuter = allocated._2
      beforeOuterRelease <- events.get
      _ <- releaseOuter
      afterOuterRelease <- events.get
    } yield {
      assert(outcome.isLeft, s"expected Left on failed probe, got $outcome")
      assertEquals(
        beforeOuterRelease,
        List("registry:acquire", "registry:release"),
        "registry client and caches must be released immediately on probe Left, before outer Resource closes"
      )
      assertEquals(
        afterOuterRelease,
        List("registry:acquire", "registry:release"),
        "outer release on a probe Left must be a no-op and must not double-release"
      )
    }
  }

  test(
    "cancelling a probe in flight releases registry resources immediately without allocating parsed cache"
  ) {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      probeStarted <- Deferred[IO, Unit]
      acquireRegistry = Resource.make(
        events
          .update(_ :+ "registry:acquire")
          .as(
            stubRegistry(probeStarted.complete(()) >> IO.never)
          )
      )(_ => events.update(_ :+ "registry:release"))
      acquireParsed = Resource
        .make(events.update(_ :+ "parsed:acquire"))(_ => events.update(_ :+ "parsed:release"))
        .flatMap(_ =>
          BoundedCache.makeEither[IO, java.lang.Integer, String, ParsedSchema](
            "serde.registry.parsed",
            cluster,
            16L,
            ttl = None,
            CacheMetrics.noop[IO]
          )
        )
      fiber <- SchemaRegistrySerdeFactory.assemble[IO](acquireRegistry, acquireParsed).allocated.start
      _ <- probeStarted.get
      _ <- fiber.cancel
      recorded <- events.get
    } yield assertEquals(recorded, List("registry:acquire", "registry:release"))
  }

  test("a healthy probe keeps both resources alive until release and closes them in LIFO order") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      acquireRegistry = Resource.make(
        events.update(_ :+ "registry:acquire").as(stubRegistry(IO.pure(Right(None))))
      )(_ => events.update(_ :+ "registry:release"))
      acquireParsed = Resource
        .make(events.update(_ :+ "parsed:acquire"))(_ => events.update(_ :+ "parsed:release"))
        .flatMap(_ =>
          BoundedCache.makeEither[IO, java.lang.Integer, String, ParsedSchema](
            "serde.registry.parsed",
            cluster,
            16L,
            ttl = None,
            CacheMetrics.noop[IO]
          )
        )
      allocated <- SchemaRegistrySerdeFactory.assemble[IO](acquireRegistry, acquireParsed).allocated
      outcome = allocated._1
      releaseOuter = allocated._2
      whileOpen <- events.get
      _ <- releaseOuter
      afterRelease <- events.get
    } yield {
      assert(outcome.isRight, s"expected Right on healthy probe, got $outcome")
      assertEquals(whileOpen, List("registry:acquire", "parsed:acquire"))
      assertEquals(
        afterRelease,
        List("registry:acquire", "parsed:acquire", "parsed:release", "registry:release")
      )
    }
  }

  test("withCredentials authenticates probe and schema fetches using OAuth UpstreamCredentials") {
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      tokenEndpoint = SafeUrl.unsafe("https://auth.example.test/oauth/token"),
      clientId = "kui-message",
      clientSecret = Secret("oauth-client-secret"),
      scope = Some("registry.read")
    )
    val tokenBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.pure(
          ResponseStub.adjust(
            """{"access_token":"oauth-factory-token","expires_in":300}""",
            StatusCode.Ok
          ): sttp.client4.Response[StubBody]
        )
      )
    val schemaBody = Json
      .obj("schema" -> Json.fromString(avroDefinition), "schemaType" -> Json.fromString("AVRO"))
      .noSpaces
    val registryBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        val hasOAuth = request.headers.exists(header =>
          header.name == "Authorization" && header.value == "Bearer oauth-factory-token"
        )
        val response =
          if !hasOAuth then ResponseStub.adjust("", StatusCode.Unauthorized)
          else if request.uri.path == List("schemas", "ids", schemaId.toString) then
            ResponseStub.adjust(schemaBody, StatusCode.Ok)
          else ResponseStub.adjust("", StatusCode.NotFound)
        IO.pure(response: sttp.client4.Response[StubBody])
      }

    for {
      logger <- FakeStructuredLogger[IO]
      record = framedAvro("oauth-1")
      decoded <- UpstreamCredentials.withBackend[IO](oauthConfig, tokenBackend).use { credentials =>
        val oauthFactory = SchemaRegistrySerdeFactory.withCredentials[IO](
          config = config.copy(auth = SchemaRegistryAuth.External),
          credentials = credentials,
          underlying = registryBackend,
          telemetry = Telemetry.noop[IO],
          service = ServiceId.unsafe("message"),
          logger = logger,
          metrics = CacheMetrics.noop[IO]
        )
        oauthFactory.create(profile).use {
          case Left(reason) => IO.raiseError(new AssertionError(s"expected OAuth serde, got Left($reason)"))
          case Right(serde) =>
            serde.deserializer(topic, Target.Value).flatMap(_.deserialize(Nil, record))
        }
      }
    } yield decoded match {
      case Right(result) => assertEquals(result.text, """{"id":"oauth-1"}""")
      case Left(failure) => fail(s"OAuth schema decode failed: $failure")
    }
  }

  test("withCredentials degrades cleanly to disabled serde when OAuth token endpoint rejects credentials") {
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      tokenEndpoint = SafeUrl.unsafe("https://auth.example.test/oauth/token"),
      clientId = "kui-message",
      clientSecret = Secret("bad-oauth-secret"),
      scope = None
    )
    val rejectingTokenBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("bad client secret", StatusCode.Unauthorized)))

    for {
      logger <- FakeStructuredLogger[IO]
      rows <- UpstreamCredentials.withBackend[IO](oauthConfig, rejectingTokenBackend).use { credentials =>
        val oauthFactory = SchemaRegistrySerdeFactory.withCredentials[IO](
          config = config,
          credentials = credentials,
          underlying = answering(StatusCode.NotFound, ""),
          telemetry = Telemetry.noop[IO],
          service = ServiceId.unsafe("message"),
          logger = logger,
          metrics = CacheMetrics.noop[IO]
        )
        ClusterSerdes
          .resource[IO](profile, List(oauthFactory))
          .use(_.suggest(topic, Target.Value, SerdeUse.Deserialize))
      }
    } yield {
      val row = rows.find(_.name == SerdeName.SchemaRegistry)
      assert(row.isDefined, rows.map(_.name))
      assertEquals(row.map(_.available), Some(false))
      assert(row.flatMap(_.unavailableReason).exists(_.nonEmpty))
      assert(row.flatMap(_.unavailableReason).forall(!_.contains("bad-oauth-secret")))
    }
  }

  test("when acquireParsed and releaseRegistry both fail, assemble preserves the primary acquisition error") {
    val primary = new RuntimeException("parsed cache allocation failed")
    val secondary = new IllegalStateException("registry release failed")

    for {
      events <- Ref.of[IO, List[String]](Nil)
      exitCases <- Ref.of[IO, List[Resource.ExitCase]](Nil)
      acquireRegistry = Resource.makeCase(
        events.update(_ :+ "registry:acquire").as(stubRegistry(IO.pure(Right(None))))
      )((_, exitCase) =>
        events.update(_ :+ "registry:release") >>
          exitCases.update(_ :+ exitCase) >>
          IO.raiseError(secondary)
      )
      acquireParsed = Resource
        .eval[IO, kui.cache.TypedBoundedCache[IO, java.lang.Integer, String, ParsedSchema]](
          IO.raiseError(primary)
        )
      outcome <- SchemaRegistrySerdeFactory
        .assemble[IO](acquireRegistry, acquireParsed)
        .use(_ => IO.unit)
        .attempt
      recorded <- events.get
      recordedExitCases <- exitCases.get
    } yield {
      assert(
        outcome.left.exists(_ eq primary),
        s"expected primary acquireParsed error to be preserved over releaseRegistry error, got $outcome"
      )
      assertEquals(recorded, List("registry:acquire", "registry:release"))
      assertEquals(recordedExitCases, List(Resource.ExitCase.Errored(primary)))
    }
  }

  test(
    "SchemaRegistrySerdeFactory.apply fails closed on SchemaRegistryAuth.External with zero HTTP calls and canonical description"
  ) {
    for {
      calls <- Ref.of[IO, Int](0)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(ResponseStub.adjust("", StatusCode.NotFound)))
      logger <- FakeStructuredLogger[IO]
      externalFactory = SchemaRegistrySerdeFactory[IO](
        config.copy(auth = SchemaRegistryAuth.External),
        backend,
        Telemetry.noop[IO],
        ServiceId.unsafe("message"),
        logger,
        CacheMetrics.noop[IO]
      )
      healthyFactory = SchemaRegistrySerdeFactory[IO](
        config,
        answering(StatusCode.NotFound, ""),
        Telemetry.noop[IO],
        ServiceId.unsafe("message"),
        logger,
        CacheMetrics.noop[IO]
      )
      externalResult <- externalFactory.create(profile).use(IO.pure)
      healthySerdeDesc <- healthyFactory.create(profile).use {
        case Right(serde) => IO.pure(serde.describe)
        case Left(reason) => IO.raiseError(new AssertionError(s"expected working serde, got Left($reason)"))
      }
      made <- calls.get
    } yield {
      assertEquals(
        made,
        0,
        "External auth passed to SchemaRegistrySerdeFactory.apply must make zero HTTP calls"
      )
      assertEquals(externalResult, Left(SchemaRegistry.ExternalAuthError.message))
      assertEquals(externalFactory.describe, SchemaRegistrySerde.Description)
      assertEquals(healthyFactory.describe, SchemaRegistrySerde.Description)
      assertEquals(healthySerdeDesc, SchemaRegistrySerde.Description)
    }
  }
}
