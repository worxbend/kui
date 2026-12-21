package kui.schema.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.syntax.all.*
import io.circe.parser.parse
import io.circe.syntax.*
import io.circe.{Json, Printer}
import org.typelevel.otel4s.metrics.MeterProvider
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.contracts.rbac.{EndpointAuthorization, EndpointDecision}
import kui.contracts.{HttpHeaders, KuiEndpoint}
import kui.http.principal.{PrincipalVerification, RbacGuard, SecuredRoutes}
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, RoleName, SchemaId, Secret, Subject, UserName}
import kui.observability.Telemetry
import kui.schema.application.*
import kui.schema.contract.SchemaMutationEndpoints
import kui.schema.contract.dto.*
import kui.schema.contract.dto.CompatibilityCheckRequest.given
import kui.schema.contract.dto.RegisterSchemaRequest.given
import kui.schema.domain.*
import kui.security.*
import kui.security.rbac.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** `POST …/schemas/subjects/{subject}/versions`, over HTTP, from the query string to the envelope.
  *
  * This is the M6 bullet that had no capability behind it: the Schemas screen drew `+ Register schema` with
  * `aria-disabled="true"` and a true sentence saying the gateway served no endpoint that wrote one.
  *
  * Everything asserted here is decided somewhere a use-case test cannot see it — a status code, an envelope
  * field, an `details[0]`, and the permission the endpoint declares. The registry is a recording fake and
  * everything between it and the socket is real: the path codec, the body binding of ADR-020 Amendment 1, the
  * use case's read-only refusal, the mapping and `ErrorEnvelope.statusOf`.
  *
  * ==Where the 403 actually comes from==
  *
  * This service wires `RbacGuard.allowAll` today, exactly as the two compatibility writes do, and the gateway
  * is the enforcement point for a call that arrives through it. Both are the same `EndpointDecision` over the
  * same declaration this endpoint carries, so the two cases below are the two halves of that: one calls
  * `decide` directly on the published endpoint value, and one binds the route behind a real `RbacGuard` and
  * reads the status code. Neither composes a permission by hand — both read the declaration
  * `SchemaMutationEndpoints.registerVersion` publishes, which is the thing that would be wrong if
  * `Action.SchemaCreate` were the wrong action or the declaration were missing.
  */
final class SchemaRegistrationRoutesSuite extends KuiIOSuite {

  private val cluster = ClusterId.unsafe("local")
  private val readOnly = ClusterId.unsafe("frozen")
  private val orders = Subject.unsafe("orders-value")
  private val registrar = RoleName.unsafe("registrar")

  private val Csrf = "a-csrf-token"

  private val request = RegisterSchemaRequest(
    schemaType = "AVRO",
    definition = """{"type":"record","name":"Order","fields":[]}""",
    references = Nil
  )

  /** The bytes the gateway would put on the wire: the contract's own encoder, `noSpaces` (ADR-007). */
  private def bytesOf(value: RegisterSchemaRequest): Array[Byte] =
    Printer.noSpaces.print(value.asJson).getBytes(StandardCharsets.UTF_8)

  // -----------------------------------------------------------------------------------------------
  // A registry that records what it was asked to store
  // -----------------------------------------------------------------------------------------------

  final private class RecordingRegistry(
      rejection: Option[KuiError],
      version: Option[SchemaVersion],
      checkResult: Option[CompatibilityVerdict],
      val stored: Ref[IO, List[(String, String, String)]],
      val proposals: Ref[IO, List[ProposedSchema]],
      val checked: Ref[IO, List[ProposedSchema]],
      val globalWrites: Ref[IO, List[CompatibilityLevel]],
      val subjectWrites: Ref[IO, List[(Subject, CompatibilityLevel)]]
  ) extends SchemaRegistryPort[IO] {

    def register(subject: Subject, proposed: ProposedSchema): IO[Either[KuiError, RegisteredVersion]] =
      stored.update(_ :+ ((subject.value, proposed.format.label, proposed.definition))) *>
        proposals.update(_ :+ proposed) *>
        IO.pure(rejection.toLeft(RegisteredVersion(subject, SchemaId.unsafe(41), version)))

    def subjects = IO.pure(Right(List(orders)))
    def summary(subject: Subject) = IO.pure(Right(None))
    def versions(subject: Subject) = IO.pure(Right(None))
    def schema(subject: Subject, version: VersionSelector) = IO.pure(Right(None))
    def globalCompatibility = IO.pure(Right(CompatibilityLevel.Backward))
    def subjectCompatibility(subject: Subject) = IO.pure(Right(None))
    def setGlobalCompatibility(level: CompatibilityLevel) =
      globalWrites.update(_ :+ level).as(Right(()))
    def setSubjectCompatibility(subject: Subject, level: CompatibilityLevel) =
      subjectWrites.update(_ :+ (subject -> level)).as(Right(()))

    def checkCompatibility(subject: Subject, version: VersionSelector, proposed: ProposedSchema) =
      checked.update(_ :+ proposed).as(Right(checkResult))
  }

  /** The four bodied routes, with no socket, over one writable cluster and one read-only one.
    *
    * @param policy
    *   `RbacPolicy.Disabled` is what this service runs with; a real policy is passed only by the two cases
    *   that are about the permission the endpoint declares.
    */
  private def server(
      rejection: Option[KuiError] = None,
      policy: RbacPolicy = RbacPolicy.Disabled,
      version: Option[SchemaVersion] = Some(SchemaVersion.unsafe(3)),
      checkResult: Option[CompatibilityVerdict] = Some(
        CompatibilityVerdict(true, List("the registry said so"))
      )
  ): Resource[IO, (Backend[IO], RecordingRegistry, FakeStructuredLogger[IO])] =
    Resource.eval(
      for {
        logger <- FakeStructuredLogger[IO]
        meter <- MeterProvider.noop[IO].get("kui.schema")
        rejections <- PrincipalVerification.rejectionCounter[IO](meter)
        stored <- Ref.of[IO, List[(String, String, String)]](Nil)
        proposals <- Ref.of[IO, List[ProposedSchema]](Nil)
        checked <- Ref.of[IO, List[ProposedSchema]](Nil)
        globalWrites <- Ref.of[IO, List[CompatibilityLevel]](Nil)
        subjectWrites <- Ref.of[IO, List[(Subject, CompatibilityLevel)]](Nil)
        interceptors <- SchemaApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      } yield {
        val port = new RecordingRegistry(
          rejection,
          version,
          checkResult,
          stored,
          proposals,
          checked,
          globalWrites,
          subjectWrites
        )

        val registries = new ClusterRegistries[IO] {
          private val profiles = List(
            RegistryProfile(cluster, "Local", hasRegistry = true, readOnly = false),
            RegistryProfile(readOnly, "Frozen", hasRegistry = true, readOnly = true)
          )
          def all = IO.pure(profiles)
          def profile(id: ClusterId) = IO.pure(profiles.find(_.cluster == id))
          def registry(id: ClusterId) = IO.pure(Option.when(profiles.exists(_.cluster == id))(port))
        }

        val guard =
          if policy.enabled then RbacGuard.fromPolicy[IO](policy, _ => ClusterFlags.Writable, logger)
          else RbacGuard.allowAll[IO]

        val secured = new SecuredRoutes[IO](codec, SchemaApi.Id, rejections, logger, guard)

        val routes = SchemaMutationRoutes[IO](
          SetCompatibilityUseCase
            .make[IO](registries, kui.observability.audit.LoggingAuditSink.make[IO](logger), logger),
          RegisterSchemaUseCase
            .make[IO](registries, kui.observability.audit.LoggingAuditSink.make[IO](logger), logger),
          CompatibilityCheckUseCase.make[IO](registries),
          secured
        )

        val backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointsRunLogic(routes)
          .backend()

        (backend, port, logger)
      }
    )

  // -----------------------------------------------------------------------------------------------
  // Speaking to it
  // -----------------------------------------------------------------------------------------------

  private val key: SigningKey =
    SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))

  private val codec: PrincipalCodec[IO] =
    JwsPrincipalCodec
      .make[IO](NonEmptyList.of(key), "kui-gateway")
      .getOrElse(throw new IllegalStateException("the test signing key is too short for HS256"))

  private def versionsPath(on: ClusterId): String =
    s"/internal/v1/clusters/${on.value}/schemas/subjects/${orders.value}/versions"

  /** A token bound to this method, this path **and these bytes** (ADR-020 Amendment 1). */
  private def token(
      path: String,
      body: Array[Byte],
      roles: Set[RoleName]
  ): IO[SignedPrincipal] =
    IO.realTimeInstant.flatMap(now =>
      codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = roles,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60),
          audience = SchemaApi.Id,
          requestDigest = RequestDigests.of("POST", path, body)
        )
      )
    )

  private def post(
      backend: Backend[IO],
      path: String,
      body: RegisterSchemaRequest = request,
      roles: Set[RoleName] = Set.empty
  ): IO[Response[String]] = {
    val uri = Uri.unsafeParse(s"http://schema$path")
    val digestPath = uri.path.mkString("/", "/", "")
    token(digestPath, bytesOf(body), roles).flatMap(signed =>
      basicRequest
        .post(uri)
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, Csrf)
        .contentType("application/json")
        .body(new String(bytesOf(body), StandardCharsets.UTF_8))
        .response(asStringAlways)
        .send(backend)
    )
  }

  private def compatibilityPath(on: ClusterId): String =
    s"/internal/v1/clusters/${on.value}/schemas/subjects/${orders.value}/versions/latest/compatibility"

  private def globalCompatPath(on: ClusterId): String =
    s"/internal/v1/clusters/${on.value}/schemas/compatibility"

  private def subjectCompatPath(on: ClusterId, subject: String = orders.value): String =
    s"/internal/v1/clusters/${on.value}/schemas/subjects/$subject/compatibility"

  /** The compatibility check is bodied too, so it carries the same ADR-020 Amendment 1 token. */
  private def checkPost(
      backend: Backend[IO],
      path: String,
      proposal: CompatibilityCheckRequest,
      roles: Set[RoleName] = Set.empty
  ): IO[Response[String]] = {
    val uri = Uri.unsafeParse(s"http://schema$path")
    val digestPath = uri.path.mkString("/", "/", "")
    val bytes = Printer.noSpaces.print(proposal.asJson).getBytes(StandardCharsets.UTF_8)

    token(digestPath, bytes, roles).flatMap(signed =>
      basicRequest
        .post(uri)
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, Csrf)
        .contentType("application/json")
        .body(new String(bytes, StandardCharsets.UTF_8))
        .response(asStringAlways)
        .send(backend)
    )
  }

  private def body(response: Response[String]): Json =
    parse(response.body).fold(failure => fail(s"not JSON: ${failure.message} in ${response.body}"), identity)

  import kui.schema.contract.dto.SetCompatibilityRequest.given

  private def putCompat(
      backend: Backend[IO],
      path: String,
      level: String,
      roles: Set[RoleName]
  ): IO[Response[String]] = {
    val uri = Uri.unsafeParse(s"http://schema$path")
    val digestPath = uri.path.mkString("/", "/", "")
    val payload = SetCompatibilityRequest(level)
    val bytes = Printer.noSpaces.print(payload.asJson).getBytes(StandardCharsets.UTF_8)

    IO.realTimeInstant
      .flatMap(now =>
        codec.sign(
          PrincipalClaims(
            subject = UserName.unsafe("alice"),
            roles = roles,
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60),
            audience = SchemaApi.Id,
            requestDigest = RequestDigests.of("PUT", digestPath, bytes)
          )
        )
      )
      .flatMap(signed =>
        basicRequest
          .put(uri)
          .header(KuiEndpoint.PrincipalHeader, signed.value)
          .header(HttpHeaders.Csrf, Csrf)
          .contentType("application/json")
          .body(new String(bytes, StandardCharsets.UTF_8))
          .response(asStringAlways)
          .send(backend)
      )
  }

  /** A policy granting `registrar` the named actions over every subject on the writable cluster. */
  private def policyGranting(actions: Action*): RbacPolicy =
    policyWithPattern(Some(ResourcePattern.compile(".*").getOrElse(fail("'.*' does not compile"))), actions*)

  /** A policy granting `registrar` cluster-scoped (unnamed) schema actions such as global compatibility. */
  private def unnamedPolicyGranting(actions: Action*): RbacPolicy =
    policyWithPattern(None, actions*)

  private def policyWithPattern(pattern: Option[ResourcePattern], actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = registrar,
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              kui.security.rbac.Resource.Schema,
              pattern,
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  // -----------------------------------------------------------------------------------------------

  test("a valid schema registers and the answer carries the version") {
    server().use { (backend, registry, _) =>
      for {
        response <- post(backend, versionsPath(cluster))
        stored <- registry.stored.get
      } yield {
        val json = body(response).hcursor

        assertEquals(response.code.code, 200, response.body)
        assertEquals(json.get[String]("subject"), Right(orders.value))
        assertEquals(json.get[Int]("id"), Right(41))
        assertEquals(json.get[Option[Int]]("version"), Right(Some(3)))
        // The schema text reaches the registry byte for byte. A registry stores it verbatim and an
        // operator diffs KUI's panel against their registry's own screen.
        assertEquals(stored, List((orders.value, "AVRO", request.definition)))
      }
    }
  }

  test("the principal the route verified is the one the registration is recorded against") {
    // The seam this case exists for. `SchemaMutationRoutes.registerVersion` can hand the use case
    // `Principal.Anonymous` instead of the verified principal, and every other case in this service stays
    // green — because with no MutationRecord to write, the log line is the only place who-did-it appears,
    // and the route is the only place the token's identity exists. So the token says `alice` and the
    // audit-substitute line has to say `alice`.
    server().use { (backend, _, logger) =>
      for {
        response <- post(backend, versionsPath(cluster))
        entries <- logger.entriesWith("operation")
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(
          entries.flatMap(_.context.get("principal")),
          List("alice"),
          "the verified principal did not reach the use case"
        )
      }
    }
  }

  test("the schema language the caller named reaches the registry, and is not assumed to be Avro") {
    // `SchemaMapping.toRegister` can be hard-coded to `SchemaFormat.Avro` with everything else in this
    // service green, and a Protobuf schema would then be registered under the wrong type — or refused by
    // the registry with a message about Avro that the operator cannot act on. The registry's own word
    // travels unchanged, which is also why an unrecognised one is forwarded rather than refused here.
    server().use { (backend, registry, _) =>
      for {
        protobuf <- post(backend, versionsPath(cluster), request.copy(schemaType = "PROTOBUF"))
        exotic <- post(backend, versionsPath(cluster), request.copy(schemaType = "PARQUET-ISH"))
        stored <- registry.stored.get
      } yield {
        assertEquals(protobuf.code.code, 200, protobuf.body)
        assertEquals(exotic.code.code, 200, exotic.body)
        assertEquals(stored.map(_._2), List("PROTOBUF", "PARQUET-ISH"))
      }
    }
  }

  test("a registration the registry gave no version for answers no version, and never a zero") {
    // The registry's registration response is `{"id": N}` and the version comes from a second call, so
    // this is the state where the schema is stored and its number is unknown. Until this case existed,
    // `SchemaMapping.registered` could be changed to `.orElse(Some(0))` with every suite in this service
    // green — a version zero on the wire, which the registry numbers from one and nobody could look up.
    server(version = None).use { (backend, _, _) =>
      post(backend, versionsPath(cluster)).map { response =>
        val json = body(response).hcursor

        assertEquals(response.code.code, 200, response.body)
        assertEquals(json.get[Int]("id"), Right(41))
        assertEquals(json.get[Option[Int]]("version"), Right(None))
        // Absent, and not present-and-zero. The two are different JSON and only one of them is true.
        assertEquals(json.downField("version").focus, Some(Json.Null))
      }
    }
  }

  test("a registry rejection becomes KUI-VALIDATION with the registry's message") {
    // Not a 500 and not a swallowed error. The registry's sentence names the field that broke the rule,
    // and it is the only part of the answer an operator can act on; `details[0]` is where a form reads
    // the text it puts beside the input somebody typed into.
    val explanation =
      "Schema being registered is incompatible with an earlier schema for subject 'orders-value'"

    val rejection = kui.kernel.error.ApplicationError.Invalid(
      s"the schema registry refused the request: $explanation",
      List(kui.kernel.error.FieldError(Some("definition"), List(explanation)))
    )

    server(rejection = Some(rejection)).use { (backend, _, _) =>
      post(backend, versionsPath(cluster)).map { response =>
        val json = body(response).hcursor

        assertEquals(response.code.code, 400, response.body)
        assertEquals(json.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(
          json.downField("details").downN(0).get[List[String]]("restrictions"),
          Right(List(explanation))
        )
        assertEquals(
          json.downField("details").downN(0).get[Option[String]]("field"),
          Right(Some("definition"))
        )
      }
    }
  }

  test("a read-only cluster refuses with KUI-READ-ONLY and stores nothing") {
    server().use { (backend, registry, _) =>
      for {
        response <- post(backend, versionsPath(readOnly))
        stored <- registry.stored.get
      } yield {
        assertEquals(response.code.code, 405, response.body)
        assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-READ-ONLY"))
        assertEquals(stored, Nil, "a refused registration still reached the registry")
      }
    }
  }

  test("a principal without SCHEMA:CREATE gets 403, and one with it is served") {
    // Both halves, because a refusal on its own is satisfiable by an endpoint that refuses everybody.
    // The policy differs by exactly one action and nothing else moves.
    server(policy = policyGranting(Action.SchemaView)).use { (backend, registry, _) =>
      for {
        refused <- post(backend, versionsPath(cluster), roles = Set(registrar))
        stored <- registry.stored.get
      } yield {
        assertEquals(refused.code.code, 403, refused.body)
        assertEquals(body(refused).hcursor.get[String]("code"), Right("KUI-FORBIDDEN"))
        assertEquals(stored, Nil)
      }
    } *>
      server(policy = policyGranting(Action.SchemaCreate)).use { (backend, _, _) =>
        post(backend, versionsPath(cluster), roles = Set(registrar)).map(response =>
          assertEquals(response.code.code, 200, response.body)
        )
      }
  }

  test("the endpoint declares SCHEMA:CREATE over the subject in the path, and the decision reads it") {
    // The declaration is the rule, and the gateway and this service are two enforcement points over the
    // one value. `decide` is the function both of them call, so this asserts the published endpoint
    // rather than an arrangement a case composed: change the action and this goes red.
    val segments = versionsPath(cluster).split('/').iterator.filter(_.nonEmpty).toList
    val holder = Principal(UserName.unsafe("alice"), Set(registrar), PrincipalKind.Session)

    def decide(policy: RbacPolicy): Either[String, Decision] =
      EndpointDecision.decide(
        policy,
        holder,
        ClusterFlags.Writable,
        SchemaMutationEndpoints.registerVersion,
        Some(cluster),
        segments
      )

    assertEquals(decide(policyGranting(Action.SchemaCreate)), Right(Decision.Allowed))
    assert(decide(policyGranting(Action.SchemaView)).exists(_ != Decision.Allowed))

    val declared = EndpointAuthorization
      .of(SchemaMutationEndpoints.registerVersion)
      .getOrElse(fail("the registration endpoint carries no authorization declaration"))

    assertEquals(declared.requirements.flatMap(_.actions.toList), List(Action.SchemaCreate))
  }

  test("a registration carrying references passes them to the port") {
    // `SchemaMapping.toRegister` can be written `references = Nil` with every case in this service green,
    // and a Protobuf or Avro schema with imports is then registered without them — the registry either
    // refuses it with a message about an unresolvable type or stores a schema no consumer can resolve.
    // `references` is a published field of `RegisterSchemaRequest`, so this is a documented input that
    // reached nothing. The packet that shipped this endpoint closed the identical hole for `schemaType`.
    val withReferences = request.copy(references =
      List(
        SchemaReferenceDto("com.acme.Address", Subject.unsafe("address-value"), 3),
        SchemaReferenceDto("com.acme.Money", Subject.unsafe("money-value"), 1)
      )
    )

    server().use { (backend, registry, _) =>
      for {
        response <- post(backend, versionsPath(cluster), withReferences)
        proposals <- registry.proposals.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assertEquals(
          proposals
            .flatMap(_.references)
            .map(reference => (reference.name, reference.subject.value, reference.version.value)),
          List(("com.acme.Address", "address-value", 3), ("com.acme.Money", "money-value", 1))
        )
      }
    }
  }

  test("a reference pinned to a non-positive version is refused with 400 KUI-VALIDATION") {
    // Registry versions start at 1, so `0` and `-1` are not versions a reference can name. Refusing
    // malformed references prevents silently dropping dependencies and registering a different schema than
    // the caller requested.
    val mixed = request.copy(references =
      List(
        SchemaReferenceDto("com.acme.Address", Subject.unsafe("address-value"), 3),
        SchemaReferenceDto("com.acme.Latest", Subject.unsafe("legacy-value"), -1),
        SchemaReferenceDto("com.acme.Zero", Subject.unsafe("legacy-value"), 0)
      )
    )

    server().use { (backend, registry, _) =>
      for {
        response <- post(backend, versionsPath(cluster), mixed)
        proposals <- registry.proposals.get
      } yield {
        assertEquals(response.code.code, 400, response.body)
        assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(proposals, Nil, "malformed references must never reach the registry")
      }
    }
  }

  test("a compatibility check carries its references too, or it checks something else") {
    // The same expression, in `SchemaMapping.proposed`, and the same mutation leaves everything green.
    // Checking a schema without the schemas it refers to checks a document the registry would never
    // store, and the verdict it produces is about that other document.
    val proposal = CompatibilityCheckRequest(
      schemaType = "PROTOBUF",
      definition = """syntax = "proto3"; import "address.proto";""",
      references = List(SchemaReferenceDto("address.proto", Subject.unsafe("address-value"), 2))
    )

    server().use { (backend, registry, _) =>
      for {
        response <- checkPost(backend, compatibilityPath(cluster), proposal)
        checked <- registry.checked.get
      } yield {
        val json = body(response).hcursor

        assertEquals(response.code.code, 200, response.body)
        assertEquals(checked.map(_.format.label), List("PROTOBUF"))
        assertEquals(
          checked.flatMap(_.references).map(r => (r.name, r.subject.value, r.version.value)),
          List(("address.proto", "address-value", 2))
        )
        // And the verdict's own explanations reach the caller. `SchemaMapping.verdict` can answer `Nil`
        // for `messages` with everything green, and the screen then tells an operator "no" and nothing
        // else — the least useful possible answer to "why will this schema not register".
        assertEquals(json.get[Boolean]("compatible"), Right(true))
        assertEquals(json.get[List[String]]("messages"), Right(List("the registry said so")))
      }
    }
  }

  test("a read-only cluster is refused before the permission is even the question") {
    // ADR-047 §2: the read-only gate is a property of the deployment's link to the cluster, not of
    // anybody's role, so a principal holding SCHEMA:CREATE is still refused.
    val segments = versionsPath(readOnly).split('/').iterator.filter(_.nonEmpty).toList
    val holder = Principal(UserName.unsafe("alice"), Set(registrar), PrincipalKind.Session)

    val decision = EndpointDecision.decide(
      policyGranting(Action.SchemaCreate),
      holder,
      ClusterFlags(readOnly = true),
      SchemaMutationEndpoints.registerVersion,
      Some(cluster),
      segments
    )

    assert(decision.exists(_ != Decision.Allowed), decision.toString)
  }

  test("dot-segment and path-delimiter subjects are rejected before reaching the registry") {
    val encodedBadSubjects = List("%2e", "%2e%2e", "a%2fb", "a%5cb", "a%3fb", "a%23b", "a%00b")

    val withRbac = server(policy = policyGranting(Action.SchemaCreate, Action.SchemaEdit)).use {
      (backend, registry, _) =>
        for {
          _ <- encodedBadSubjects.traverse_ { encoded =>
            val compatPath = s"/internal/v1/clusters/${cluster.value}/schemas/subjects/$encoded/compatibility"
            val regPath = s"/internal/v1/clusters/${cluster.value}/schemas/subjects/$encoded/versions"
            for {
              compatRes <- putCompat(backend, compatPath, "NONE", roles = Set(registrar))
              regRes <- post(backend, regPath, roles = Set(registrar))
            } yield {
              assertEquals(compatRes.code.code, 400, s"$encoded compat: ${compatRes.body}")
              assertEquals(body(compatRes).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
              assertEquals(regRes.code.code, 400, s"$encoded register: ${regRes.body}")
              assertEquals(body(regRes).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
            }
          }
          stored <- registry.stored.get
        } yield assertEquals(stored, Nil)
    }

    val unauthorizedSlash = server(policy = policyGranting(Action.SchemaView)).use { (backend, registry, _) =>
      for {
        slashCompat <- putCompat(
          backend,
          s"/internal/v1/clusters/${cluster.value}/schemas/subjects/a%2fb/compatibility",
          "NONE",
          roles = Set(registrar)
        )
        stored <- registry.stored.get
      } yield {
        // Segment-aware RBAC still denies an unauthorized principal on an embedded-slash subject.
        assertEquals(slashCompat.code.code, 403, slashCompat.body)
        assertEquals(body(slashCompat).hcursor.get[String]("code"), Right("KUI-FORBIDDEN"))
        assertEquals(stored, Nil)
      }
    }

    val withoutRbac = server().use { (backend, registry, _) =>
      val slashPath = s"/internal/v1/clusters/${cluster.value}/schemas/subjects/a%2fb/versions"
      for {
        slashRes <- post(backend, slashPath)
        stored <- registry.stored.get
      } yield {
        assertEquals(slashRes.code.code, 400, slashRes.body)
        assertEquals(body(slashRes).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(stored, Nil)
      }
    }

    withRbac *> unauthorizedSlash *> withoutRbac
  }

  test("compatibility mutations enforce service-side RBAC through SchemaApi.Securing") {
    val globalPath = globalCompatPath(cluster)
    val subjectPath = subjectCompatPath(cluster)

    server(policy = policyGranting(Action.SchemaView)).use { (backend, registry, _) =>
      for {
        globalDenied <- putCompat(backend, globalPath, "NONE", roles = Set(registrar))
        subjectDenied <- putCompat(backend, subjectPath, "NONE", roles = Set(registrar))
        globalWrites <- registry.globalWrites.get
        subjectWrites <- registry.subjectWrites.get
      } yield {
        assertEquals(globalDenied.code.code, 403, globalDenied.body)
        assertEquals(body(globalDenied).hcursor.get[String]("code"), Right("KUI-FORBIDDEN"))
        assertEquals(subjectDenied.code.code, 403, subjectDenied.body)
        assertEquals(body(subjectDenied).hcursor.get[String]("code"), Right("KUI-FORBIDDEN"))
        assertEquals(globalWrites, Nil)
        assertEquals(subjectWrites, Nil)
      }
    } *>
      server(policy = policyGranting(Action.SchemaModifyGlobalCompatibility)).use { (backend, registry, _) =>
        for {
          globalAllowed <- putCompat(backend, globalPath, "FULL", roles = Set(registrar))
          subjectDenied <- putCompat(backend, subjectPath, "FULL", roles = Set(registrar))
          globalWrites <- registry.globalWrites.get
          subjectWrites <- registry.subjectWrites.get
        } yield {
          assertEquals(globalAllowed.code.code, 200, globalAllowed.body)
          assertEquals(subjectDenied.code.code, 403, subjectDenied.body)
          assertEquals(globalWrites, List(CompatibilityLevel.Full))
          assertEquals(subjectWrites, Nil)
        }
      } *>
      server(policy = unnamedPolicyGranting(Action.SchemaModifyGlobalCompatibility)).use {
        (backend, registry, _) =>
          for {
            globalAllowed <- putCompat(backend, globalPath, "FULL", roles = Set(registrar))
            subjectDenied <- putCompat(backend, subjectPath, "FULL", roles = Set(registrar))
            globalWrites <- registry.globalWrites.get
            subjectWrites <- registry.subjectWrites.get
          } yield {
            assertEquals(globalAllowed.code.code, 200, globalAllowed.body)
            assertEquals(subjectDenied.code.code, 403, subjectDenied.body)
            assertEquals(globalWrites, List(CompatibilityLevel.Full))
            assertEquals(subjectWrites, Nil)
          }
      } *>
      server(policy = policyGranting(Action.SchemaEdit)).use { (backend, registry, _) =>
        for {
          globalDenied <- putCompat(backend, globalPath, "FULL", roles = Set(registrar))
          subjectAllowed <- putCompat(backend, subjectPath, "FULL", roles = Set(registrar))
          globalWrites <- registry.globalWrites.get
          subjectWrites <- registry.subjectWrites.get
        } yield {
          assertEquals(globalDenied.code.code, 403, globalDenied.body)
          assertEquals(subjectAllowed.code.code, 200, subjectAllowed.body)
          assertEquals(globalWrites, Nil)
          assertEquals(subjectWrites, List(orders -> CompatibilityLevel.Full))
        }
      }
  }

  test("setGlobal and setForSubject succeed with inheritedFromGlobal=false and propagate audit principal") {
    server().use { (backend, registry, logger) =>
      for {
        globalRes <- putCompat(backend, globalCompatPath(cluster), "FULL_TRANSITIVE", roles = Set.empty)
        subjectRes <- putCompat(backend, subjectCompatPath(cluster), "forward", roles = Set.empty)
        globalWrites <- registry.globalWrites.get
        subjectWrites <- registry.subjectWrites.get
        auditEntries <- logger.entriesWith("audit.operation")
      } yield {
        assertEquals(globalRes.code.code, 200, globalRes.body)
        val globalJson = body(globalRes).hcursor
        assertEquals(globalJson.get[String]("level"), Right("FULL_TRANSITIVE"))
        assertEquals(globalJson.get[Boolean]("inheritedFromGlobal"), Right(false))

        assertEquals(subjectRes.code.code, 200, subjectRes.body)
        val subjectJson = body(subjectRes).hcursor
        assertEquals(subjectJson.get[String]("level"), Right("FORWARD"))
        assertEquals(subjectJson.get[Boolean]("inheritedFromGlobal"), Right(false))

        assertEquals(globalWrites, List(CompatibilityLevel.FullTransitive))
        assertEquals(subjectWrites, List(orders -> CompatibilityLevel.Forward))

        assertEquals(
          auditEntries.flatMap(_.context.get("audit.operation")),
          List(
            SchemaMutationEndpoints.SetGlobalCompatibilityOperation,
            SchemaMutationEndpoints.SetSubjectCompatibilityOperation
          )
        )
        assertEquals(
          auditEntries.flatMap(_.context.get("audit.principal")),
          List("alice", "alice")
        )
      }
    }
  }

  test("unknown compatibility levels return 400 KUI-VALIDATION naming all seven levels with zero writes") {
    server().use { (backend, registry, _) =>
      for {
        globalBad <- putCompat(backend, globalCompatPath(cluster), "BAKCWARD", roles = Set.empty)
        subjectBad <- putCompat(backend, subjectCompatPath(cluster), "INVALID_LEVEL", roles = Set.empty)
        globalWrites <- registry.globalWrites.get
        subjectWrites <- registry.subjectWrites.get
      } yield {
        List(globalBad -> "BAKCWARD", subjectBad -> "INVALID_LEVEL").foreach { case (res, raw) =>
          assertEquals(res.code.code, 400, res.body)
          val cursor = body(res).hcursor
          assertEquals(cursor.get[String]("code"), Right("KUI-VALIDATION"))
          val message = cursor.get[String]("message").getOrElse(fail(s"missing message in ${res.body}"))
          assert(message.contains(raw), clue(message))
          CompatibilityLevel.values.foreach(level =>
            assert(message.contains(level.wire), s"expected ${level.wire} in: $message")
          )
        }
        assertEquals(globalWrites, Nil)
        assertEquals(subjectWrites, Nil)
      }
    }
  }

  test("setGlobal and setForSubject refuse read-only clusters with 405 KUI-READ-ONLY and zero writes") {
    server().use { (backend, registry, _) =>
      for {
        globalRo <- putCompat(backend, globalCompatPath(readOnly), "NONE", roles = Set.empty)
        subjectRo <- putCompat(backend, subjectCompatPath(readOnly), "NONE", roles = Set.empty)
        globalWrites <- registry.globalWrites.get
        subjectWrites <- registry.subjectWrites.get
      } yield {
        assertEquals(globalRo.code.code, 405, globalRo.body)
        assertEquals(body(globalRo).hcursor.get[String]("code"), Right("KUI-READ-ONLY"))
        assertEquals(subjectRo.code.code, 405, subjectRo.body)
        assertEquals(body(subjectRo).hcursor.get[String]("code"), Right("KUI-READ-ONLY"))
        assertEquals(globalWrites, Nil)
        assertEquals(subjectWrites, Nil)
      }
    }
  }

  test("checkCompatibility validates subject and version, reports incompatible verdicts, 404, and RBAC") {
    val proposal = CompatibilityCheckRequest(
      schemaType = "AVRO",
      definition = """{"type":"record","name":"Order","fields":[]}""",
      references = Nil
    )

    val badInputs = server().use { (backend, registry, _) =>
      val badSubjectPath =
        s"/internal/v1/clusters/${cluster.value}/schemas/subjects/a%2fb/versions/latest/compatibility"
      val badVersionPath =
        s"/internal/v1/clusters/${cluster.value}/schemas/subjects/${orders.value}/versions/bogus/compatibility"

      for {
        badSubject <- checkPost(backend, badSubjectPath, proposal)
        badVersion <- checkPost(backend, badVersionPath, proposal)
        checked <- registry.checked.get
      } yield {
        assertEquals(badSubject.code.code, 400, badSubject.body)
        assertEquals(body(badSubject).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(badVersion.code.code, 400, badVersion.body)
        assertEquals(body(badVersion).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(checked, Nil)
      }
    }

    val incompatible = server(
      checkResult = Some(CompatibilityVerdict(compatible = false, List("missing default value")))
    ).use { (backend, _, _) =>
      checkPost(backend, compatibilityPath(cluster), proposal).map { response =>
        val cursor = body(response).hcursor
        assertEquals(response.code.code, 200, response.body)
        assertEquals(cursor.get[Boolean]("compatible"), Right(false))
        assertEquals(cursor.get[List[String]]("messages"), Right(List("missing default value")))
      }
    }

    val unknownSubject = server(checkResult = None).use { (backend, _, _) =>
      checkPost(backend, compatibilityPath(cluster), proposal).map { response =>
        assertEquals(response.code.code, 404, response.body)
        assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-SCHEMA-NOT-FOUND"))
      }
    }

    val rbacCheck =
      server(policy = policyGranting(Action.SchemaView)).use { (backend, registry, _) =>
        for {
          denied <- checkPost(backend, compatibilityPath(cluster), proposal, roles = Set.empty)
          checkedAfterDeny <- registry.checked.get
          allowed <- checkPost(backend, compatibilityPath(cluster), proposal, roles = Set(registrar))
          checkedAfterAllow <- registry.checked.get
        } yield {
          assertEquals(denied.code.code, 403, denied.body)
          assertEquals(body(denied).hcursor.get[String]("code"), Right("KUI-FORBIDDEN"))
          assertEquals(checkedAfterDeny, Nil)
          assertEquals(allowed.code.code, 200, allowed.body)
          assertEquals(checkedAfterAllow.size, 1)
        }
      }

    badInputs *> incompatible *> unknownSubject *> rbacCheck
  }

  test(
    "registerVersion and checkCompatibility reject blank reference names, invalid subjects, and non-positive versions"
  ) {
    val badRefs = List(
      SchemaReferenceDto("   ", Subject.unsafe("address-value"), 1),
      SchemaReferenceDto("bad\nname", Subject.unsafe("address-value"), 1),
      SchemaReferenceDto("com.acme.Bad", Subject.unsafe("../secret"), 1),
      SchemaReferenceDto("com.acme.Bad", Subject.unsafe("a/b"), 1),
      SchemaReferenceDto("com.acme.Zero", Subject.unsafe("address-value"), 0)
    )

    server().use { (backend, registry, _) =>
      for {
        _ <- badRefs.traverse_ { badRef =>
          val regReq = request.copy(references = List(badRef))
          val checkReq = CompatibilityCheckRequest(
            schemaType = "AVRO",
            definition = request.definition,
            references = List(badRef)
          )
          for {
            regRes <- post(backend, versionsPath(cluster), regReq)
            checkRes <- checkPost(backend, compatibilityPath(cluster), checkReq)
          } yield {
            assertEquals(regRes.code.code, 400, s"register $badRef: ${regRes.body}")
            assertEquals(body(regRes).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
            assertEquals(checkRes.code.code, 400, s"check $badRef: ${checkRes.body}")
            assertEquals(body(checkRes).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
          }
        }
        proposals <- registry.proposals.get
        checked <- registry.checked.get
      } yield {
        assertEquals(proposals, Nil)
        assertEquals(checked, Nil)
      }
    }
  }

  test("registerVersion and checkCompatibility enforce SCHEMA:VIEW on every referenced subject") {
    val sandboxRole = RoleName.unsafe("orders-and-address")
    val policy = RbacPolicy(
      roles = List(
        Role(
          name = sandboxRole,
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              kui.security.rbac.Resource.Schema,
              Some(ResourcePattern.compile("^orders-.*").getOrElse(fail("pattern did not compile"))),
              Set(Action.SchemaCreate, Action.SchemaView)
            ),
            RbacPolicy.permission(
              kui.security.rbac.Resource.Schema,
              Some(ResourcePattern.compile("^address-.*").getOrElse(fail("pattern did not compile"))),
              Set(Action.SchemaView)
            )
          )
        )
      ),
      defaultRole = None
    )

    val allowedRef = SchemaReferenceDto("address.proto", Subject.unsafe("address-value"), 2)
    val forbiddenRef = SchemaReferenceDto("pii.proto", Subject.unsafe("payments-pii-value"), 1)

    server(policy = policy).use { (backend, registry, _) =>
      for {
        regDenied <- post(
          backend,
          versionsPath(cluster),
          request.copy(references = List(allowedRef, forbiddenRef)),
          roles = Set(sandboxRole)
        )
        checkDenied <- checkPost(
          backend,
          compatibilityPath(cluster),
          CompatibilityCheckRequest("PROTOBUF", request.definition, List(forbiddenRef)),
          roles = Set(sandboxRole)
        )
        proposalsAfterDeny <- registry.proposals.get
        checkedAfterDeny <- registry.checked.get
        regAllowed <- post(
          backend,
          versionsPath(cluster),
          request.copy(references = List(allowedRef)),
          roles = Set(sandboxRole)
        )
        checkAllowed <- checkPost(
          backend,
          compatibilityPath(cluster),
          CompatibilityCheckRequest("PROTOBUF", request.definition, List(allowedRef)),
          roles = Set(sandboxRole)
        )
      } yield {
        assertEquals(regDenied.code.code, 403, regDenied.body)
        assertEquals(body(regDenied).hcursor.get[String]("code"), Right("KUI-FORBIDDEN"))
        assertEquals(checkDenied.code.code, 403, checkDenied.body)
        assertEquals(body(checkDenied).hcursor.get[String]("code"), Right("KUI-FORBIDDEN"))
        assertEquals(proposalsAfterDeny, Nil)
        assertEquals(checkedAfterDeny, Nil)
        assertEquals(regAllowed.code.code, 200, regAllowed.body)
        assertEquals(checkAllowed.code.code, 200, checkAllowed.body)
      }
    }
  }

  test(
    "invalid compatibility level and version bound reflected input, strip controls, and populate FieldErrors"
  ) {
    val hugeLevel = "L" * 120
    val ctrlLevel = "BAD\r\n\u001b\u2028\u2029LEVEL"
    val hugeVersion = "v" * 120
    val proposal = CompatibilityCheckRequest(
      schemaType = "AVRO",
      definition = request.definition,
      references = Nil
    )

    val surrLevel = SchemaMapping.level(("a" * 60) + "\uD83D\uDE00" + "trailing")
    val surrMsg = surrLevel.left.toOption.map(_.message).getOrElse(fail("expected Left"))
    assert(surrMsg.contains("..."), surrMsg)
    0.until(surrMsg.length).foreach { i =>
      if Character.isHighSurrogate(surrMsg.charAt(i)) then
        assert(i + 1 < surrMsg.length && Character.isLowSurrogate(surrMsg.charAt(i + 1)))
    }

    server().use { (backend, _, _) =>
      for {
        hugeCompat <- putCompat(backend, globalCompatPath(cluster), hugeLevel, roles = Set.empty)
        ctrlCompat <- putCompat(backend, subjectCompatPath(cluster), ctrlLevel, roles = Set.empty)
        hugeVerCheck <- checkPost(
          backend,
          s"/internal/v1/clusters/${cluster.value}/schemas/subjects/${orders.value}/versions/$hugeVersion/compatibility",
          proposal
        )
        emptyDefCheck <- checkPost(
          backend,
          compatibilityPath(cluster),
          proposal.copy(definition = "   ")
        )
      } yield {
        assertEquals(hugeCompat.code.code, 400, hugeCompat.body)
        val hugeCompatCursor = body(hugeCompat).hcursor
        val hugeCompatMsg = hugeCompatCursor.get[String]("message").getOrElse(fail(hugeCompat.body))
        assertEquals(
          hugeCompatCursor.downField("details").downN(0).get[Option[String]]("field"),
          Right(Some("level"))
        )
        assert(!hugeCompatMsg.contains(hugeLevel), hugeCompatMsg)
        assert(hugeCompatMsg.contains(("L" * 61) + "..."), hugeCompatMsg)

        assertEquals(ctrlCompat.code.code, 400, ctrlCompat.body)
        val ctrlCompatCursor = body(ctrlCompat).hcursor
        val ctrlCompatMsg = ctrlCompatCursor.get[String]("message").getOrElse(fail(ctrlCompat.body))
        assertEquals(
          ctrlCompatCursor.downField("details").downN(0).get[Option[String]]("field"),
          Right(Some("level"))
        )
        assert(
          !ctrlCompatMsg.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
          ctrlCompatMsg
        )

        assertEquals(hugeVerCheck.code.code, 400, hugeVerCheck.body)
        val hugeVerCursor = body(hugeVerCheck).hcursor
        val hugeVerMsg = hugeVerCursor.get[String]("message").getOrElse(fail(hugeVerCheck.body))
        assertEquals(
          hugeVerCursor.downField("details").downN(0).get[Option[String]]("field"),
          Right(Some("version"))
        )
        assert(!hugeVerMsg.contains(hugeVersion), hugeVerMsg)
        assert(hugeVerMsg.contains(("v" * 61) + "..."), hugeVerMsg)

        assertEquals(emptyDefCheck.code.code, 400, emptyDefCheck.body)
        assertEquals(
          body(emptyDefCheck).hcursor.downField("details").downN(0).get[Option[String]]("field"),
          Right(Some("definition"))
        )
      }
    }
  }

  test("SchemaMapping.references and mutation routes accumulate FieldErrors and reject C1/U+2028/U+2029") {
    val badRefs = List(
      SchemaReferenceDto("bad\u0085name", Subject.unsafe("orders\u2028value"), 0),
      SchemaReferenceDto("line\u2029sep", Subject.unsafe("a/b"), -2)
    )
    val directRefs = SchemaMapping.references(badRefs)
    assertEquals(
      directRefs.left.toOption.map(_.details.flatMap(_.field)),
      Some(
        List(
          "references[0].name",
          "references[0].subject",
          "references[0].version",
          "references[1].name",
          "references[1].subject",
          "references[1].version"
        )
      )
    )

    val singleBadRef = SchemaMapping.references(
      List(SchemaReferenceDto("bad\u009fname", Subject.unsafe("address-value"), 1))
    )
    assertEquals(
      singleBadRef.left.toOption.map(_.message),
      Some("references[0].name must not contain control characters")
    )
    assertEquals(
      singleBadRef.left.toOption.map(_.details.flatMap(_.field)),
      Some(List("references[0].name"))
    )

    def detailFields(response: Response[String]): List[String] =
      body(response).hcursor
        .downField("details")
        .values
        .toList
        .flatten
        .flatMap(_.hcursor.get[Option[String]]("field").toOption.flatten)

    val badRegReq = request.copy(references = badRefs)
    val badCheckReq = CompatibilityCheckRequest(
      schemaType = "AVRO",
      definition = request.definition,
      references = badRefs
    )

    server().use { (backend, registry, _) =>
      for {
        regRes <- post(
          backend,
          s"/internal/v1/clusters/${cluster.value}/schemas/subjects/a%2fb/versions",
          badRegReq
        )
        compatRes <- putCompat(
          backend,
          subjectCompatPath(cluster, "a%2fb"),
          "BOGUS_LEVEL",
          roles = Set.empty
        )
        checkRes <- checkPost(
          backend,
          s"/internal/v1/clusters/${cluster.value}/schemas/subjects/a%2fb/versions/bogus/compatibility",
          badCheckReq
        )
        proposals <- registry.proposals.get
        subjectWrites <- registry.subjectWrites.get
        checked <- registry.checked.get
      } yield {
        assertEquals(regRes.code.code, 400, regRes.body)
        assertEquals(
          detailFields(regRes),
          List(
            "subject",
            "references[0].name",
            "references[0].subject",
            "references[0].version",
            "references[1].name",
            "references[1].subject",
            "references[1].version"
          )
        )

        assertEquals(compatRes.code.code, 400, compatRes.body)
        assertEquals(detailFields(compatRes), List("subject", "level"))

        assertEquals(checkRes.code.code, 400, checkRes.body)
        assertEquals(
          detailFields(checkRes),
          List(
            "subject",
            "version",
            "references[0].name",
            "references[0].subject",
            "references[0].version",
            "references[1].name",
            "references[1].subject",
            "references[1].version"
          )
        )

        assertEquals(proposals, Nil)
        assertEquals(subjectWrites, Nil)
        assertEquals(checked, Nil)
      }
    }
  }
}
