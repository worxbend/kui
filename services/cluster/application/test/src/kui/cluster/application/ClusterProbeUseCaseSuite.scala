package kui.cluster.application

import cats.effect.{IO, Ref}

import kui.cluster.domain.*
import kui.kernel.Secret
import kui.kernel.cluster.{ClusterSecurity, SaslMechanism, SaslProtocol}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Direct unit coverage for `ClusterProbeUseCase`: delegation to `ConnectivityProbe`, all three
  * `Connectivity` verdicts, and structured observability fields without leaking profile credentials.
  */
final class ClusterProbeUseCaseSuite extends KuiIOSuite {

  private val canary: String = "kui-probe-secret-canary"

  private val sampleProfile: ClusterProfile =
    ClusterProfileFixtures.build(
      id = "staging-eu",
      name = "Staging EU",
      security = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.ScramSha512("probe-user", Secret(canary)),
        None
      ),
      version = ProfileVersion.Static,
      origin = ProfileOrigin.Stored
    )

  List(
    ("reachable", Connectivity.Reachable),
    ("authentication-failed", Connectivity.AuthenticationFailed("broker rejected credentials")),
    ("unreachable", Connectivity.Unreachable("timed out reaching broker"))
  ).foreach { case (expectedName, verdict) =>
    test(s"probe delegates to ConnectivityProbe and logs structured fields for $expectedName") {
      for {
        observed <- Ref.of[IO, List[ClusterProfile]](Nil)
        logger <- FakeStructuredLogger[IO]
        port = new ConnectivityProbe[IO] {
          def probe(profile: ClusterProfile): IO[Connectivity] =
            observed.update(_ :+ profile).as(verdict)
        }
        useCase = ClusterProbeUseCase.make[IO](port, logger)
        outcome <- useCase.probe(sampleProfile)
        probed <- observed.get
        entries <- logger.entries
      } yield {
        assertEquals(outcome, Right(verdict))
        assertEquals(probed, List(sampleProfile))
        assertEquals(entries.size, 1, entries.toString)

        val entry = entries.head
        assertEquals(entry.level, "info")
        assertEquals(entry.message, "a connection test was run")
        assertEquals(
          entry.context,
          Map(
            "service.name" -> ClusterService.Id.value,
            "operation" -> ClusterProbeUseCase.Operation,
            "cluster.id" -> sampleProfile.id.value,
            "probe.verdict" -> expectedName
          )
        )
        assert(!entry.message.contains(canary), entry.message)
        assert(entry.context.values.forall(!_.contains(canary)), entry.context.toString)
      }
    }
  }

  test("nameOf maps every Connectivity verdict to its stable log label") {
    assertEquals(ClusterProbeUseCase.nameOf(Connectivity.Reachable), "reachable")
    assertEquals(
      ClusterProbeUseCase.nameOf(Connectivity.AuthenticationFailed("bad credentials")),
      "authentication-failed"
    )
    assertEquals(ClusterProbeUseCase.nameOf(Connectivity.Unreachable("timeout")), "unreachable")
  }

  test("actor-attributed probe emits user.id, principal.kind, and outcome without leaking secrets") {
    for {
      logger <- FakeStructuredLogger[IO]
      port = new ConnectivityProbe[IO] {
        def probe(profile: ClusterProfile): IO[Connectivity] = IO.pure(Connectivity.Reachable)
      }
      useCase = ClusterProbeUseCase.make[IO](port, logger)
      outcome <- useCase.probe(sampleProfile, "a1b2c3d4e5f60708", "session")
      entries <- logger.entries
    } yield {
      assertEquals(outcome, Right(Connectivity.Reachable))
      assertEquals(entries.size, 1, entries.toString)
      val ctx = entries.head.context
      assertEquals(ctx.get("user.id"), Some("a1b2c3d4e5f60708"))
      assertEquals(ctx.get("principal.kind"), Some("session"))
      assertEquals(ctx.get("outcome"), Some("reachable"))
      assertEquals(ctx.get("cluster.id"), Some(sampleProfile.id.value))
      assert(ctx.values.forall(!_.contains(canary)), ctx.toString)
    }
  }
}
