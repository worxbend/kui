package kui.cluster.infrastructure

import java.net.{InetAddress, UnknownHostException}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref}
import cats.syntax.all.*

import kui.config.UrlPolicy
import kui.kernel.cluster.BootstrapServers
import kui.kernel.error.{ApplicationError, ErrorCode}
import kui.testkit.KuiIOSuite

/** SSRF enforcement on runtime cluster registration: syntactic checks, deduplicated DNS resolution,
  * fail-closed unresolvable/timeout handling, and zero IP echoing on refusal.
  */
final class UrlBootstrapPolicySuite extends KuiIOSuite {

  List(
    "IPv4 loopback" -> "127.0.0.1:6379",
    "IPv6 loopback" -> "[::1]:9092",
    "AWS metadata IP" -> "169.254.169.254:9092",
    "localhost name" -> "localhost:9092",
    "RFC1918 private IP" -> "10.0.0.5:9092"
  ).foreach { case (label, bootstrap) =>
    test(s"strictPolicyRejectsSyntacticallyDisallowedTargetWithoutDns-$label") {
      for {
        dnsCalls <- Ref.of[IO, Int](0)
        policy = UrlBootstrapPolicy.withEffectResolver[IO](
          UrlPolicy.Strict,
          _ => dnsCalls.update(_ + 1).as(Array.empty[InetAddress])
        )
        result <- policy.check(BootstrapServers.unsafe(bootstrap))
        lookups <- dnsCalls.get
      } yield {
        assertEquals(lookups, 0, s"DNS must not run for syntactically disallowed $bootstrap")
        result match {
          case Left(invalid: ApplicationError.Invalid) =>
            assertEquals(invalid.code, ErrorCode.Validation)
            assertEquals(invalid.details.flatMap(_.field), List("bootstrapServers"))
          case other => fail(s"expected ApplicationError.Invalid for $label, got $other")
        }
      }
    }
  }

  test("strictPolicyRejectsDnsResolutionToDisallowedIpWithoutEchoingResolvedIp") {
    val cases = List(
      "loopback" -> ("127.0.0.1", Array(InetAddress.getByAddress(Array(127.toByte, 0, 0, 1)))),
      "metadata" -> (
        "169.254.169.254",
        Array(InetAddress.getByAddress(Array(169.toByte, 254.toByte, 169.toByte, 254.toByte)))
      ),
      "RFC1918" -> ("10.20.30.40", Array(InetAddress.getByAddress(Array(10.toByte, 20, 30, 40))))
    )

    cases.traverse_ { case (label, (ipText, resolved)) =>
      val policy = UrlBootstrapPolicy.withResolver[IO](UrlPolicy.Strict, _ => resolved)
      policy.check(BootstrapServers.unsafe("kafka.example.com:9092")).map {
        case Left(invalid: ApplicationError.Invalid) =>
          assertEquals(invalid.code, ErrorCode.Validation, label)
          assertEquals(invalid.details.flatMap(_.field), List("bootstrapServers"), label)
          assert(!invalid.message.contains(ipText), s"message must not echo $ipText: ${invalid.message}")
          assert(
            invalid.details.forall(_.restrictions.forall(!_.contains(ipText))),
            s"details must not echo $ipText: ${invalid.details}"
          )
        case other => fail(s"expected ApplicationError.Invalid for $label, got $other")
      }
    }
  }

  test("strictPolicyRejectsUnresolvableEmptyAndTimedOutDns") {
    val unresolvable = UrlBootstrapPolicy.withEffectResolver[IO](
      UrlPolicy.Strict,
      host => IO.raiseError(new UnknownHostException(host))
    )
    val empty = UrlBootstrapPolicy.withResolver[IO](UrlPolicy.Strict, _ => Array.empty[InetAddress])

    for {
      r1 <- unresolvable.check(BootstrapServers.unsafe("missing.example.com:9092"))
      r2 <- empty.check(BootstrapServers.unsafe("empty.example.com:9092"))
      r3 <- TestControl.executeEmbed {
        val hanging = UrlBootstrapPolicy.withEffectResolver[IO](
          UrlPolicy.Strict,
          _ => IO.never[Array[InetAddress]],
          resolveTimeout = 2.seconds
        )
        hanging.check(BootstrapServers.unsafe("slow.example.com:9092"))
      }
    } yield List(r1, r2, r3).foreach {
      case Left(invalid: ApplicationError.Invalid) =>
        assertEquals(invalid.code, ErrorCode.Validation)
        assertEquals(invalid.details.flatMap(_.field), List("bootstrapServers"))
      case other => fail(s"expected ApplicationError.Invalid, got $other")
    }
  }

  test("strictPolicyAllowsPublicAddressAndDeduplicatesHostsCaseInsensitively") {
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))

    for {
      seenHosts <- Ref.of[IO, List[String]](Nil)
      policy = UrlBootstrapPolicy.withEffectResolver[IO](
        UrlPolicy.Strict,
        host => seenHosts.update(_ :+ host).as(publicIp)
      )
      result <- policy.check(
        BootstrapServers.unsafe("kafka.example.com:9092,KAFKA.EXAMPLE.COM:9093")
      )
      lookups <- seenHosts.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(lookups.size, 1, s"expected deduplicated single lookup, got $lookups")
    }
  }

  test("devPolicyAllowsLoopbackAndPrivateWithoutDns") {
    for {
      dnsCalls <- Ref.of[IO, Int](0)
      policy = UrlBootstrapPolicy.withEffectResolver[IO](
        UrlPolicy.Dev,
        _ => dnsCalls.update(_ + 1).as(Array.empty[InetAddress])
      )
      result <- policy.check(BootstrapServers.unsafe("127.0.0.1:9092,10.0.0.5:9092"))
      lookups <- dnsCalls.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(lookups, 0)
    }
  }

  test("stalledBlockingDnsIsInterruptedOnResolveTimeout") {
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))
    val started = new CountDownLatch(1)
    val unblock = new CountDownLatch(1)
    val interrupted = new AtomicBoolean(false)

    val policy = UrlBootstrapPolicy.withResolver[IO](
      UrlPolicy.Strict,
      resolve = _ => {
        started.countDown()
        try {
          val _ = unblock.await(10L, TimeUnit.SECONDS)
          publicIp
        } catch {
          case e: InterruptedException =>
            interrupted.set(true)
            throw e
        }
      },
      resolveTimeout = 100.millis
    )

    policy
      .check(BootstrapServers.unsafe("stalled.example.com:9092"))
      .timeout(2.seconds)
      .map { result =>
        assertEquals(started.getCount, 0L, "blocking DNS resolver must have started")
        assert(interrupted.get(), "stalled blocking DNS must be interrupted when resolveTimeout expires")
        assertEquals(result, Left(UrlBootstrapPolicy.UnresolvableError))
      }
      .guarantee(IO.delay(unblock.countDown()))
  }
}
