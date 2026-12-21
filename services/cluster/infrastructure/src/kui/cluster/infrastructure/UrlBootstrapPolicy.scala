package kui.cluster.infrastructure

import java.net.InetAddress
import java.util.Locale

import scala.concurrent.duration.*

import cats.effect.kernel.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*

import kui.cluster.domain.BootstrapPolicy
import kui.config.{SafeUrl, UrlPolicy}
import kui.kernel.cluster.BootstrapServers
import kui.kernel.error.{ApplicationError, FieldError, KuiError}

/** `UrlPolicy`-backed [[BootstrapPolicy]] adapter enforcing the exact same syntactic (`SafeUrl.from`) and
  * deduplicated DNS-resolved (`InetAddress.getAllByName` + `UrlPolicy.allowsAddress`) SSRF rules on runtime
  * cluster registration as [[ConnectivityProbeAdapter]] enforces on connection tests.
  */
final class UrlBootstrapPolicy[F[_]] private (
    urlPolicy: UrlPolicy,
    resolve: String => F[Array[InetAddress]],
    resolveTimeout: FiniteDuration
)(using Async[F])
    extends BootstrapPolicy[F] {

  def check(bootstrap: BootstrapServers): F[Either[KuiError, Unit]] =
    if urlPolicy.allowLoopback && urlPolicy.allowPrivate then Async[F].pure(Right(()))
    else if !UrlBootstrapPolicy.passesSyntacticPolicy(bootstrap, urlPolicy) then
      Async[F].pure(Left(UrlBootstrapPolicy.RefusedError))
    else
      UrlBootstrapPolicy
        .checkResolved(bootstrap, urlPolicy, resolve)
        .timeoutTo(resolveTimeout, Async[F].pure(UrlBootstrapPolicy.PolicyVerdict.Unresolvable))
        .map {
          case UrlBootstrapPolicy.PolicyVerdict.Allowed(_) => Right(())
          case UrlBootstrapPolicy.PolicyVerdict.Refused => Left(UrlBootstrapPolicy.RefusedError)
          case UrlBootstrapPolicy.PolicyVerdict.Unresolvable => Left(UrlBootstrapPolicy.UnresolvableError)
        }
}

object UrlBootstrapPolicy {

  /** Upper bound on DNS resolution while validating a runtime cluster registration. */
  val DefaultResolveTimeout: FiniteDuration = ConnectivityProbeAdapter.DefaultProbeTimeout

  /** Fixed refusal returned when a bootstrap address is syntactically or DNS-resolved disallowed. Never
    * echoes resolved IPs or internal network addresses.
    */
  val RefusedError: KuiError =
    ApplicationError.Invalid(
      "the cluster is not valid",
      List(
        FieldError.of(
          "bootstrapServers",
          "bootstrap address is not allowed by the deployment URL policy"
        )
      )
    )

  /** Fixed failure returned when a bootstrap hostname cannot be resolved under a restrictive URL policy. */
  val UnresolvableError: KuiError =
    ApplicationError.Invalid(
      "the cluster is not valid",
      List(
        FieldError.of(
          "bootstrapServers",
          "bootstrap host could not be resolved"
        )
      )
    )

  private[infrastructure] enum PolicyVerdict {
    case Allowed(resolved: Map[String, InetAddress])
    case Refused
    case Unresolvable
  }

  def apply[F[_]: Async](urlPolicy: UrlPolicy): BootstrapPolicy[F] =
    withResolver[F](urlPolicy, InetAddress.getAllByName)

  private[infrastructure] def withResolver[F[_]: Async](
      urlPolicy: UrlPolicy,
      resolve: String => Array[InetAddress],
      resolveTimeout: FiniteDuration = DefaultResolveTimeout
  ): BootstrapPolicy[F] =
    withEffectResolver[F](urlPolicy, host => Async[F].interruptible(resolve(host)), resolveTimeout)

  private[infrastructure] def withEffectResolver[F[_]: Async](
      urlPolicy: UrlPolicy,
      resolve: String => F[Array[InetAddress]],
      resolveTimeout: FiniteDuration = DefaultResolveTimeout
  ): BootstrapPolicy[F] =
    new UrlBootstrapPolicy[F](urlPolicy, resolve, resolveTimeout)

  private[infrastructure] def passesSyntacticPolicy(
      bootstrap: BootstrapServers,
      urlPolicy: UrlPolicy
  ): Boolean =
    (urlPolicy.allowLoopback && urlPolicy.allowPrivate) ||
      bootstrap.hosts.forall(entry => SafeUrl.from(s"http://${rawHostOf(entry)}:9092", urlPolicy).isRight)

  private[infrastructure] def checkResolved[F[_]: Async](
      bootstrap: BootstrapServers,
      urlPolicy: UrlPolicy,
      resolve: String => F[Array[InetAddress]]
  ): F[PolicyVerdict] =
    if urlPolicy.allowLoopback && urlPolicy.allowPrivate then Async[F].pure(PolicyVerdict.Allowed(Map.empty))
    else
      bootstrap.hosts
        .map(hostOf)
        .distinctBy(_.toLowerCase(Locale.ROOT))
        .foldM(PolicyVerdict.Allowed(Map.empty): PolicyVerdict) {
          case (PolicyVerdict.Allowed(acc), host) =>
            checkResolvedHost(host, urlPolicy, resolve).map {
              case PolicyVerdict.Allowed(resolved) => PolicyVerdict.Allowed(acc ++ resolved)
              case denied => denied
            }
          case (denied, _) => Async[F].pure(denied)
        }

  private def checkResolvedHost[F[_]: Async](
      host: String,
      urlPolicy: UrlPolicy,
      resolve: String => F[Array[InetAddress]]
  ): F[PolicyVerdict] =
    Async[F].defer(resolve(host)).attempt.map {
      case Left(_) => PolicyVerdict.Unresolvable
      case Right(resolved) =>
        resolved.toList match {
          case Nil => PolicyVerdict.Unresolvable
          case addresses =>
            if addresses.forall(UrlPolicy.allowsAddress(_, urlPolicy)) then
              PolicyVerdict.Allowed(Map(host.toLowerCase(Locale.ROOT) -> addresses.head))
            else PolicyVerdict.Refused
        }
    }

  private[infrastructure] def rawHostOf(entry: String): String = {
    val separator = entry.lastIndexOf(':')
    val host = if separator > 0 then entry.substring(0, separator) else entry
    host.trim
  }

  private[infrastructure] def hostOf(entry: String): String =
    rawHostOf(entry).stripPrefix("[").stripSuffix("]")

  /** Formats a validated numeric `InetAddress` for `bootstrap.servers`, stripping any IPv6 scope suffix and
    * bracketing IPv6 literals.
    */
  private[infrastructure] def formatPinnedHost(address: InetAddress): String = {
    val raw = address.getHostAddress
    val withoutScope = raw.indexOf('%') match {
      case -1 => raw
      case idx => raw.substring(0, idx)
    }
    if withoutScope.contains(':') then s"[$withoutScope]" else withoutScope
  }
}
