package kui.cluster.api

import cats.effect.Async
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Counter
import sttp.tapir.server.ServerEndpoint

import kui.cluster.application.{
  AppearanceAccent,
  AppearanceDensity,
  AppearanceTheme,
  MessageBrowserSettings,
  MessageViewMode,
  UiAppearance,
  UiSettingsUseCase
}
import kui.cluster.contract.ClusterEndpoints
import kui.cluster.contract.dto.{MessageBrowserSettingsDto, UiAppearanceDto}
import kui.http.principal.{RbacGuard, SecuredRoutes}
import kui.kernel.error.{ApplicationError, FieldError, KuiError}
import kui.security.PrincipalCodec

/** Principal-scoped appearance settings, mapped at the API boundary. */
object UiSettingsRoutes {

  def apply[F[_]: Async](
      settings: UiSettingsUseCase[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Any, F]] = {
    val secured = ClusterApi.Securing[F](principals, rejections, logger, guard)

    List(
      secured(ClusterEndpoints.getUiSettings) { principal => cluster =>
        settings.get(principal, cluster).map(_.map(toWire))
      },
      secured.withBody(ClusterEndpoints.putUiSettings)(input => SecuredRoutes.bodyBytes(input._3)) {
        principal =>
          { case (_, cluster, request) =>
            fromWire(request) match {
              case Left(error) => error.asLeft[UiAppearanceDto].pure[F]
              case Right(appearance) =>
                settings.put(principal, cluster, appearance).map(_.map(toWire))
            }
          }
      },
      secured(ClusterEndpoints.getMessageBrowserSettings) { principal => cluster =>
        settings.getMessageBrowser(principal, cluster).map(_.map(toMessageBrowserWire))
      },
      secured.withBody(ClusterEndpoints.putMessageBrowserSettings)(input =>
        SecuredRoutes.bodyBytes(input._3)
      ) { principal =>
        { case (_, cluster, request) =>
          fromMessageBrowserWire(request) match {
            case Left(error) => error.asLeft[MessageBrowserSettingsDto].pure[F]
            case Right(browserSettings) =>
              settings
                .putMessageBrowser(principal, cluster, browserSettings)
                .map(_.map(toMessageBrowserWire))
          }
        }
      }
    )
  }

  private val AllowedThemes: String = AppearanceTheme.values.map(_.wire).mkString(", ")
  private val AllowedAccents: String = AppearanceAccent.values.map(_.wire).mkString(", ")
  private val AllowedDensities: String = AppearanceDensity.values.map(_.wire).mkString(", ")
  private val AllowedModes: String = MessageViewMode.values.map(_.wire).mkString(", ")

  private def toWire(appearance: UiAppearance): UiAppearanceDto =
    UiAppearanceDto(appearance.theme.wire, appearance.accent.wire, appearance.density.wire)

  private def fromWire(dto: UiAppearanceDto): Either[KuiError, UiAppearance] =
    (
      AppearanceTheme
        .fromWire(dto.theme)
        .toValidNel(FieldError.of("theme", s"must be one of $AllowedThemes")),
      AppearanceAccent
        .fromWire(dto.accent)
        .toValidNel(FieldError.of("accent", s"must be one of $AllowedAccents")),
      AppearanceDensity
        .fromWire(dto.density)
        .toValidNel(FieldError.of("density", s"must be one of $AllowedDensities"))
    ).mapN(UiAppearance.apply)
      .toEither
      .leftMap(problems => ApplicationError.Invalid("appearance settings are not valid", problems.toList))

  private def toMessageBrowserWire(settings: MessageBrowserSettings): MessageBrowserSettingsDto =
    MessageBrowserSettingsDto(settings.pageSize, settings.mode.wire)

  private def fromMessageBrowserWire(
      dto: MessageBrowserSettingsDto
  ): Either[KuiError, MessageBrowserSettings] = {
    val pageSizeError =
      MessageBrowserSettings.from(dto.pageSize, MessageBrowserSettings.Default.mode).swap.toOption
    val modeResult = MessageViewMode.fromWire(dto.mode)

    (pageSizeError, modeResult) match {
      case (None, Some(mode)) =>
        MessageBrowserSettings.from(dto.pageSize, mode)
      case _ =>
        val pageErrors = pageSizeError.toList.flatMap(_.details)
        val modeErrors =
          if modeResult.isDefined then Nil
          else List(FieldError.of("mode", s"must be one of $AllowedModes"))
        Left(ApplicationError.Invalid("message browser settings are not valid", pageErrors ++ modeErrors))
    }
  }
}
