package kui.cluster.contract.dto

import scala.concurrent.duration.{DurationLong, FiniteDuration}

import io.circe.syntax.*
import io.circe.{Codec, Decoder, DecodingFailure, Encoder, HCursor, Json}
import sttp.tapir.{FieldName, Schema, SchemaType, Validator}

import kui.kernel.Secret
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterSecurity,
  KeyStoreRef,
  PropertyValue,
  SaslMechanism,
  SaslProtocol,
  StoreSource,
  StoreType,
  TlsConfig,
  TrustStoreRef
}

/** The wire form of everything a Kafka client is built from — credentials included.
  *
  * ==This is the only file in KUI that can write a credential==
  *
  * A `Secret[String]` has no `Encoder` anywhere else: `libs/contracts-core`'s `KernelCodecs` deliberately
  * gives it none, so a public DTO that tried to carry one would not compile. The encoder below is the single
  * exception, it lives in a module that only the internal profile endpoint uses, and
  * `kui.cluster.api.SecretLeakSuite` asserts on every declared endpoint that its output is the one place a
  * secret can appear.
  *
  * ==Why the codecs are written out rather than derived==
  *
  * ADR-007 forbids automatic derivation for the ordinary reason — a derived codec makes a field's wire name a
  * consequence of a Scala identifier — and here there is a second, sharper one. A derived encoder over
  * `ClusterSecurity` would pick up any field added to the ADT later, including one that is not a `Secret`,
  * and put it on the wire without anybody deciding to. Written out, adding a field is a compile error in this
  * file, which is exactly where the decision belongs.
  *
  * ==Why a discriminated object rather than a flat one==
  *
  * Each sum type encodes as `{"kind": "...", ...}`. The alternative — inferring the case from which fields
  * are present — makes every future case a potential ambiguity with an existing one, and the failure is a
  * profile silently decoding as the wrong mechanism, which shows up as an authentication error against a
  * production cluster.
  */
object ClusterConnectionCodecs {

  /** The only `Encoder[Secret[String]]` in the codebase. See the class comment. */
  given Codec[Secret[String]] = Codec.from(
    Decoder[String].map(Secret(_)),
    Encoder[String].contramap(_.value)
  )

  /** A secret is a string on the wire and an opaque one in the generated document: the description says what
    * it is so that an operator reading the OpenAPI knows this endpoint is credential-bearing.
    */
  given Schema[Secret[String]] =
    Schema.string[Secret[String]].description("A credential. Internal channel only; never on /api/v1")

  given Codec[BootstrapServers] = Codec.from(
    Decoder[String].emap(BootstrapServers.from(_).left.map(_.message)),
    Encoder[String].contramap(_.value)
  )

  given Schema[BootstrapServers] =
    Schema.string[BootstrapServers].description("host:port[,host:port] as Kafka's bootstrap.servers wants it")

  given Codec[StoreType] = Codec.from(
    Decoder[String].emap(raw =>
      StoreType.values.find(_.wireName == raw).toRight(s"'$raw' is not a key or trust store type")
    ),
    Encoder[String].contramap(_.wireName)
  )

  given Schema[StoreType] = Schema.string[StoreType].description("JKS, PKCS12 or PEM")

  given Codec[StoreSource] = Codec.from(
    (cursor: HCursor) =>
      cursor.get[String]("kind").flatMap {
        case "inline" => cursor.get[Secret[String]]("base64").map(StoreSource.Inline(_))
        case "path" => cursor.get[String]("path").map(StoreSource.FromPath(_))
        case other => Left(DecodingFailure(s"'$other' is not a store source", cursor.history))
      },
    {
      case StoreSource.Inline(base64) =>
        Json.obj("kind" -> "inline".asJson, "base64" -> base64.asJson)
      case StoreSource.FromPath(path) =>
        Json.obj("kind" -> "path".asJson, "path" -> path.asJson)
    }
  )

  final private case class InlineStoreSourceDocument(kind: String, base64: Secret[String])
  final private case class PathStoreSourceDocument(kind: String, path: String)

  given Schema[StoreSource] = discriminatedCoproduct[StoreSource](
    name = "kui.kernel.cluster.StoreSource",
    variants = List(
      "inline" -> Schema
        .derived[InlineStoreSourceDocument]
        .modify(_.kind)(kindConstraint("inline"))
        .name(Schema.SName("kui.kernel.cluster.StoreSource.Inline")),
      "path" -> Schema
        .derived[PathStoreSourceDocument]
        .modify(_.kind)(kindConstraint("path"))
        .name(Schema.SName("kui.kernel.cluster.StoreSource.FromPath"))
    )
  )

  given Codec[TrustStoreRef] = Codec.from(
    (cursor: HCursor) =>
      for {
        source <- cursor.get[StoreSource]("source")
        password <- cursor.get[Option[Secret[String]]]("password")
        storeType <- cursor.get[StoreType]("storeType")
      } yield TrustStoreRef(source, password, storeType),
    (ref: TrustStoreRef) =>
      Json.obj(
        "source" -> ref.source.asJson,
        "password" -> ref.password.asJson,
        "storeType" -> ref.storeType.asJson
      )
  )

  given Schema[TrustStoreRef] = Schema.derived[TrustStoreRef]

  given Codec[KeyStoreRef] = Codec.from(
    (cursor: HCursor) =>
      for {
        source <- cursor.get[StoreSource]("source")
        password <- cursor.get[Option[Secret[String]]]("password")
        keyPassword <- cursor.get[Option[Secret[String]]]("keyPassword")
        storeType <- cursor.get[StoreType]("storeType")
      } yield KeyStoreRef(source, password, keyPassword, storeType),
    (ref: KeyStoreRef) =>
      Json.obj(
        "source" -> ref.source.asJson,
        "password" -> ref.password.asJson,
        "keyPassword" -> ref.keyPassword.asJson,
        "storeType" -> ref.storeType.asJson
      )
  )

  given Schema[KeyStoreRef] = Schema.derived[KeyStoreRef]

  given Codec[TlsConfig] = Codec.from(
    (cursor: HCursor) =>
      for {
        truststore <- cursor.get[Option[TrustStoreRef]]("truststore")
        keystore <- cursor.get[Option[KeyStoreRef]]("keystore")
        // No default. `verifyHostname` has no safe default that is also honest: `true` would silently
        // re-enable a check the producer had turned off, and `false` would silently disable one it had
        // not. A profile that does not say is a profile this consumer must refuse.
        verifyHostname <- cursor.get[Boolean]("verifyHostname")
        enabledProtocols <- cursor.get[Option[List[String]]]("enabledProtocols")
        cipherSuites <- cursor.get[Option[List[String]]]("cipherSuites")
      } yield TlsConfig(truststore, keystore, verifyHostname, enabledProtocols, cipherSuites),
    (tls: TlsConfig) =>
      Json.obj(
        "truststore" -> tls.truststore.asJson,
        "keystore" -> tls.keystore.asJson,
        "verifyHostname" -> tls.verifyHostname.asJson,
        "enabledProtocols" -> tls.enabledProtocols.asJson,
        "cipherSuites" -> tls.cipherSuites.asJson
      )
  )

  given Schema[TlsConfig] = Schema.derived[TlsConfig]

  given Codec[SaslProtocol] = Codec.from(
    Decoder[String].emap {
      case "SASL_PLAINTEXT" => Right(SaslProtocol.SaslPlaintext)
      case "SASL_SSL" => Right(SaslProtocol.SaslSsl)
      case other => Left(s"'$other' is not a SASL protocol")
    },
    Encoder[String].contramap {
      case SaslProtocol.SaslPlaintext => "SASL_PLAINTEXT"
      case SaslProtocol.SaslSsl => "SASL_SSL"
    }
  )

  given Schema[SaslProtocol] = Schema.string[SaslProtocol].description("SASL_PLAINTEXT or SASL_SSL")

  /** The `kind` discriminator, one per case.
    *
    * Spelled out rather than derived from the case name, for the reason `SearchMode.wire` gives: renaming a
    * Scala case must not change a wire contract that a running consumer is already decoding.
    */
  private object MechanismKind {
    val Plain = "plain"
    val ScramSha256 = "scram-sha-256"
    val ScramSha512 = "scram-sha-512"
    val Gssapi = "gssapi"
    val OAuthBearer = "oauthbearer"
    val AwsMskIam = "aws-msk-iam"
    val AzureEntra = "azure-entra"
    val GcpManagedKafka = "gcp-managed-kafka"
  }

  given Codec[SaslMechanism] = Codec.from(
    (cursor: HCursor) =>
      cursor.get[String]("kind").flatMap {
        case MechanismKind.Plain => userAndPassword(cursor).map(SaslMechanism.Plain(_, _))
        case MechanismKind.ScramSha256 => userAndPassword(cursor).map(SaslMechanism.ScramSha256(_, _))
        case MechanismKind.ScramSha512 => userAndPassword(cursor).map(SaslMechanism.ScramSha512(_, _))
        case MechanismKind.Gssapi =>
          for {
            serviceName <- cursor.get[String]("serviceName")
            principal <- cursor.get[String]("principal")
            keyTab <- cursor.get[Option[String]]("keyTab")
            useTicketCache <- cursor.get[Boolean]("useTicketCache")
            storeKey <- cursor.get[Boolean]("storeKey")
          } yield SaslMechanism.Gssapi(serviceName, principal, keyTab, useTicketCache, storeKey)
        case MechanismKind.OAuthBearer =>
          for {
            tokenEndpoint <- cursor.get[String]("tokenEndpoint")
            clientId <- cursor.get[String]("clientId")
            clientSecret <- cursor.get[Secret[String]]("clientSecret")
            scope <- cursor.get[Option[String]]("scope")
          } yield SaslMechanism.OAuthBearer(tokenEndpoint, clientId, clientSecret, scope)
        case MechanismKind.AwsMskIam =>
          for {
            profile <- cursor.get[Option[String]]("profile")
            roleArn <- cursor.get[Option[String]]("roleArn")
            stsRegion <- cursor.get[Option[String]]("stsRegion")
          } yield SaslMechanism.AwsMskIam(profile, roleArn, stsRegion)
        case MechanismKind.AzureEntra =>
          for {
            namespace <- cursor.get[String]("namespace")
            tokenEndpoint <- cursor.get[Option[String]]("tokenEndpoint")
          } yield SaslMechanism.AzureEntra(namespace, tokenEndpoint)
        case MechanismKind.GcpManagedKafka => Right(SaslMechanism.GcpManagedKafka)
        case other => Left(DecodingFailure(s"'$other' is not a SASL mechanism", cursor.history))
      },
    {
      case SaslMechanism.Plain(username, password) => credential(MechanismKind.Plain, username, password)
      case SaslMechanism.ScramSha256(username, password) =>
        credential(MechanismKind.ScramSha256, username, password)
      case SaslMechanism.ScramSha512(username, password) =>
        credential(MechanismKind.ScramSha512, username, password)
      case SaslMechanism.Gssapi(serviceName, principal, keyTab, useTicketCache, storeKey) =>
        Json.obj(
          "kind" -> MechanismKind.Gssapi.asJson,
          "serviceName" -> serviceName.asJson,
          "principal" -> principal.asJson,
          "keyTab" -> keyTab.asJson,
          "useTicketCache" -> useTicketCache.asJson,
          "storeKey" -> storeKey.asJson
        )
      case SaslMechanism.OAuthBearer(tokenEndpoint, clientId, clientSecret, scope) =>
        Json.obj(
          "kind" -> MechanismKind.OAuthBearer.asJson,
          "tokenEndpoint" -> tokenEndpoint.asJson,
          "clientId" -> clientId.asJson,
          "clientSecret" -> clientSecret.asJson,
          "scope" -> scope.asJson
        )
      case SaslMechanism.AwsMskIam(profile, roleArn, stsRegion) =>
        Json.obj(
          "kind" -> MechanismKind.AwsMskIam.asJson,
          "profile" -> profile.asJson,
          "roleArn" -> roleArn.asJson,
          "stsRegion" -> stsRegion.asJson
        )
      case SaslMechanism.AzureEntra(namespace, tokenEndpoint) =>
        Json.obj(
          "kind" -> MechanismKind.AzureEntra.asJson,
          "namespace" -> namespace.asJson,
          "tokenEndpoint" -> tokenEndpoint.asJson
        )
      case SaslMechanism.GcpManagedKafka => Json.obj("kind" -> MechanismKind.GcpManagedKafka.asJson)
    }
  )

  final private case class PlainMechanismDocument(kind: String, username: String, password: Secret[String])
  final private case class ScramSha256MechanismDocument(
      kind: String,
      username: String,
      password: Secret[String]
  )
  final private case class ScramSha512MechanismDocument(
      kind: String,
      username: String,
      password: Secret[String]
  )
  final private case class GssapiMechanismDocument(
      kind: String,
      serviceName: String,
      principal: String,
      keyTab: Option[String],
      useTicketCache: Boolean,
      storeKey: Boolean
  )
  final private case class OAuthBearerMechanismDocument(
      kind: String,
      tokenEndpoint: String,
      clientId: String,
      clientSecret: Secret[String],
      scope: Option[String]
  )
  final private case class AwsMskIamMechanismDocument(
      kind: String,
      profile: Option[String],
      roleArn: Option[String],
      stsRegion: Option[String]
  )
  final private case class AzureEntraMechanismDocument(
      kind: String,
      namespace: String,
      tokenEndpoint: Option[String]
  )
  final private case class GcpManagedKafkaMechanismDocument(kind: String)

  given Schema[SaslMechanism] = discriminatedCoproduct[SaslMechanism](
    name = "kui.kernel.cluster.SaslMechanism",
    variants = List(
      MechanismKind.Plain -> Schema
        .derived[PlainMechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.Plain))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.Plain")),
      MechanismKind.ScramSha256 -> Schema
        .derived[ScramSha256MechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.ScramSha256))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.ScramSha256")),
      MechanismKind.ScramSha512 -> Schema
        .derived[ScramSha512MechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.ScramSha512))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.ScramSha512")),
      MechanismKind.Gssapi -> Schema
        .derived[GssapiMechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.Gssapi))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.Gssapi")),
      MechanismKind.OAuthBearer -> Schema
        .derived[OAuthBearerMechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.OAuthBearer))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.OAuthBearer")),
      MechanismKind.AwsMskIam -> Schema
        .derived[AwsMskIamMechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.AwsMskIam))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.AwsMskIam")),
      MechanismKind.AzureEntra -> Schema
        .derived[AzureEntraMechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.AzureEntra))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.AzureEntra")),
      MechanismKind.GcpManagedKafka -> Schema
        .derived[GcpManagedKafkaMechanismDocument]
        .modify(_.kind)(kindConstraint(MechanismKind.GcpManagedKafka))
        .name(Schema.SName("kui.kernel.cluster.SaslMechanism.GcpManagedKafka"))
    )
  )

  private def userAndPassword(cursor: HCursor): Decoder.Result[(String, Secret[String])] =
    for {
      username <- cursor.get[String]("username")
      password <- cursor.get[Secret[String]]("password")
    } yield (username, password)

  private def credential(kind: String, username: String, password: Secret[String]): Json =
    Json.obj("kind" -> kind.asJson, "username" -> username.asJson, "password" -> password.asJson)

  given Codec[ClusterSecurity] = Codec.from(
    (cursor: HCursor) =>
      cursor.get[String]("kind").flatMap {
        case "plaintext" => Right(ClusterSecurity.Plaintext)
        case "ssl" => cursor.get[TlsConfig]("tls").map(ClusterSecurity.Ssl(_))
        case "sasl" =>
          for {
            protocol <- cursor.get[SaslProtocol]("protocol")
            mechanism <- cursor.get[SaslMechanism]("mechanism")
            tls <- cursor.get[Option[TlsConfig]]("tls")
          } yield ClusterSecurity.Sasl(protocol, mechanism, tls)
        case other => Left(DecodingFailure(s"'$other' is not a cluster security mode", cursor.history))
      },
    {
      case ClusterSecurity.Plaintext => Json.obj("kind" -> "plaintext".asJson)
      case ClusterSecurity.Ssl(tls) => Json.obj("kind" -> "ssl".asJson, "tls" -> tls.asJson)
      case ClusterSecurity.Sasl(protocol, mechanism, tls) =>
        Json.obj(
          "kind" -> "sasl".asJson,
          "protocol" -> protocol.asJson,
          "mechanism" -> mechanism.asJson,
          "tls" -> tls.asJson
        )
    }
  )

  final private case class PlaintextSecurityDocument(kind: String)
  final private case class SslSecurityDocument(kind: String, tls: TlsConfig)
  final private case class SaslSecurityDocument(
      kind: String,
      protocol: SaslProtocol,
      mechanism: SaslMechanism,
      tls: Option[TlsConfig]
  )

  given Schema[ClusterSecurity] = discriminatedCoproduct[ClusterSecurity](
    name = "kui.kernel.cluster.ClusterSecurity",
    variants = List(
      "plaintext" -> Schema
        .derived[PlaintextSecurityDocument]
        .modify(_.kind)(kindConstraint("plaintext"))
        .name(Schema.SName("kui.kernel.cluster.ClusterSecurity.Plaintext")),
      "ssl" -> Schema
        .derived[SslSecurityDocument]
        .modify(_.kind)(kindConstraint("ssl"))
        .name(Schema.SName("kui.kernel.cluster.ClusterSecurity.Ssl")),
      "sasl" -> Schema
        .derived[SaslSecurityDocument]
        .modify(_.kind)(kindConstraint("sasl"))
        .name(Schema.SName("kui.kernel.cluster.ClusterSecurity.Sasl"))
    )
  )

  /** A property value carries whether it is sensitive, so that the consumer rebuilds a `ClientProperties`
    * that still knows which of its own keys must never be logged. Losing that flag in transit would mean the
    * consuming service redacts nothing, which is how `sasl.jaas.config` ends up in a log line two services
    * away from the one that was careful about it.
    */
  given Codec[PropertyValue] = Codec.from(
    (cursor: HCursor) =>
      for {
        // No default. Defaulting an omitted `sensitive` flag to `false` would silently downgrade a
        // credential property to plain text.
        sensitive <- cursor.get[Boolean]("sensitive")
        value <- cursor.get[String]("value")
      } yield if sensitive then PropertyValue.Sensitive(Secret(value)) else PropertyValue.Plain(value),
    (property: PropertyValue) =>
      Json.obj(
        "sensitive" -> (property match {
          case PropertyValue.Plain(_) => false
          case PropertyValue.Sensitive(_) => true
        }).asJson,
        "value" -> property.unsafeValue.asJson
      )
  )

  final private case class PropertyValueDocument(sensitive: Boolean, value: String)

  given Schema[PropertyValue] = Schema
    .derived[PropertyValueDocument]
    .name(Schema.SName("kui.kernel.cluster.PropertyValue"))
    .as[PropertyValue]
    .description("One Kafka client property override, carrying whether its value is sensitive")

  given Codec[ClientProperties] = Codec.from(
    Decoder[Map[String, PropertyValue]].map { entries =>
      ClientProperties.fromMap(entries.map { (key, value) =>
        val promoted = value match {
          case PropertyValue.Plain(raw) if ClientProperties.isSensitiveKey(key.trim) =>
            PropertyValue.Sensitive(Secret(raw))
          case other => other
        }
        key -> promoted
      })
    },
    // Keys sorted, so the same overrides always produce the same bytes. A `Map`'s own iteration order is
    // not a contract, and an ETag-driven consumer that re-fetched because two identical profiles hashed
    // differently would rebuild every Kafka client for nothing.
    (properties: ClientProperties) =>
      Json.fromFields(properties.entries.toList.sortBy(_._1).map((key, value) => key -> value.asJson))
  )

  given Schema[ClientProperties] =
    Schema.schemaForMap[PropertyValue].as[ClientProperties].description("Raw Kafka client property overrides")

  /** Durations travel as whole milliseconds, which is the unit every Kafka client property is expressed in
    * anyway, so nothing has to decide what `"30s"` means on the far side.
    */
  given Codec[AdminTuning] = Codec.from(
    (cursor: HCursor) =>
      for {
        requestTimeout <- decodeMillis(cursor, "requestTimeoutMs")
        apiTimeout <- decodeMillis(cursor, "apiTimeoutMs")
        topicChunkSize <- cursor.get[Int]("topicChunkSize")
        partitionChunkSize <- cursor.get[Int]("partitionChunkSize")
        groupChunkSize <- cursor.get[Int]("groupChunkSize")
        parallelism <- cursor.get[Int]("parallelism")
        metadataRefresh <- decodeMillis(cursor, "metadataRefreshMs")
        capabilityRefresh <- decodeMillis(cursor, "capabilityRefreshMs")
        tuning = AdminTuning(
          requestTimeout = requestTimeout,
          apiTimeout = apiTimeout,
          topicChunkSize = topicChunkSize,
          partitionChunkSize = partitionChunkSize,
          groupChunkSize = groupChunkSize,
          parallelism = parallelism,
          metadataRefresh = metadataRefresh,
          capabilityRefresh = capabilityRefresh
        )
        validated <- tuning.validate.left.map(errors =>
          DecodingFailure(errors.toList.map(_.message).mkString("; "), cursor.history)
        )
      } yield validated,
    (admin: AdminTuning) =>
      Json.obj(
        "requestTimeoutMs" -> admin.requestTimeout.toMillis.asJson,
        "apiTimeoutMs" -> admin.apiTimeout.toMillis.asJson,
        "topicChunkSize" -> admin.topicChunkSize.asJson,
        "partitionChunkSize" -> admin.partitionChunkSize.asJson,
        "groupChunkSize" -> admin.groupChunkSize.asJson,
        "parallelism" -> admin.parallelism.asJson,
        "metadataRefreshMs" -> admin.metadataRefresh.toMillis.asJson,
        "capabilityRefreshMs" -> admin.capabilityRefresh.toMillis.asJson
      )
  )

  /** The documented shape of the admin block.
    *
    * Described rather than derived, because `AdminTuning`'s Scala fields are `FiniteDuration`s and its wire
    * fields are whole milliseconds. A derived schema would document a shape the encoder above does not
    * produce, which is worse than no schema: a generated client would be built against it.
    */
  final private case class AdminTuningDocument(
      requestTimeoutMs: Long,
      apiTimeoutMs: Long,
      topicChunkSize: Int,
      partitionChunkSize: Int,
      groupChunkSize: Int,
      parallelism: Int,
      metadataRefreshMs: Long,
      capabilityRefreshMs: Long
  )

  given Schema[AdminTuning] = Schema
    .derived[AdminTuningDocument]
    .as[AdminTuning]
    .description("Admin client timeouts, chunk sizes and refresh intervals, in whole milliseconds")

  private val MaxFiniteDurationMillis: Long = Long.MaxValue / 1_000_000L

  private def decodeMillis(cursor: HCursor, field: String): Decoder.Result[FiniteDuration] = {
    val fieldCursor = cursor.downField(field)
    fieldCursor.as[Long].flatMap { value =>
      if value >= 1L && value <= MaxFiniteDurationMillis then Right(value.millis)
      else
        Left(
          DecodingFailure(
            s"$field must be between 1 and $MaxFiniteDurationMillis milliseconds, got $value",
            fieldCursor.history
          )
        )
    }
  }

  private def kindConstraint(value: String): Schema[String] => Schema[String] =
    _.validate(Validator.enumeration(List(value), Some(_)))

  private def discriminatedCoproduct[A](
      name: String,
      variants: List[(String, Schema[?])]
  ): Schema[A] = {
    val mapping: Map[String, SchemaType.SRef[?]] = variants.flatMap { (kind, schema) =>
      schema.name.map(sname => kind -> SchemaType.SRef[Any](sname))
    }.toMap

    Schema[A](
      schemaType = SchemaType.SCoproduct[A](
        subtypes = variants.map(_._2),
        discriminator = Some(SchemaType.SDiscriminator(FieldName("kind"), mapping))
      )(_ => None),
      name = Some(Schema.SName(name))
    )
  }
}
