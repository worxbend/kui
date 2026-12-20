package kui.config

import java.nio.file.Path

import cats.data.Validated
import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.config.store.{EncryptionKey, StoreError}
import kui.kernel.{PositiveInt, Secret}

/** Decodes `kui.store.*` (ADR-042).
  *
  * `kui.store.kafka.bootstrapServers` being present is the on/off switch for the Kafka store; absent means
  * the file adapter, and there is no third state. Everything else is a scalar with a default, plus
  * cross-field rules validated over the decoded fields so every problem accumulates at once.
  */
private[config] object StoreConfigSection {

  val keys: List[List[String]] = List(
    List("kui", "store", "topicPrefix"),
    List("kui", "store", "replicationFactor"),
    List("kui", "store", "minInSyncReplicas"),
    List("kui", "store", "maxFileBytes"),
    List("kui", "store", "replayTimeout"),
    List("kui", "store", "writeTimeout"),
    List("kui", "store", "dir"),
    List("kui", "store", "encryptionKey"),
    List("kui", "store", "encryptionKeys"),
    List("kui", "store", "encryptionKeyId"),
    List("kui", "store", "kafka", "bootstrapServers"),
    List("kui", "store", "kafka", "bootstrapServers", "*"),
    List("kui", "store", "kafka", "properties", "**")
  ) ++ ClusterSecurityConfig.keyPatterns("kui.store.kafka.security")

  def decode[F[_]: Async](layers: Layers, policy: UrlPolicy): F[Problems[StoreConfig]] = {
    val prefix = readPure(
      field(
        "kui.store.topicPrefix",
        s"a prefix matching ${StoreConfig.TopicPrefixPattern}",
        readTopicPrefix,
        StoreConfig.DefaultTopicPrefix
      ),
      layers
    )
    val replication = readPure(
      field(
        "kui.store.replicationFactor",
        "a whole number between 1 and 32767",
        readReplicationFactor,
        StoreConfig.DefaultReplicationFactor
      ),
      layers
    )
    val minIsr = readPure(
      field(
        "kui.store.minInSyncReplicas",
        "a positive whole number",
        readPositiveInt,
        StoreConfig.DefaultMinInSyncReplicas
      ),
      layers
    )
    val maxFile = readPure(
      field(
        "kui.store.maxFileBytes",
        s"a size between ${StoreConfig.MinFileBytes} and ${StoreConfig.MaxFileBytes} bytes",
        readBoundedLong(StoreConfig.MinFileBytes, StoreConfig.MaxFileBytes),
        StoreConfig.DefaultMaxFileBytes
      ),
      layers
    )
    val replay = readPure(
      field(
        "kui.store.replayTimeout",
        s"a duration between ${StoreConfig.MinReplayTimeout} and ${StoreConfig.MaxReplayTimeout}",
        readBoundedDuration(StoreConfig.MinReplayTimeout, StoreConfig.MaxReplayTimeout),
        StoreConfig.DefaultReplayTimeout
      ),
      layers
    )
    val write = readPure(
      field(
        "kui.store.writeTimeout",
        s"a duration between ${StoreConfig.MinWriteTimeout} and ${StoreConfig.MaxWriteTimeout}",
        readBoundedDuration(StoreConfig.MinWriteTimeout, StoreConfig.MaxWriteTimeout),
        StoreConfig.DefaultWriteTimeout
      ),
      layers
    )
    val dir = readOptionalPure(
      field("kui.store.dir", "a directory path", raw => readNonEmpty(raw).map(Path.of(_))),
      layers
    )
    val rules = checkStoreRules(layers, replication, minIsr)

    for {
      kafka <- decodeStoreKafka[F](layers, policy)
      encryption <- decodeStoreEncryption[F](layers)
    } yield (
      (prefix, replication, minIsr, maxFile, replay, write, dir, kafka, encryption).mapN(StoreConfig.apply),
      rules
    ).mapN((store, _) => store)
  }

  private def readTopicPrefix(raw: String): Either[String, String] =
    if raw.matches(StoreConfig.TopicPrefixPattern) then Right(raw)
    else Left(s"'$raw' does not match ${StoreConfig.TopicPrefixPattern}")

  private def readReplicationFactor(raw: String): Either[String, Short] =
    raw.toIntOption.toRight(s"'$raw' is not a whole number").flatMap { value =>
      if value >= 1 && value <= Short.MaxValue then Right(value.toShort)
      else Left(s"$value is outside 1..${Short.MaxValue}")
    }

  private def hasStoreKafkaConfig(layers: Layers): Boolean =
    layers.first("kui.store.kafka.bootstrapServers").isDefined ||
      ClusterSecurityConfig.keysUnder("kui.store.kafka.security").exists(layers.first(_).isDefined) ||
      layers.documents.exists(doc => Layers.leavesUnder(doc.json, "kui.store.kafka.properties").nonEmpty) ||
      layers.envNamesUnder("kui.store.kafka.properties").nonEmpty ||
      layers.cli.keySet.exists(_.startsWith("kui.store.kafka.properties."))

  /** The store cluster's connection, or `None` when no `kui.store.kafka.*` keys are configured. */
  private def decodeStoreKafka[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[Option[StoreKafkaConfig]]] = {
    val key = "kui.store.kafka.bootstrapServers"
    if !hasStoreKafkaConfig(layers) then Async[F].pure(none[StoreKafkaConfig].validNel)
    else {
      val servers = readPure(
        field(key, "a comma-separated list of host:port entries", readBootstrapServers),
        layers
      )
      for {
        properties <- resolvePropertiesUnder[F](layers, "kui.store.kafka.properties")
        security <- ClusterSecurityConfig
          .decode("kui.store.kafka.security", layers.first, policy)
          .traverse(draft => ClusterSecurityConfig.resolve[F](draft, layers.env, layers.first))
          .map(_.andThen(identity))
      } yield (servers, security, properties).mapN((s, sec, props) => Some(StoreKafkaConfig(s, sec, props)))
    }
  }

  /** `encryptionKey` is one key with the id `k1`; `encryptionKeys` is `id:base64,id:base64`. Setting both is
    * an error rather than a merge: the shorthand exists for the common case, not as an alias.
    */
  private def decodeStoreEncryption[F[_]: Async](
      layers: Layers
  ): F[Problems[Option[StoreEncryptionConfig]]] = {
    val single = layers.first("kui.store.encryptionKey")
    val many = layers.first("kui.store.encryptionKeys")
    val activeEntry = layers.first("kui.store.encryptionKeyId")
    val activeSource = activeEntry.map(_._1)

    (single, many) match {
      case (Some(_), Some((source, _))) =>
        Async[F].pure(
          ConfigProblem(
            "kui.store.encryptionKeys",
            "cannot be set together with kui.store.encryptionKey; use encryptionKey for one key and " +
              "encryptionKeys for a rotation",
            source
          ).invalidNel
        )

      case (Some((source, raw)), None) =>
        val id = activeEntry.map(_._2.trim).getOrElse(StoreConfig.DefaultKeyId)
        val idValid = id.matches(EncryptionKey.IdPattern)
        val idCheck: Problems[String] =
          if idValid then id.validNel
          else
            ConfigProblem(
              "kui.store.encryptionKeyId",
              s"the key id does not match ${EncryptionKey.IdPattern}",
              activeSource.getOrElse(source)
            ).invalidNel
        val materialCheck: F[Problems[Secret[String]]] =
          SecretRef.resolve[F](SecretRef.parse(raw), layers.env).map {
            case Left(problem) => ConfigProblem("kui.store.encryptionKey", problem, source).invalidNel
            case Right(secret) =>
              val checkId = if idValid then id else StoreConfig.DefaultKeyId
              EncryptionKey.fromBase64(checkId, secret.value) match {
                case Right(_) => secret.validNel
                case Left(StoreError.InvalidKeyMaterial(_, why)) =>
                  ConfigProblem("kui.store.encryptionKey", why, source).invalidNel
                case Left(other) =>
                  ConfigProblem("kui.store.encryptionKey", other.message, source).invalidNel
              }
          }
        materialCheck.map { resolvedSecret =>
          (resolvedSecret, idCheck).mapN((secret, validId) =>
            Some(StoreEncryptionConfig(Map(validId -> secret), validId))
          )
        }

      case (None, Some((source, raw))) =>
        val activeId = activeEntry.map(_._2.trim).filter(_.nonEmpty)
        parseKeyList(raw, source) match {
          case Validated.Invalid(problems) =>
            Async[F].pure(Validated.Invalid(problems))
          case Validated.Valid(keys) =>
            val checkedActive: Problems[String] = activeId match {
              case None =>
                ConfigProblem(
                  "kui.store.encryptionKeyId",
                  s"is required with kui.store.encryptionKeys; it names which of ${keys.keys.toList.sorted
                      .mkString(", ")} new writes use",
                  activeSource.getOrElse(ConfigSourceName.Default)
                ).invalidNel
              case Some(id) if keys.contains(id) => id.validNel
              case Some(id) =>
                ConfigProblem(
                  "kui.store.encryptionKeyId",
                  s"'$id' is not among the configured key ids (${keys.keys.toList.sorted.mkString(", ")})",
                  activeSource.getOrElse(source)
                ).invalidNel
            }
            resolveStoreKeyRefs[F](keys, "kui.store.encryptionKeys", source, layers.env).map { resolved =>
              (resolved, checkedActive).mapN((resolvedKeys, id) =>
                Some(StoreEncryptionConfig(resolvedKeys, id))
              )
            }
        }

      case (None, None) =>
        activeEntry match {
          case Some((source, _)) =>
            Async[F].pure(
              ConfigProblem(
                "kui.store.encryptionKeyId",
                "cannot be set without kui.store.encryptionKey or kui.store.encryptionKeys; " +
                  "configure an encryption key or remove kui.store.encryptionKeyId",
                source
              ).invalidNel
            )
          case None => Async[F].pure(none[StoreEncryptionConfig].validNel)
        }
    }
  }

  private def resolveStoreKeyRefs[F[_]: Async](
      refs: Map[String, SecretRef],
      key: String,
      source: ConfigSourceName,
      env: Map[String, String]
  ): F[Problems[Map[String, Secret[String]]]] =
    refs.toList
      .sortBy(_._1)
      .traverse { (id, ref) =>
        SecretRef.resolve[F](ref, env).map {
          case Left(problem) => ConfigProblem(key, problem, source).invalidNel
          case Right(secret) =>
            EncryptionKey.fromBase64(id, secret.value) match {
              case Right(_) => (id -> secret).validNel
              case Left(StoreError.InvalidKeyMaterial(_, why)) =>
                ConfigProblem(key, s"key '$id': $why", source).invalidNel
              case Left(other) =>
                ConfigProblem(key, other.message, source).invalidNel
            }
        }
      }
      .map(_.sequence.map(_.toMap))

  /** `id:base64,id:base64`. The material is never echoed, whatever went wrong. */
  private def parseKeyList(raw: String, source: ConfigSourceName): Problems[Map[String, SecretRef]] = {
    val entries = raw.split(',').toList.map(_.trim).filter(_.nonEmpty)
    val parsed = entries.map { entry =>
      val colon = entry.indexOf(':')
      if colon < 0 then ("", "")
      else (entry.substring(0, colon).trim, entry.substring(colon + 1).trim)
    }
    val malformed = parsed.exists((id, material) => id.isEmpty || material.isEmpty)
    if entries.isEmpty || malformed then
      ConfigProblem(
        "kui.store.encryptionKeys",
        "expected 'id:base64,id:base64'; one entry is missing its id or its material",
        source
      ).invalidNel
    else {
      val duplicates =
        parsed
          .groupBy(_._1)
          .collect { case (id, group) if group.sizeIs > 1 => id }
          .toList
          .sorted
      if duplicates.nonEmpty then
        ConfigProblem(
          "kui.store.encryptionKeys",
          s"contains duplicate key id(s): ${duplicates.mkString(", ")}; every key id must be unique",
          source
        ).invalidNel
      else parsed.map((id, material) => id -> SecretRef.parse(material)).toMap.validNel
    }
  }

  /** Cross-field rules evaluated over the already-decoded fields so unrelated errors never hide them. */
  private def checkStoreRules(
      layers: Layers,
      replication: Problems[Short],
      minIsr: Problems[PositiveInt]
  ): Problems[Unit] = {
    val isrRule = check2(replication, minIsr) { (factor, isr) =>
      if isr.value > factor.toInt then
        ConfigProblem(
          "kui.store.minInSyncReplicas",
          s"expected <= kui.store.replicationFactor ($factor), got ${isr.value}",
          sourceOf(layers, "kui.store.minInSyncReplicas")
        ).invalidNel
      else ().validNel
    }

    val keyRule =
      if hasStoreKafkaConfig(layers) &&
        layers.first("kui.store.encryptionKey").isEmpty &&
        layers.first("kui.store.encryptionKeys").isEmpty
      then
        ConfigProblem(
          "kui.store.encryptionKey",
          "a Kafka metadata store requires an encryption key; generate one with `openssl rand -base64 32` " +
            "and set KUI_STORE_ENCRYPTION_KEY (see docs/operations/metadata-store.md §4.2)",
          ConfigSourceName.Default
        ).invalidNel
      else ().validNel

    val envPropertiesRule = layers.envNamesUnder("kui.store.kafka.properties") match {
      case Nil => ().validNel
      case names =>
        ConfigProblem(
          "kui.store.kafka.properties",
          s"cannot be set from the environment (${names.mkString(", ")}); a Kafka property name contains " +
            "dots that the KUI_* mapping cannot round-trip, so raw properties are read from a YAML file " +
            "only. A secret inside properties still uses env:NAME, which travels through the environment " +
            "as a value rather than as a key",
          ConfigSourceName.Env
        ).invalidNel
    }

    (isrRule, keyRule, envPropertiesRule).mapN((_, _, _) => ())
  }
}
