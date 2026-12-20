package kui.config

import java.nio.file.Path

import scala.concurrent.duration.FiniteDuration

import cats.data.Validated
import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.cluster.BootstrapServers
import kui.kernel.{PositiveInt, Secret}

/** Decodes `kui.store.*` (ADR-042).
  *
  * `kui.store.kafka.bootstrapServers` being present is the on/off switch for the Kafka store; absent means
  * the file adapter, and there is no third state. Everything else is a scalar with a default, plus the
  * cross-field rules checked directly against the layers so every problem accumulates at once.
  */
private[config] object StoreConfigSection {

  def decode[F[_]: Async](layers: Layers, policy: UrlPolicy): F[Problems[StoreConfig]] =
    for {
      prefix <- read[F, String](
        field(
          "kui.store.topicPrefix",
          s"a prefix matching ${StoreConfig.TopicPrefixPattern}",
          readTopicPrefix,
          StoreConfig.DefaultTopicPrefix
        ),
        layers
      )
      replication <- read[F, Short](
        field(
          "kui.store.replicationFactor",
          "a whole number between 1 and 32767",
          readReplicationFactor,
          StoreConfig.DefaultReplicationFactor
        ),
        layers
      )
      minIsr <- read[F, PositiveInt](
        field(
          "kui.store.minInSyncReplicas",
          "a positive whole number",
          readPositiveInt,
          StoreConfig.DefaultMinInSyncReplicas
        ),
        layers
      )
      maxFile <- read[F, Long](
        field(
          "kui.store.maxFileBytes",
          s"a size between ${StoreConfig.MinFileBytes} and ${StoreConfig.MaxFileBytes} bytes",
          readBoundedLong(StoreConfig.MinFileBytes, StoreConfig.MaxFileBytes),
          StoreConfig.DefaultMaxFileBytes
        ),
        layers
      )
      replay <- read[F, FiniteDuration](
        field(
          "kui.store.replayTimeout",
          s"a duration between ${StoreConfig.MinReplayTimeout} and ${StoreConfig.MaxReplayTimeout}",
          readBoundedDuration(StoreConfig.MinReplayTimeout, StoreConfig.MaxReplayTimeout),
          StoreConfig.DefaultReplayTimeout
        ),
        layers
      )
      write <- read[F, FiniteDuration](
        field(
          "kui.store.writeTimeout",
          s"a duration between ${StoreConfig.MinWriteTimeout} and ${StoreConfig.MaxWriteTimeout}",
          readBoundedDuration(StoreConfig.MinWriteTimeout, StoreConfig.MaxWriteTimeout),
          StoreConfig.DefaultWriteTimeout
        ),
        layers
      )
      dir <- readOptional[F, Path](
        field("kui.store.dir", "a directory path", raw => readNonEmpty(raw).map(Path.of(_))),
        layers
      )
      kafka <- decodeStoreKafka[F](layers, policy)
      encryption <- decodeStoreEncryption[F](layers)
      fields = (prefix, replication, minIsr, maxFile, replay, write, dir, kafka, encryption)
        .mapN(StoreConfig.apply)
    } yield (fields, checkStoreRules(layers)).mapN((store, _) => store)

  private def readTopicPrefix(raw: String): Either[String, String] =
    if raw.matches(StoreConfig.TopicPrefixPattern) then Right(raw)
    else Left(s"'$raw' does not match ${StoreConfig.TopicPrefixPattern}")

  private def readReplicationFactor(raw: String): Either[String, Short] =
    raw.toIntOption.toRight(s"'$raw' is not a whole number").flatMap { value =>
      if value >= 1 && value <= Short.MaxValue then Right(value.toShort)
      else Left(s"$value is outside 1..${Short.MaxValue}")
    }

  /** The store cluster's connection, or `None` when no bootstrap servers are configured. */
  private def decodeStoreKafka[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[Option[StoreKafkaConfig]]] = {
    val key = "kui.store.kafka.bootstrapServers"
    if layers.first(key).isEmpty then Async[F].pure(none[StoreKafkaConfig].validNel)
    else
      for {
        servers <- read[F, BootstrapServers](
          field(key, "a comma-separated list of host:port entries", readBootstrapServers),
          layers
        )
        security <- ClusterSecurityConfig
          .decode("kui.store.kafka.security", layers.first, policy)
          .traverse(draft => ClusterSecurityConfig.resolve[F](draft, layers.env, layers.first))
          .map(_.andThen(identity))
        properties = propertiesUnder(layers, "kui.store.kafka.properties")
      } yield (servers, security).mapN((s, sec) => Some(StoreKafkaConfig(s, sec, properties)))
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
    val activeId = activeEntry.map(_._2.trim).filter(_.nonEmpty)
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
        val id = activeId.getOrElse(StoreConfig.DefaultKeyId)
        resolveStoreKeyRefs[F](
          Map(id -> SecretRef.parse(raw)),
          "kui.store.encryptionKey",
          source,
          layers.env
        ).map(_.map(resolved => Some(StoreEncryptionConfig(resolved, id))))

      case (None, Some((source, raw))) =>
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
                  ConfigSourceName.Default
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

      case (None, None) => Async[F].pure(none[StoreEncryptionConfig].validNel)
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
          case Right(secret) => (id -> secret).validNel
          case Left(problem) => ConfigProblem(key, problem, source).invalidNel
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

  /** Cross-field rules evaluated directly over the layers so unrelated field errors never hide them. */
  private def checkStoreRules(layers: Layers): Problems[Unit] = {
    val replication = effectiveValue(
      layers,
      "kui.store.replicationFactor",
      readReplicationFactor,
      StoreConfig.DefaultReplicationFactor
    )
    val minIsr = effectiveValue(
      layers,
      "kui.store.minInSyncReplicas",
      readPositiveInt,
      StoreConfig.DefaultMinInSyncReplicas
    )

    val isrRule = (replication, minIsr) match {
      case (Some(factor), Some(isr)) if isr.value > factor.toInt =>
        ConfigProblem(
          "kui.store.minInSyncReplicas",
          s"expected <= kui.store.replicationFactor ($factor), got ${isr.value}",
          sourceOf(layers, "kui.store.minInSyncReplicas")
        ).invalidNel
      case _ => ().validNel
    }

    val keyRule =
      if layers.first("kui.store.kafka.bootstrapServers").isDefined &&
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
