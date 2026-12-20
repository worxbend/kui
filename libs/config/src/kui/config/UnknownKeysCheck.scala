package kui.config

import cats.data.{NonEmptyList, Validated, ValidatedNel}
import cats.syntax.all.*
import io.circe.Json

/** Refuses any YAML key that maps to nothing in KUI's configuration schema.
  *
  * Silently ignoring `kui.server.prot: 8080` is the failure mode this exists to prevent: the process starts,
  * listens on the default port, and the operator spends an evening wondering why their setting did nothing.
  */
private[config] object UnknownKeysCheck {

  /** Path patterns that a key may match, assembled from each section decoder's own `keys` declaration so
    * schema ownership lives beside the decoder that reads it. `*` matches any single segment; `**` allows
    * anything below it, which is how free Kafka client property maps are accepted without listing every Kafka
    * property name.
    */
  private[config] val Known: List[List[String]] =
    KuiConfigSource.keys ++
      StoreConfigSection.keys ++
      TopicsAndAlertsConfigSection.keys ++
      ProfileClientConfigSection.keys ++
      MetricsConfigSection.keys ++
      ClusterConfigSection.keys ++
      AuthConfigSection.keys ++
      RbacConfigSection.keys

  def check(documents: List[ConfigLayers.Document]): ValidatedNel[ConfigProblem, Unit] =
    documents.flatMap(unknownIn) match {
      case Nil => ().validNel
      case first :: rest => Validated.Invalid(NonEmptyList(first, rest))
    }

  private def unknownIn(document: ConfigLayers.Document): List[ConfigProblem] =
    leaves(document.json, Nil)
      .filterNot(isKnown)
      .map(leaf =>
        ConfigProblem(
          leaf.path.mkString("."),
          "is not a KUI configuration key",
          ConfigSourceName.File(document.path)
        )
      )

  /** A leaf of the document: the path it sits at, and whether what sits there is an empty container. */
  final private case class Leaf(path: List[String], isEmptyContainer: Boolean)

  private def isKnown(leaf: Leaf): Boolean =
    if leaf.isEmptyContainer then
      Known.exists(pattern => matches(pattern, leaf.path) || isPrefixOf(pattern, leaf.path))
    else Known.exists(matches(_, leaf.path))

  /** Every path from the document root down to a scalar or to an empty container. */
  private def leaves(json: Json, path: List[String]): List[Leaf] =
    json.asObject match {
      case Some(obj) if obj.nonEmpty =>
        obj.toList.flatMap { case (name, child) => leaves(child, path :+ name) }
      case _ =>
        json.asArray match {
          case Some(items) if items.nonEmpty =>
            items.toList.zipWithIndex.flatMap { case (child, index) =>
              leaves(child, path :+ index.toString)
            }
          case _ =>
            val isContainer = json.isObject || json.isArray
            List(Leaf(path, isContainer))
        }
    }

  private def isPrefixOf(pattern: List[String], path: List[String]): Boolean =
    (pattern, path) match {
      case ("**" :: _, _) => true
      case (Nil, _) => false
      case (_, Nil) => true
      case (patternHead :: patternTail, pathHead :: pathTail) =>
        (patternHead == "*" || patternHead == pathHead) && isPrefixOf(patternTail, pathTail)
    }

  private def matches(pattern: List[String], path: List[String]): Boolean =
    (pattern, path) match {
      case ("**" :: _, _) => true
      case (Nil, Nil) => true
      case (Nil, _) | (_, Nil) => false
      case (patternHead :: patternTail, pathHead :: pathTail) =>
        val segmentMatches = patternHead == "*" || patternHead == pathHead
        segmentMatches && matches(patternTail, pathTail)
    }
}
