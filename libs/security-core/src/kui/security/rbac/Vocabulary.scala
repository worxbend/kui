package kui.security.rbac

import java.util.Locale

import scala.annotation.{nowarn, tailrec}
import scala.util.matching.Regex

/** What a permission can be granted over.
  *
  * ADR-021 adopts Kafbat's resource list verbatim, because it is the vocabulary operators already write in
  * their configuration files and the one their existing `rbac.roles[]` blocks are expressed in. A KUI-shaped
  * renaming would buy nothing and would make every migration a translation.
  *
  * Two resources are KUI's own and have no Kafbat counterpart: [[Resource.Metrics]] and [[Resource.Alerts]]
  * stand behind screens Kafbat does not have. They are separate resources rather than actions folded onto an
  * existing one because a role that lets somebody read the dashboard's numbers should not have to hand them
  * the cluster's configuration to do it.
  *
  * The `wire` string is the configuration and JSON spelling. It is written out per case rather than derived
  * from the case name so that renaming a case — `ConsumerGroup` reads better in Scala than `CONSUMER` — can
  * never silently change what a deployment's configuration file means.
  */
enum Resource(val wire: String) {

  /** KUI's own dynamic configuration. Not scoped to a cluster. */
  case ApplicationConfig extends Resource("APPLICATIONCONFIG")

  /** One cluster's connection settings. Scoped to a cluster, but names no resource inside it. */
  case ClusterConfig extends Resource("CLUSTERCONFIG")

  /** A topic, named by its topic name. */
  case Topic extends Resource("TOPIC")

  /** A consumer group, named by its group id. Kafbat spells it `CONSUMER`. */
  case ConsumerGroup extends Resource("CONSUMER")

  /** A Schema Registry subject, named by the subject name. */
  case Schema extends Resource("SCHEMA")

  /** A Kafka Connect cluster, named by the connect cluster's name. */
  case Connect extends Resource("CONNECT")

  /** One connector inside a connect cluster, named `"<connect>/<connector>"`. */
  case Connector extends Resource("CONNECTOR")

  /** ksqlDB. Not named. */
  case Ksql extends Resource("KSQL")

  /** Kafka ACLs. Not named. */
  case Acl extends Resource("ACL")

  /** KUI's own audit trail. Not named. */
  case Audit extends Resource("AUDIT")

  /** Kafka client quotas. Not named. */
  case ClientQuotas extends Resource("CLIENT_QUOTAS")

  /** Broker and cluster measurements: throughput, latency, request handlers, record sizes. Not named.
    *
    * Unnamed because a measurement is not something an operator names in a role file. The cluster gate
    * already decides which clusters a person may look at, and a pattern over `throughput` would be a second,
    * weaker spelling of that same decision.
    */
  case Metrics extends Resource("METRICS")

  /** KUI's alert feed: the events it opens and the acknowledgements left on them. Not named.
    *
    * Unnamed for [[Resource.Audit]]'s reason. There is one feed per cluster, and an event's id is generated
    * rather than chosen, so a pattern written against one would match nothing an operator meant by it.
    */
  case Alerts extends Resource("ALERTS")

  /** Every action this resource has. `ALL` in a configuration file expands to exactly this set. */
  def allActions: Set[Action] = Resource.ActionsByResource.getOrElse(this, Set.empty)

  /** Whether an access to this resource names a particular one of them.
    *
    * A topic access names a topic; an audit access names nothing, because there is one audit trail. The
    * distinction was implicit until a configuration file had to be read against it: [[Permission.covers]]
    * already relies on it — a permission with no pattern matches only an unnamed access — so a `TOPIC`
    * permission with no `value` grants nothing at all. That is the correct evaluation and a terrible silence
    * at configuration time, which is why the loader now asks this question and refuses the file instead.
    */
  def isNamed: Boolean = this match {
    case Topic | ConsumerGroup | Schema | Connect | Connector => true
    case ApplicationConfig | ClusterConfig | Ksql | Acl | Audit | ClientQuotas | Metrics | Alerts => false
  }
}

object Resource {

  private val ByWire: Map[String, Resource] =
    values.iterator.map(resource => resource.wire -> resource).toMap

  private lazy val ActionsByResource: Map[Resource, Set[Action]] =
    Action.values.toList.groupBy(_.resource).view.mapValues(_.toSet).toMap

  /** Parses the configuration spelling, case-insensitively as Kafbat does. */
  def fromWire(raw: String): Option[Resource] =
    ByWire.get(raw.trim.toUpperCase(Locale.ROOT))

  given CanEqual[Resource, Resource] = CanEqual.derived
}

/** One thing that may be done to a resource.
  *
  * A single flat enum rather than one enum per resource. The per-resource shape reads well in isolation and
  * then forces every consumer — the evaluator, the JSON codec, the browser's gate — to match on thirteen
  * sealed families instead of one; the `resource` field carries the same information and lets an action be
  * stored in a plain `Set[Action]`.
  *
  * @param resource
  *   the resource this action belongs to. `Action.MessagesRead.resource` is `Topic`, and an action can never
  *   be requested against a resource it does not belong to.
  * @param wire
  *   the configuration and JSON spelling, written out for the reason [[Resource.wire]] is.
  * @param isAlter
  *   whether this action changes the cluster. It decides two things at once: whether a read-only cluster
  *   refuses the request (ADR-047), and whether the audit level `ALTER_ONLY` records it. The two Kafbat
  *   exceptions — running a topic analysis and registering a smart filter — are modelled here as *non*-alter
  *   actions rather than as exceptions written somewhere else, which is the whole reason this is a field.
  */
enum Action(val resource: Resource, val wire: String, val isAlter: Boolean) {

  case ApplicationConfigView extends Action(Resource.ApplicationConfig, "VIEW", false)
  case ApplicationConfigEdit extends Action(Resource.ApplicationConfig, "EDIT", true)

  case ClusterConfigView extends Action(Resource.ClusterConfig, "VIEW", false)
  case ClusterConfigEdit extends Action(Resource.ClusterConfig, "EDIT", true)

  case TopicView extends Action(Resource.Topic, "VIEW", false)
  case TopicCreate extends Action(Resource.Topic, "CREATE", true)
  case TopicEdit extends Action(Resource.Topic, "EDIT", true)
  case TopicDelete extends Action(Resource.Topic, "DELETE", true)
  case TopicMessagesRead extends Action(Resource.Topic, "MESSAGES_READ", false)
  case TopicMessagesProduce extends Action(Resource.Topic, "MESSAGES_PRODUCE", true)
  case TopicMessagesDelete extends Action(Resource.Topic, "MESSAGES_DELETE", true)

  /** Reading a topic analysis. Not an alter: it computes over records and writes nothing. */
  case TopicAnalysisView extends Action(Resource.Topic, "ANALYSIS_VIEW", false)

  /** Starting a topic analysis. Kafbat's read-only filter lets this through on a read-only cluster, and
    * ADR-021 keeps that by classifying it as a read rather than by carving an exception into the filter.
    */
  case TopicAnalysisRun extends Action(Resource.Topic, "ANALYSIS_RUN", false)

  case ConsumerGroupView extends Action(Resource.ConsumerGroup, "VIEW", false)
  case ConsumerGroupDelete extends Action(Resource.ConsumerGroup, "DELETE", true)
  case ConsumerGroupResetOffsets extends Action(Resource.ConsumerGroup, "RESET_OFFSETS", true)

  case SchemaView extends Action(Resource.Schema, "VIEW", false)
  case SchemaCreate extends Action(Resource.Schema, "CREATE", true)
  case SchemaEdit extends Action(Resource.Schema, "EDIT", true)
  case SchemaDelete extends Action(Resource.Schema, "DELETE", true)

  /** Changing the registry's *global* compatibility level. It implies nothing: it is not about any one
    * subject, so being allowed to change it says nothing about being allowed to read one.
    */
  case SchemaModifyGlobalCompatibility extends Action(Resource.Schema, "MODIFY_GLOBAL_COMPATIBILITY", true)

  case ConnectView extends Action(Resource.Connect, "VIEW", false)
  case ConnectCreate extends Action(Resource.Connect, "CREATE", true)
  case ConnectEdit extends Action(Resource.Connect, "EDIT", true)
  case ConnectDelete extends Action(Resource.Connect, "DELETE", true)

  /** Restarting, pausing or resuming. Kafbat accepts the alias `RESTART` for it. */
  case ConnectOperate extends Action(Resource.Connect, "OPERATE", true)
  case ConnectResetOffsets extends Action(Resource.Connect, "RESET_OFFSETS", true)

  case ConnectorView extends Action(Resource.Connector, "VIEW", false)
  case ConnectorCreate extends Action(Resource.Connector, "CREATE", true)
  case ConnectorEdit extends Action(Resource.Connector, "EDIT", true)
  case ConnectorDelete extends Action(Resource.Connector, "DELETE", true)
  case ConnectorOperate extends Action(Resource.Connector, "OPERATE", true)
  case ConnectorResetOffsets extends Action(Resource.Connector, "RESET_OFFSETS", true)

  /** Listing ksqlDB's streams, tables and queries. A read: `SHOW STREAMS` changes nothing.
    *
    * It exists because `EXECUTE` on its own made ksqlDB unreachable on a read-only cluster. The read-only
    * gate refuses an altering request before any resource is considered, so a resource whose only action
    * altered could not be *looked at* there — an operator saw an empty screen where the objects are.
    */
  case KsqlView extends Action(Resource.Ksql, "VIEW", false)

  /** Running a statement. Altering, because a ksqlDB statement creates and drops streams, tables and the
    * Kafka topics behind them.
    */
  case KsqlExecute extends Action(Resource.Ksql, "EXECUTE", true)

  case AclView extends Action(Resource.Acl, "VIEW", false)
  case AclEdit extends Action(Resource.Acl, "EDIT", true)

  case AuditView extends Action(Resource.Audit, "VIEW", false)

  case ClientQuotasView extends Action(Resource.ClientQuotas, "VIEW", false)
  case ClientQuotasEdit extends Action(Resource.ClientQuotas, "EDIT", true)

  case MetricsView extends Action(Resource.Metrics, "VIEW", false)

  case AlertsView extends Action(Resource.Alerts, "VIEW", false)

  /** Marking an alert acknowledged. Altering, so that an audit level of `ALTER_ONLY` records who silenced an
    * alert; a silenced alert nobody is named for is the one an incident review cannot reconstruct.
    *
    * `isAlter` answers the audit question and the read-only question with the same field, so this is also
    * refused on a read-only cluster even though an acknowledgement writes to KUI's store rather than to the
    * cluster. That is the stricter reading and it is the one taken here: it is the only alerts action that
    * writes at all, and a deployment that has declared a cluster untouchable is not the place to discover the
    * distinction. Splitting the field is the change to make if M8 finds an operator who has to acknowledge on
    * a read-only cluster.
    */
  case AlertsAcknowledge extends Action(Resource.Alerts, "ACKNOWLEDGE", true)

  /** The actions granting this one also grants, one step out.
    *
    * Kafbat calls these "dependants" and unnests them recursively when it loads a role. The rule behind the
    * table is that a write on a thing you cannot see is not a coherent grant: someone allowed to delete a
    * topic must be allowed to know it is there. [[Action.closure]] is what applies it transitively.
    *
    * Note what is *not* here: `Connector.*` does not imply the same-named `Connect.*`. That relationship is
    * real, but it is a relationship between two differently-*named* resources — `payments` the connect
    * cluster and `payments/sink` the connector — so it cannot be expressed as a set of actions carried on one
    * permission. It is modelled where it belongs, as [[ResourceAccess.fallback]], and
    * [[Action.onParentConnect]] is the mapping it uses.
    */
  def directlyImplies: Set[Action] = this match {
    case ApplicationConfigView => Set.empty
    case ApplicationConfigEdit => Set(ApplicationConfigView)

    case ClusterConfigView => Set.empty
    case ClusterConfigEdit => Set(ClusterConfigView)

    case TopicView => Set.empty
    case TopicAnalysisRun => Set(TopicAnalysisView, TopicView)
    case TopicCreate | TopicEdit | TopicDelete | TopicMessagesRead | TopicMessagesProduce |
        TopicMessagesDelete | TopicAnalysisView =>
      Set(TopicView)

    case ConsumerGroupView => Set.empty
    case ConsumerGroupDelete | ConsumerGroupResetOffsets => Set(ConsumerGroupView)

    case SchemaView => Set.empty
    case SchemaModifyGlobalCompatibility => Set.empty
    case SchemaCreate | SchemaEdit | SchemaDelete => Set(SchemaView)

    case ConnectView => Set.empty
    case ConnectCreate | ConnectEdit | ConnectDelete | ConnectOperate | ConnectResetOffsets =>
      Set(ConnectView)

    case ConnectorView => Set.empty
    case ConnectorCreate | ConnectorEdit | ConnectorDelete | ConnectorOperate | ConnectorResetOffsets =>
      Set(ConnectorView)

    case KsqlView => Set.empty
    case KsqlExecute => Set(KsqlView)

    case AclView => Set.empty
    case AclEdit => Set(AclView)

    case AuditView => Set.empty

    case ClientQuotasView => Set.empty
    case ClientQuotasEdit => Set(ClientQuotasView)

    case MetricsView => Set.empty

    case AlertsView => Set.empty
    case AlertsAcknowledge => Set(AlertsView)
  }

  /** The action on the *parent connect cluster* that this connector action falls back to.
    *
    * `None` for every action that is not a connector action. Kafbat's rule: someone granted `EDIT` on the
    * connect cluster `payments` may edit the connectors inside it without a second permission naming each
    * one.
    */
  def onParentConnect: Option[Action] = this match {
    case ConnectorView => Some(ConnectView)
    case ConnectorCreate => Some(ConnectCreate)
    case ConnectorEdit => Some(ConnectEdit)
    case ConnectorDelete => Some(ConnectDelete)
    case ConnectorOperate => Some(ConnectOperate)
    case ConnectorResetOffsets => Some(ConnectResetOffsets)
    case _ => None
  }
}

object Action {

  /** The alias Kafbat accepts in a configuration file for [[Action.ConnectOperate]]. */
  val ConnectRestartAlias: String = "RESTART"

  /** The literal a configuration file uses to mean "every action this resource has". */
  val AllWire: String = "ALL"

  given CanEqual[Action, Action] = CanEqual.derived

  private val ByResourceAndWire: Map[Resource, Map[String, Action]] =
    values.toList
      .groupBy(_.resource)
      .view
      .mapValues(_.iterator.map(action => action.wire -> action).toMap)
      .toMap

  /** Parses one action name against one resource, case-insensitively as Kafbat does.
    *
    * It is scoped to a resource because the names are not unique on their own: `VIEW` means thirteen
    * different things, and an action parsed without a resource would be a permission granted over the wrong
    * one.
    */
  def fromWire(resource: Resource, raw: String): Option[Action] = {
    val normalised = raw.trim.toUpperCase(Locale.ROOT)
    val aliased =
      if resource == Resource.Connect && normalised == ConnectRestartAlias then ConnectOperate.wire
      else normalised

    ByResourceAndWire.get(resource).flatMap(_.get(aliased))
  }

  /** Every action reachable from `actions` by following [[Action.directlyImplies]] to exhaustion.
    *
    * This runs once, when a policy is built, so that the evaluator on the hot path is a set membership test
    * rather than a graph walk — and so that the permission list the browser is handed over `/auth/me` is
    * already expanded and cannot be expanded differently there.
    *
    * It is a fixpoint rather than a single pass because the graph is two deep in one place already
    * (`ANALYSIS_RUN → ANALYSIS_VIEW → VIEW`), and a single pass would quietly drop the third step the day
    * somebody adds a fourth.
    */
  def closure(actions: Set[Action]): Set[Action] = {
    @annotation.tailrec
    def grow(current: Set[Action]): Set[Action] = {
      val next = current ++ current.flatMap(_.directlyImplies)
      if next.size == current.size then current else grow(next)
    }

    grow(actions)
  }
}

/** A resource-name pattern from a role's `value`, compiled once.
  *
  * Compiled once because a regular expression compiled per request is both slower and a place where a
  * malformed pattern surfaces at 3am instead of at start-up. A permission with no pattern matches only an
  * *unnamed* access — `ACL`, `AUDIT`, `KSQL` — which is Kafbat's rule and is why this is an `Option` on
  * [[Permission]] rather than a pattern that defaults to `.*`.
  *
  * The match is a full match, not a search: `orders` does not grant `orders-dlq`.
  */
final class ResourcePattern private (val raw: String, private val compiled: Regex) {

  def matches(name: String): Boolean =
    try compiled.matches(name)
    catch {
      case _: StackOverflowError => false
    }

  override def toString: String = s"ResourcePattern($raw)"

  /** Two patterns are the same pattern when they were written the same way. A compiled `Regex` has no useful
    * equality of its own, so the source text is what stands in for it.
    */
  // `equals` is handed an `Any` by `AnyRef`, and Scala 3 warns when an `Any` is the selector of a match:
  // a value that is not `Matchable` may be an opaque type whose runtime shape is not its static one. There
  // is nowhere else to do the narrowing, and the alternative the compiler leaves — `asInstanceOf` — is what
  // `DisableSyntax` forbids and what this code used to do. Suppressed once, here, with the same message
  // filter `TopicsRoutes` uses for the same reason.
  @nowarn("msg=unmatchable type Any")
  override def equals(other: Any): Boolean =
    other match {
      case that: ResourcePattern => that.raw == raw
      case _ => false
    }

  override def hashCode: Int = raw.hashCode
}

object ResourcePattern {

  given CanEqual[ResourcePattern, ResourcePattern] = CanEqual.derived

  /** The pattern that matches every name. Built here rather than through [[compile]] so that the one pattern
    * KUI itself depends on cannot be a runtime failure.
    */
  val Everything: ResourcePattern = new ResourcePattern(".*", ".*".r)

  /** Compiles a pattern, or says why it will not compile.
    *
    * The failure is a `String` rather than an exception because this is called while reading a configuration
    * file, and the caller's job is to collect every bad pattern and print them together — not to die on the
    * first one.
    */
  def compile(raw: String): Either[String, ResourcePattern] =
    try Right(new ResourcePattern(raw, new Regex(raw)))
    catch {
      case failure: IllegalArgumentException =>
        Left(s"'$raw' is not a valid regular expression: ${Option(failure.getMessage).getOrElse("")}")
    }

  /** Patterns whose shape can take exponential time on a non-matching input.
    *
    * A cheap syntactic check, not a decision procedure: it scans the pattern in a single linear pass for a
    * repetition quantifier (`*`, `+`, or `{m,n}` with upper bound > 1 / unbounded) applied to a group that
    * contains a variable repetition quantifier or overlapping alternation branches — `(a+)+`, `(a*)*`,
    * `((a+))+`, `(a+b?)+`, `(a{1,5})+`, `(a|a)*` — while respecting backslash escapes and `[...]` character
    * classes so literal characters like `(foo\+)+` or `([a-z+])+` do not false-positive. It returns warnings
    * rather than refusing the pattern, because the operator who wrote it is the only one who can say whether
    * it was deliberate, and because a false positive that refused start-up would be worse than the risk it
    * guards.
    */
  def backtrackingWarnings(raw: String): List[String] =
    if hasCatastrophicBacktracking(raw) then
      List(
        s"'$raw' nests one quantifier inside another, which can take exponential time to fail to match; " +
          "consider rewriting it, for example 'orders-.*' rather than '(orders-)+.*'"
      )
    else List.empty

  final private case class GroupFrame(
      hasRiskyInner: Boolean,
      branchStart: Int,
      completedBranches: List[String]
  )

  final private case class Quantifier(
      nextIndex: Int,
      isInnerRepetition: Boolean,
      isOuterRepetition: Boolean
  )

  private enum ScanStep {
    case Catastrophic
    case Continue(nextIndex: Int, stack: List[GroupFrame])
  }

  private def hasCatastrophicBacktracking(raw: String): Boolean = {
    val len = raw.length

    @tailrec
    def scan(index: Int, stack: List[GroupFrame]): Boolean =
      if index >= len then false
      else
        raw.charAt(index) match {
          case '\\' => scan(skipEscape(raw, index), stack)
          case '[' => scan(scanCharClass(raw, index + 1), stack)
          case '(' =>
            val bodyStart = skipGroupHeader(raw, index + 1)
            val frame = GroupFrame(hasRiskyInner = false, branchStart = bodyStart, completedBranches = Nil)
            scan(bodyStart, frame :: stack)
          case '|' =>
            scan(index + 1, onAlternation(raw, index, stack))
          case ')' =>
            onGroupClose(raw, index, stack) match {
              case ScanStep.Catastrophic => true
              case ScanStep.Continue(nextIndex, nextStack) => scan(nextIndex, nextStack)
            }
          case '*' | '+' | '?' | '{' =>
            val step = onQuantifier(raw, index, stack)
            scan(step.nextIndex, step.stack)
          case _ =>
            scan(index + 1, stack)
        }

    scan(0, Nil)
  }

  private def scanCharClass(raw: String, start: Int): Int = {
    val len = raw.length

    @tailrec
    def loop(index: Int, classStart: Int): Int =
      if index >= len then len
      else
        raw.charAt(index) match {
          case '\\' => loop(skipEscape(raw, index), classStart)
          case '^' if index == classStart => loop(index + 1, classStart + 1)
          case ']' if index > classStart => index + 1
          case _ => loop(index + 1, classStart)
        }

    loop(start, start)
  }

  private def onAlternation(raw: String, index: Int, stack: List[GroupFrame]): List[GroupFrame] =
    stack match {
      case top :: rest =>
        val branch = raw.substring(top.branchStart, index)
        val updated =
          top.copy(branchStart = index + 1, completedBranches = branch :: top.completedBranches)
        updated :: rest
      case Nil =>
        Nil
    }

  private def onGroupClose(raw: String, index: Int, stack: List[GroupFrame]): ScanStep =
    stack match {
      case Nil => ScanStep.Continue(index + 1, Nil)
      case top :: rest =>
        val branches =
          if top.completedBranches.isEmpty then Nil
          else raw.substring(top.branchStart, index) :: top.completedBranches
        val groupRisky = top.hasRiskyInner || hasOverlappingBranches(branches)
        parseQuantifier(raw, index + 1) match {
          case Some(q) if groupRisky && q.isOuterRepetition =>
            ScanStep.Catastrophic
          case Some(q) =>
            val updatedRest = if groupRisky || q.isInnerRepetition then markTopRisky(rest) else rest
            ScanStep.Continue(q.nextIndex, updatedRest)
          case None =>
            val updatedRest = if groupRisky then markTopRisky(rest) else rest
            ScanStep.Continue(index + 1, updatedRest)
        }
    }

  private def onQuantifier(raw: String, index: Int, stack: List[GroupFrame]): ScanStep.Continue =
    parseQuantifier(raw, index) match {
      case Some(q) =>
        val updatedStack = if q.isInnerRepetition then markTopRisky(stack) else stack
        ScanStep.Continue(q.nextIndex, updatedStack)
      case None =>
        ScanStep.Continue(index + 1, stack)
    }

  private def markTopRisky(stack: List[GroupFrame]): List[GroupFrame] =
    stack match {
      case top :: rest if !top.hasRiskyInner => top.copy(hasRiskyInner = true) :: rest
      case other => other
    }

  private def skipEscape(raw: String, backslashIndex: Int): Int = {
    val len = raw.length
    if backslashIndex + 1 >= len then len
    else if raw.charAt(backslashIndex + 1) == 'Q' then {
      val endQuote = raw.indexOf("\\E", backslashIndex + 2)
      if endQuote < 0 then len else endQuote + 2
    } else backslashIndex + 2
  }

  private def skipGroupHeader(raw: String, afterParen: Int): Int = {
    val len = raw.length
    if afterParen >= len || raw.charAt(afterParen) != '?' then afterParen
    else if afterParen + 1 >= len then afterParen
    else
      raw.charAt(afterParen + 1) match {
        case ':' | '=' | '!' | '>' => afterParen + 2
        case '<' =>
          if afterParen + 2 < len && (raw.charAt(afterParen + 2) == '=' || raw.charAt(afterParen + 2) == '!')
          then afterParen + 3
          else {
            @tailrec
            def findClose(i: Int): Int =
              if i >= len || raw.charAt(i) == ')' then afterParen
              else if raw.charAt(i) == '>' then i + 1
              else findClose(i + 1)
            findClose(afterParen + 2)
          }
        case _ =>
          @tailrec
          def findFlagColon(i: Int): Int =
            if i >= len then afterParen
            else
              raw.charAt(i) match {
                case ':' => i + 1
                case 'i' | 'd' | 'm' | 's' | 'u' | 'x' | 'U' | '-' => findFlagColon(i + 1)
                case _ => afterParen
              }
          findFlagColon(afterParen + 1)
      }
  }

  private def consumeQuantifierModifier(raw: String, index: Int): Int =
    if index < raw.length && (raw.charAt(index) == '?' || raw.charAt(index) == '+') then index + 1
    else index

  /** Parses a quantifier at `index`, classifying whether it repeats inside or outside a group. */
  private def parseQuantifier(raw: String, index: Int): Option[Quantifier] = {
    val len = raw.length
    if index >= len then None
    else
      raw.charAt(index) match {
        case '*' | '+' =>
          Some(
            Quantifier(
              nextIndex = consumeQuantifierModifier(raw, index + 1),
              isInnerRepetition = true,
              isOuterRepetition = true
            )
          )
        case '?' =>
          Some(
            Quantifier(
              nextIndex = consumeQuantifierModifier(raw, index + 1),
              isInnerRepetition = false,
              isOuterRepetition = false
            )
          )
        case '{' =>
          parseBraceQuantifier(raw, index + 1)
        case _ =>
          None
      }
  }

  private def isAsciiDigit(ch: Char): Boolean = ch >= '0' && ch <= '9'

  @tailrec
  private def parseCappedDigits(raw: String, index: Int, acc: Int): (Int, Int) =
    if index < raw.length && isAsciiDigit(raw.charAt(index)) then {
      val digit = raw.charAt(index) - '0'
      val next =
        if acc > (Int.MaxValue - digit) / 10 then Int.MaxValue
        else acc * 10 + digit
      parseCappedDigits(raw, index + 1, next)
    } else (index, acc)

  private def parseBraceQuantifier(raw: String, start: Int): Option[Quantifier] = {
    val len = raw.length
    if start >= len || !isAsciiDigit(raw.charAt(start)) then None
    else {
      val first = parseCappedDigits(raw, start, 0)
      val afterMin = first._1
      val min = first._2
      if afterMin >= len then None
      else
        raw.charAt(afterMin) match {
          case '}' =>
            Some(
              Quantifier(
                nextIndex = consumeQuantifierModifier(raw, afterMin + 1),
                isInnerRepetition = false,
                isOuterRepetition = min > 1
              )
            )
          case ',' =>
            val afterComma = afterMin + 1
            if afterComma >= len then None
            else if raw.charAt(afterComma) == '}' then
              Some(
                Quantifier(
                  nextIndex = consumeQuantifierModifier(raw, afterComma + 1),
                  isInnerRepetition = true,
                  isOuterRepetition = true
                )
              )
            else if isAsciiDigit(raw.charAt(afterComma)) then {
              val second = parseCappedDigits(raw, afterComma, 0)
              val afterMax = second._1
              val max = second._2
              if afterMax < len && raw.charAt(afterMax) == '}' && max >= min then
                Some(
                  Quantifier(
                    nextIndex = consumeQuantifierModifier(raw, afterMax + 1),
                    isInnerRepetition = max > 1 && max > min,
                    isOuterRepetition = max > 1
                  )
                )
              else None
            } else None
          case _ =>
            None
        }
    }
  }

  private def hasOverlappingBranches(branches: List[String]): Boolean =
    if branches.size < 2 then false
    else if branches.contains(".") then true
    else {
      val sorted = branches.sorted
      @tailrec
      def checkAdjacent(remaining: List[String]): Boolean =
        remaining match {
          case first :: second :: tail =>
            if first == second || (first.nonEmpty && second.startsWith(first)) then true
            else checkAdjacent(second :: tail)
          case _ => false
        }
      checkAdjacent(sorted)
    }
}
