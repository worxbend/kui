package kui.message.domain

import java.util.Objects
import java.util.regex.Pattern

import scala.annotation.tailrec
import scala.util.boundary
import scala.util.boundary.break
import scala.util.control.NonFatal

import kui.kernel.TopicName

/** Whether one decoded record is a hit for one track query (ET-001).
  *
  * ==Why this is in the domain and pure==
  *
  * Because it is the whole meaning of a track: everything else — which topics, which window, how many hits —
  * is bounding, and this is the question being asked. It runs once per record over a scan that may read a
  * million of them, so it takes a *prepared* matcher rather than re-reading the query each time: a regular
  * expression compiled per record is the difference between a scan that finishes and one that does not.
  *
  * ==What it deliberately is not==
  *
  * It is not the smart filter. Three operators over one field, and no expression language, because a screen
  * that offered both would be two filter languages side by side and a user would have to know which one this
  * box speaks. An arbitrary predicate belongs in ADR-017's CEL filter, and the two features say so to each
  * other.
  */
final class PreparedMatch private (matcher: TrackMatch, compiled: Option[Pattern]) {

  /** Whether this record is a hit.
    *
    * A record whose searched field is absent — a key-less record under a key search, a header the record does
    * not carry — is **not** a hit for a positive operator and **is** a hit for a negative one, which is what
    * "this record does not contain X" has to mean if it is to be usable for finding the messages that are
    * missing something.
    */
  def matches(record: DecodedRecord): Boolean =
    matchesWithin(record, PreparedMatch.MatchBudget.toNanos)

  /** Whether this record is a hit, bounding regex evaluation across all subjects of the record to a single
    * shared wall-clock budget of `maxDurationNanos`.
    *
    * For non-regex operators this behaves identically to [[matches]]. For [[MatchOperator.Regex]], a
    * non-positive budget returns `false` immediately without invoking the regex engine, and duplicate headers
    * share the single deadline rather than receiving a fresh budget each.
    */
  def matchesWithin(record: DecodedRecord, maxDurationNanos: Long): Boolean =
    matcher.source match {
      case MatchSource.Value => matchesPayload(record.value, maxDurationNanos)
      case MatchSource.Key => matchesPayload(record.key, maxDurationNanos)
      case MatchSource.Header(name) => matchesHeaders(name, record.headers, maxDurationNanos)
    }

  private def matchesPayload(payload: Decoded, maxDurationNanos: Long): Boolean =
    if payload.absent then
      matcher.operator match {
        case MatchOperator.NotContains | MatchOperator.NotEquals => true
        case MatchOperator.Contains | MatchOperator.Equals | MatchOperator.Regex => false
      }
    else {
      val text = payload.text
      matcher.operator match {
        case MatchOperator.Contains => text.contains(matcher.value)
        case MatchOperator.NotContains => !text.contains(matcher.value)
        case MatchOperator.Equals => text == matcher.value
        case MatchOperator.NotEquals => text != matcher.value
        // A pattern that failed to compile cannot happen here — `TrackQuery.of` refuses the request — and is
        // still answered rather than thrown, because a matcher that threw would fail a scan at its millionth
        // record with the first 999,999 already delivered.
        case MatchOperator.Regex =>
          if maxDurationNanos <= 0L then false
          else
            compiled.exists { pattern =>
              val clampedNanos = math.min(maxDurationNanos, PreparedMatch.MaxBudgetNanos)
              val deadline = System.nanoTime() + clampedNanos
              if System.nanoTime() - deadline > 0L || Thread.currentThread().isInterrupted then false
              else find(pattern, text, deadline)
            }
      }
    }

  private def matchesHeaders(
      name: String,
      headers: List[RenderedHeader],
      maxDurationNanos: Long
  ): Boolean =
    matcher.operator match {
      case MatchOperator.Contains => anyHeaderContains(name, headers, matcher.value)
      case MatchOperator.NotContains => !anyHeaderContains(name, headers, matcher.value)
      case MatchOperator.Equals => anyHeaderEquals(name, headers, matcher.value)
      case MatchOperator.NotEquals => !anyHeaderEquals(name, headers, matcher.value)
      // A pattern that failed to compile cannot happen here — `TrackQuery.of` refuses the request — and is
      // still answered rather than thrown, because a matcher that threw would fail a scan at its millionth
      // record with the first 999,999 already delivered.
      case MatchOperator.Regex =>
        if maxDurationNanos <= 0L || headers.isEmpty then false
        else
          compiled.exists { pattern =>
            val clampedNanos = math.min(maxDurationNanos, PreparedMatch.MaxBudgetNanos)
            val deadline = System.nanoTime() + clampedNanos
            findAnyHeader(pattern, name, headers, deadline)
          }
    }

  @tailrec
  private def anyHeaderContains(name: String, remaining: List[RenderedHeader], needle: String): Boolean =
    remaining match {
      case Nil => false
      case header :: tail =>
        if header.key == name && header.value.contains(needle) then true
        else anyHeaderContains(name, tail, needle)
    }

  @tailrec
  private def anyHeaderEquals(name: String, remaining: List[RenderedHeader], expected: String): Boolean =
    remaining match {
      case Nil => false
      case header :: tail =>
        if header.key == name && header.value == expected then true
        else anyHeaderEquals(name, tail, expected)
    }

  /** Evaluates `pattern` across every matching header of one record under a single shared `deadline`. */
  @tailrec
  private def findAnyHeader(
      pattern: Pattern,
      name: String,
      remaining: List[RenderedHeader],
      deadline: Long
  ): Boolean =
    remaining match {
      case Nil => false
      case header :: tail =>
        if header.key != name then findAnyHeader(pattern, name, tail, deadline)
        else if System.nanoTime() - deadline > 0L || Thread.currentThread().isInterrupted then false
        else if find(pattern, header.value, deadline) then true
        else findAnyHeader(pattern, name, tail, deadline)
    }

  /** Runs the match under a shared wall-clock deadline rather than trusting the pattern to terminate.
    *
    * `java.util.regex` has no built-in deadline, and a user-supplied pattern is free to be one that
    * catastrophically backtracks (`(a+)+$` and its relatives) — which turns one record into an
    * exponential-time hang and a 7-day, multi-topic scan into a stuck fiber. Wrapping the input in a
    * `CharSequence` that checks the clock on every character access catches that blow-up almost immediately,
    * because a pathological match reads the same characters an astronomical number of times, while a
    * well-behaved pattern never notices the check.
    *
    * The deadline cannot catch the other way a pattern fails, which is depth rather than time.
    * `java.util.regex` matches a repeated group by recursing once per repetition, so a pattern as ordinary as
    * `(a|b)*c` over a few thousand characters of record value throws `StackOverflowError` in well under a
    * millisecond. That error is why the handler below names one fatal error explicitly; see `recovered`.
    */
  private def find(pattern: Pattern, text: String, deadline: Long): Boolean =
    try
      boundary[Boolean] {
        pattern
          .matcher(
            new PreparedMatch.DeadlineGuardedInput(
              text = text,
              offset = 0,
              len = text.length,
              label = summon[boundary.Label[Boolean]],
              deadline = deadline
            )
          )
          .find()
      }
    catch { case failure if PreparedMatch.recovered(failure) => false }
}

object PreparedMatch {

  /** How long one record's regex match may run before it is abandoned as a hit-less record.
    *
    * Short enough that a scan of a million records paying it on every one of them stays a matter of seconds,
    * long enough that no pattern anyone would write on purpose ever brushes it — this exists for the pattern
    * nobody would write on purpose.
    */
  val MatchBudget: java.time.Duration = java.time.Duration.ofMillis(50)

  /** Upper clamp on `maxDurationNanos` so `System.nanoTime() + budget` stays within signed difference range.
    */
  private val MaxBudgetNanos: Long = Long.MaxValue / 2L

  /** What one record's match may throw and still be answered as a miss.
    *
    * Everything `NonFatal` admits, and `StackOverflowError`, which it does not. The pattern is the caller's,
    * taken from the request body, and a match deep enough to exhaust the stack is something any principal
    * allowed to read messages can ask for. Left to propagate it is worse than a failed track:
    * `StackOverflowError` is a `VirtualMachineError`, cats-effect treats it as fatal, and a fatal error on
    * any fiber shuts down every `IORuntime` in the process — this service, or every service in all-in-one.
    *
    * Recovering exactly this one is safe where recovering fatal errors in general is not. By the time the
    * handler runs the stack has unwound back to the frame of `find`, and what overflowed was a `Matcher`
    * created for this one record and reachable from nowhere else, so nothing it was in the middle of changing
    * outlives it. An `OutOfMemoryError`, an interrupt or a linkage failure carries no such guarantee and
    * still propagates.
    */
  private[domain] def recovered(failure: Throwable): Boolean =
    failure match {
      case NonFatal(_) => true
      case _: StackOverflowError => true
      case _ => false
    }

  /** A zero-copy `CharSequence` slice of `text` that raises once `deadline` has passed.
    *
    * `Matcher.find()` re-reads the sequence character by character with no hook of its own to interrupt, so
    * the deadline is enforced the only place available: every `charAt` and `subSequence`. Representing slices
    * by `(offset, len)` avoids copying substrings on every `subSequence` call while enforcing the exact same
    * shared deadline across the whole record.
    */
  final private[domain] class DeadlineGuardedInput(
      text: String,
      offset: Int,
      len: Int,
      label: boundary.Label[Boolean],
      deadline: Long
  ) extends CharSequence {

    private def checkDeadline(): Unit =
      if System.nanoTime() - deadline > 0L || Thread.currentThread().isInterrupted then
        break(false)(using label)

    def length(): Int = len

    def charAt(index: Int): Char = {
      checkDeadline()
      val checked = Objects.checkIndex(index, len)
      text.charAt(offset + checked)
    }

    def subSequence(start: Int, end: Int): CharSequence = {
      checkDeadline()
      val checkedStart = Objects.checkFromToIndex(start, end, len)
      new DeadlineGuardedInput(text, offset + checkedStart, end - checkedStart, label, deadline)
    }

    override def toString: String = text.substring(offset, offset + len)
  }

  /** Compiles the matcher once, for the whole scan.
    *
    * The pattern is known to be valid because `TrackQuery.of` compiled it when it validated the request; this
    * compiles it a second time rather than threading a `Pattern` through the query, because a domain value
    * that carried a mutable `java.util.regex.Matcher` factory would stop being comparable and serialisable
    * for the sake of one compile per request.
    */
  def of(matcher: TrackMatch): PreparedMatch =
    matcher.operator match {
      case MatchOperator.Regex =>
        val compiled =
          try Some(Pattern.compile(matcher.value))
          catch { case failure if recovered(failure) => None }

        new PreparedMatch(matcher, compiled)
      case _ => new PreparedMatch(matcher, None)
    }
}

/** One record a track found, with the topic it came from.
  *
  * The topic is on the hit rather than on the answer, because a track's whole purpose is that its results
  * come from several topics at once: "where did this order go" is answered by a list in time order, and
  * grouping by topic would throw that order away.
  */
final case class TrackHit(topic: TopicName, record: DecodedRecord)

object TrackHit {
  given CanEqual[TrackHit, TrackHit] = CanEqual.derived
}
