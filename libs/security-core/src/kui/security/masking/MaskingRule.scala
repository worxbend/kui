package kui.security.masking

import scala.annotation.nowarn
import scala.util.hashing.MurmurHash3
import scala.util.matching.Regex

import cats.data.NonEmptyList

import kui.security.RegexBacktracking

/** How much of a value survives masking: this many characters at the front and this many at the back.
  *
  * Kouncil offers `FIRST_5` and `LAST_5` as two fixed policies; this is the same idea with the numbers made
  * parameters, because the useful case — a card number showing its last four digits — is neither of theirs.
  * `KeepEnds(0, 4)` on `4111111111111111` gives `************1111`.
  *
  * **Two ends that together leave nothing masked mask the whole value**, rather than returning it. `4242`
  * under `KeepEnds(0, 4)` is `****`, not `4242`, and `KeepEnds(20, 20)` on a sixteen-digit card number is
  * sixteen asterisks. These numbers are a bound on what a mask may *reveal*, so the arithmetic running out
  * has to fail towards hiding; `MaskingEngine.maskKeepingEnds` argues it at the branch, and until wave 10
  * that branch handed the value back in full.
  */
final case class KeepEnds(prefix: Int, suffix: Int)

object KeepEnds {

  /** Nothing survives. The default, because a masking rule that keeps something by default keeps something
    * its author did not think about.
    */
  val none: KeepEnds = KeepEnds(0, 0)

  given CanEqual[KeepEnds, KeepEnds] = CanEqual.derived
}

/** What masking does to a matched field.
  *
  * | Kind      | On a matched field                                                                                                               | Notes                                                                                                       |
  * |:----------|:---------------------------------------------------------------------------------------------------------------------------------|:------------------------------------------------------------------------------------------------------------|
  * | `Remove`  | the key is deleted from the object                                                                                               | in an array, the element is removed                                                                         |
  * | `Mask`    | every character replaced, cycling through `replacementChars`, except `keep.prefix` leading and `keep.suffix` trailing characters | **the result is never longer than the input**, and a `keep` that would leave nothing masked masks all of it |
  * | `Replace` | the value becomes the literal `replacement`                                                                                      | the type becomes string                                                                                     |
  */
enum MaskingKind {
  case Remove
  case Mask(replacementChars: String, keep: KeepEnds)
  case Replace(replacement: String)

  private[masking] lazy val replacementCycle: Vector[String] = this match {
    case Mask(chars, _) => MaskingEngine.computeReplacementCycle(chars)
    case Remove | Replace(_) => Vector.empty
  }
}

object MaskingKind {
  given CanEqual[MaskingKind, MaskingKind] = CanEqual.derived
}

/** One masking policy: what to do, and to which fields of which topics.
  *
  * ## Scoping
  *
  * `fields` and `fieldsNamePattern` are **exclusive**: a rule names the fields it applies to, or it names a
  * pattern they match, and a rule that did both would have two answers to the same question. A rule with
  * neither applies to the **whole value**, which is the "this entire topic is sensitive" case and is the
  * reason neither is required.
  *
  * `topicKeysPattern` and `topicValuesPattern` decide which topics and which half of a record. A rule with
  * neither applies everywhere, which is a blunt instrument and occasionally the right one.
  *
  * ## Two things this deliberately does not do
  *
  * **Masking is never applied on produce.** ADR-023 says so and MSG-022's suite asserts it. Masking a value
  * on the way in would write the mask into the topic, and the original — the thing the mask exists to protect
  * — would be gone. A user who can see a masked field and then produces the record back would silently
  * destroy data.
  *
  * **Masking is not access control.** It hides a field from every reader equally; it does not know who is
  * reading. Per-group policies are DM-002 in M6, and adding the field now would ship an access control
  * nothing enforces, which is worse than not having one.
  *
  * ## What it protects, exactly, and where the protection stops
  *
  * A **`Mask`** never returns a value *longer* than the value it replaced, and `Remove` returns no value at
  * all. That is a rule about a side channel: a mask that padded a four-digit field out to sixteen characters
  * would announce that the field was not a card number, and a reader counting characters would learn
  * something the mask was there to hide.
  *
  * **`Replace` is outside that rule and cannot be inside it.** `replacement` is a literal the operator wrote,
  * and `MaskingEngine.maskLeaf` emits it verbatim with no length bound, so `"<redacted by policy>"` over a
  * four-character field returns twenty-two characters. Truncating it to fit would make the one kind whose
  * whole purpose is to say *why* a field is gone unreadable at exactly the moment it is read. The kind table
  * above scopes the sentence to the `Mask` row for this reason; `docs/operations/masking.md` published it
  * unscoped, with a security rationale attached, until wave 11, and this paragraph is what stops the two
  * files from disagreeing again.
  */
final case class MaskingRule(
    kind: MaskingKind,
    fields: Option[NonEmptyList[String]],
    fieldsNamePattern: Option[Regex],
    topicKeysPattern: Option[Regex],
    topicValuesPattern: Option[Regex]
) {
  private[masking] lazy val fieldSet: Option[Set[String]] =
    fields.map(_.toList.toSet)

  @nowarn("msg=unmatchable type Any")
  override def equals(other: Any): Boolean =
    other match {
      case that: MaskingRule =>
        (this eq that) || (
          kind == that.kind &&
            fields == that.fields &&
            MaskingRule.sameRegexOption(fieldsNamePattern, that.fieldsNamePattern) &&
            MaskingRule.sameRegexOption(topicKeysPattern, that.topicKeysPattern) &&
            MaskingRule.sameRegexOption(topicValuesPattern, that.topicValuesPattern)
        )
      case _ => false
    }

  override def hashCode: Int = {
    val h0 = MurmurHash3.mix(MurmurHash3.productSeed, kind.hashCode)
    val h1 = MurmurHash3.mix(h0, fields.hashCode)
    val h2 = MurmurHash3.mix(h1, MaskingRule.regexOptionHash(fieldsNamePattern))
    val h3 = MurmurHash3.mix(h2, MaskingRule.regexOptionHash(topicKeysPattern))
    val h4 = MurmurHash3.mix(h3, MaskingRule.regexOptionHash(topicValuesPattern))
    MurmurHash3.finalizeHash(h4, 5)
  }
}

object MaskingRule {

  /** The whole value of every topic, masked. The starting point a scope is narrowed from. */
  def everything(kind: MaskingKind): MaskingRule =
    MaskingRule(kind, None, None, None, None)

  /** Named fields, at any depth, on every topic's value. */
  def onFields(kind: MaskingKind, first: String, rest: String*): MaskingRule =
    MaskingRule(kind, Some(NonEmptyList.of(first, rest*)), None, None, None)

  /** Fields whose names match `pattern`, at any depth, on every topic's value. */
  def onFieldPattern(kind: MaskingKind, pattern: Regex): MaskingRule =
    MaskingRule(kind, None, Some(pattern), None, None)

  /** Diagnostic warnings for any masking rule regex (`fieldsNamePattern`, `topicKeysPattern`, or
    * `topicValuesPattern`) whose structure can trigger catastrophic ReDoS backtracking.
    *
    * Names only the rule index and configuration property — never the regex text itself — so startup logs
    * preserve the redaction discipline of `MaskingConfig.toString` and never publish which field or topic
    * patterns a cluster hides.
    */
  def patternWarnings(rules: List[MaskingRule]): List[String] =
    rules.zipWithIndex.flatMap { case (rule, index) =>
      val candidates: List[(String, Option[Regex])] = List(
        "fieldsNamePattern" -> rule.fieldsNamePattern,
        "topicKeysPattern" -> rule.topicKeysPattern,
        "topicValuesPattern" -> rule.topicValuesPattern
      )
      candidates.flatMap { case (fieldName, regexOpt) =>
        regexOpt.toList.flatMap { regex =>
          if RegexBacktracking.hasCatastrophicBacktracking(regex.pattern.pattern) then
            List(
              s"masking[$index].$fieldName nests one quantifier inside another, which can take " +
                "exponential time to fail to match; consider rewriting it without nested repetition"
            )
          else Nil
        }
      }
    }

  given CanEqual[MaskingRule, MaskingRule] = CanEqual.derived

  private def sameRegexOption(left: Option[Regex], right: Option[Regex]): Boolean =
    (left, right) match {
      case (None, None) => true
      case (Some(l), Some(r)) =>
        l.pattern.pattern == r.pattern.pattern && l.pattern.flags == r.pattern.flags
      case _ => false
    }

  private def regexOptionHash(opt: Option[Regex]): Int =
    opt match {
      case None => None.hashCode
      case Some(r) =>
        val h0 = MurmurHash3.mix(MurmurHash3.productSeed, r.pattern.pattern.hashCode)
        val h1 = MurmurHash3.mix(h0, r.pattern.flags)
        MurmurHash3.finalizeHash(h1, 2)
    }
}
