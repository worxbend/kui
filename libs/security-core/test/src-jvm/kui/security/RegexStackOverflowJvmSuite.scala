package kui.security

import io.circe.Json
import munit.FunSuite

import kui.kernel.TopicName
import kui.kernel.serde.Target
import kui.security.masking.{KeepEnds, MaskingEngine, MaskingKind, MaskingRule}
import kui.security.rbac.ResourcePattern

/** JVM-specific regression proof that recursive alternation regexes genuinely overflow `java.util.regex` on
  * long non-matching inputs and that both RBAC (`ResourcePattern`) and masking (`MaskingEngine`) recover and
  * fail closed.
  */
final class RegexStackOverflowJvmSuite extends FunSuite {

  private val rawPattern = "(a|b)*c"
  private val longInput = "a" * 20000
  private val stars: MaskingKind = MaskingKind.Mask("*", KeepEnds.none)

  test("raw java.util.regex overflows the JVM stack on the fixture input") {
    // MUnit's `intercept` only catches `NonFatal`, which is the exact reason `ResourcePattern` and
    // `MaskingEngine` must catch `StackOverflowError` explicitly.
    val overflowed =
      try {
        val _ = rawPattern.r.matches(longInput)
        false
      } catch {
        case _: StackOverflowError => true
      }
    assert(overflowed, "expected raw java.util.regex to throw StackOverflowError on 20k input")
  }

  test("ResourcePattern.matches catches StackOverflowError and fails closed (false)") {
    val pattern = ResourcePattern.compile(rawPattern).fold(err => fail(err), identity)
    assertEquals(pattern.matches(longInput), false)
  }

  test("MaskingEngine catches StackOverflowError in fieldMatches and scopeMatches and fails closed (masks)") {
    val fieldRule = MaskingRule.onFieldPattern(stars, rawPattern.r)
    val topic = TopicName.unsafe("orders")
    val doc = Json.obj(longInput -> Json.fromString("secret"), "safe" -> Json.fromString("ok"))

    val maskedDoc = MaskingEngine.maskJson(List(fieldRule), topic, Target.Value, doc)
    assertEquals(maskedDoc.hcursor.get[String](longInput).toOption, Some("******"))
    assertEquals(maskedDoc.hcursor.get[String]("safe").toOption, Some("ok"))

    val maskedHeaders =
      MaskingEngine.maskHeaders(List(fieldRule), topic, Map(longInput -> "secret", "safe" -> "ok"))
    assertEquals(maskedHeaders, Map(longInput -> "******", "safe" -> "ok"))

    val scopedRule = MaskingRule(stars, None, None, None, Some(rawPattern.r))
    val longTopic = TopicName.unsafe(longInput)
    assertEquals(MaskingEngine.applies(List(scopedRule), longTopic, Target.Value), true)
    assertEquals(MaskingEngine.maskText(List(scopedRule), longTopic, Target.Value, "secret"), "******")
  }
}
