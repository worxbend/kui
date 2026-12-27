package kui.serde

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.metrics.data.MetricData
import org.typelevel.otel4s.metrics.KuiTestFailingCounterMeter
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit

import kui.kernel.TopicName
import kui.observability.{BoundedMetricLabels, MetricNames}
import kui.testkit.KuiIOSuite

/** Behavioral coverage of [[SerdeMetrics.otel4s]] and [[SerdeMetrics.noop]]. */
final class SerdeMetricsSuite extends KuiIOSuite {

  private val SerdeKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Serde)
  private val TargetKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Target)
  private val TopicKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Topic)
  private val ReasonKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Reason)

  private val topicOrders: TopicName = TopicName.unsafe("orders")
  private val topicEvents: TopicName = TopicName.unsafe("events")

  private def longSumPoints(metrics: List[MetricData], name: String) =
    metrics
      .filter(_.getName == name)
      .flatMap(_.getLongSumData.getPoints.asScala.toList)

  test("otel4s records deserializeFailed counter with serde, target, and topic attributes") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.serde")
        metrics <- SerdeMetrics.otel4s[IO](meter)
        _ <- metrics.deserializeFailed(SerdeName.Json, Target.Value, topicOrders)
        _ <- metrics.deserializeFailed(SerdeName.Json, Target.Value, topicOrders)
        _ <- metrics.deserializeFailed(SerdeName.String, Target.Key, topicEvents)
        collected <- testkit.collectMetrics
      } yield {
        val counts = longSumPoints(collected, MetricNames.SerdeDeserializeFailures).map { point =>
          val attrs = point.getAttributes
          (attrs.get(SerdeKey), attrs.get(TargetKey), attrs.get(TopicKey)) -> point.getValue
        }.toMap

        assertEquals(
          counts,
          Map(
            (SerdeName.Json.value, Target.Value.label, topicOrders.value) -> 2L,
            (SerdeName.String.value, Target.Key.label, topicEvents.value) -> 1L
          )
        )
      }
    }
  }

  test("otel4s records autodetected counter with serde attribute") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.serde")
        metrics <- SerdeMetrics.otel4s[IO](meter)
        _ <- metrics.autodetected(SerdeName.Json)
        _ <- metrics.autodetected(SerdeName.Json)
        _ <- metrics.autodetected(SerdeName.Uuid)
        collected <- testkit.collectMetrics
      } yield {
        val counts = longSumPoints(collected, MetricNames.SerdeAutodetected).map { point =>
          point.getAttributes.get(SerdeKey) -> point.getValue
        }.toMap

        assertEquals(
          counts,
          Map(
            SerdeName.Json.value -> 2L,
            SerdeName.Uuid.value -> 1L
          )
        )
      }
    }
  }

  test(
    "otel4s records serializeFailed counter for every SerializeFailureReason with serde, topic, and reason attributes"
  ) {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.serde")
        metrics <- SerdeMetrics.otel4s[IO](meter)
        _ <- metrics.serializeFailed(SerdeName.SchemaRegistry, topicOrders, SerializeFailureReason.Validation)
        _ <- metrics.serializeFailed(SerdeName.SchemaRegistry, topicOrders, SerializeFailureReason.Registry)
        _ <- metrics.serializeFailed(SerdeName.SchemaRegistry, topicOrders, SerializeFailureReason.Registry)
        _ <- metrics.serializeFailed(SerdeName.Json, topicEvents, SerializeFailureReason.Encode)
        collected <- testkit.collectMetrics
      } yield {
        val counts = longSumPoints(collected, MetricNames.SerdeSerializeFailures).map { point =>
          val attrs = point.getAttributes
          (attrs.get(SerdeKey), attrs.get(TopicKey), attrs.get(ReasonKey)) -> point.getValue
        }.toMap

        assertEquals(
          counts,
          Map(
            (SerdeName.SchemaRegistry.value, topicOrders.value, "validation") -> 1L,
            (SerdeName.SchemaRegistry.value, topicOrders.value, "registry") -> 2L,
            (SerdeName.Json.value, topicEvents.value, "encode") -> 1L
          )
        )
      }
    }
  }

  test("noop executes every counter hook cleanly") {
    val noop = SerdeMetrics.noop[IO]
    for {
      _ <- noop.deserializeFailed(SerdeName.Json, Target.Value, topicOrders)
      _ <- noop.autodetected(SerdeName.String)
      _ <- noop.serializeFailed(SerdeName.Json, topicOrders, SerializeFailureReason.Validation)
    } yield ()
  }

  test("otel4s isolates failing and synchronously throwing counters on every hook") {
    val raisedMeter = KuiTestFailingCounterMeter(IO.raiseError(new IllegalStateException("counter raised")))
    val throwingMeter = KuiTestFailingCounterMeter(throw new IllegalStateException("counter threw"))

    for {
      raised <- SerdeMetrics.otel4s[IO](raisedMeter)
      thrown <- SerdeMetrics.otel4s[IO](throwingMeter)
      _ <- raised.deserializeFailed(SerdeName.Json, Target.Value, topicOrders)
      _ <- raised.autodetected(SerdeName.String)
      _ <- raised.serializeFailed(SerdeName.Json, topicOrders, SerializeFailureReason.Encode)
      _ <- thrown.deserializeFailed(SerdeName.Json, Target.Value, topicOrders)
      _ <- thrown.autodetected(SerdeName.String)
      _ <- thrown.serializeFailed(SerdeName.Json, topicOrders, SerializeFailureReason.Registry)
    } yield ()
  }

  test("otel4s bounds distinct topic labels on serde failure counters to prevent cardinality DoS (SEC-04)") {
    val totalTopics = BoundedMetricLabels.DefaultMaxTopics + 50
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.serde")
        metrics <- SerdeMetrics.otel4s[IO](meter)
        _ <- (0 until totalTopics).toList.foldLeft(IO.unit) { (acc, idx) =>
          acc *> metrics.deserializeFailed(SerdeName.Json, Target.Value, TopicName.unsafe(s"t-$idx"))
        }
        collected <- testkit.collectMetrics
      } yield {
        val points = longSumPoints(collected, MetricNames.SerdeDeserializeFailures)
        val distinctTopics = points.map(_.getAttributes.get(TopicKey)).toSet
        assertEquals(distinctTopics.size, BoundedMetricLabels.DefaultMaxTopics + 1)
        assert(distinctTopics.contains(BoundedMetricLabels.OverflowLabel))
      }
    }
  }
}
