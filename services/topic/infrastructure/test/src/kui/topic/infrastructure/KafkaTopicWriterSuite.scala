package kui.topic.infrastructure

import java.util.concurrent.{ExecutionException, TimeoutException as JTimeoutException}

import munit.FunSuite
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.{
  ClusterAuthorizationException,
  GroupAuthorizationException,
  IllegalSaslStateException,
  InvalidConfigurationException,
  InvalidPartitionsException,
  InvalidReplicaAssignmentException,
  InvalidReplicationFactorException,
  InvalidRequestException,
  InvalidTopicException,
  NetworkException,
  PolicyViolationException,
  ReassignmentInProgressException,
  SaslAuthenticationException,
  SslAuthenticationException,
  TimeoutException,
  TopicAuthorizationException,
  TopicDeletionDisabledException,
  TopicExistsException,
  TransactionalIdAuthorizationException,
  UnknownTopicIdException,
  UnknownTopicOrPartitionException,
  UnsupportedSaslMechanismException,
  UnsupportedVersionException
}

import kui.kafka.KafkaClientConfigurationFailure
import kui.kernel.TopicName
import kui.kernel.error.InfrastructureError
import kui.topic.domain as dom

/** How a refused write is told apart from an unreachable cluster, and what KUI is allowed to say about it.
  *
  * `KafkaTopicWriter` shipped with no suite of its own: every rule in `writeError` was reachable only through
  * a route that asserts a status code. Three mutations were applied one at a time against
  * `./mill services.topic.__.test`, each leaving it at 298/298 green — making the
  * `UnsupportedVersionException` arm unreachable, appending the exception's own message to a refusal, and
  * turning a configuration `DELETE` into a `SET`. The first two are closed here; the third needs an admin
  * client this module has no stub for and is reported rather than pretended.
  */
final class KafkaTopicWriterSuite extends FunSuite {

  private val ordersName: TopicName = TopicName.unsafe("orders.v1")
  private val orders: Option[TopicName] = Some(ordersName)
  private val secretMarker: String = "kafka-1.internal:9093 User:CN=svc-kui"

  test("brokers too old for a call are said to be too old, and not blamed on the request") {
    /*
     * The ordering rule the file's own comment argues for, and the reason it is fragile: Kafka's
     * `UnsupportedVersionException` is a *subclass* of `InvalidRequestException`, so a later editor
     * grouping the two -- or moving the parent's arm above the child's -- changes the answer with nothing
     * to see in the diff. An operator whose brokers are too old for `incrementalAlterConfigs` would then
     * be told to fix a configuration entry that is perfectly valid.
     */
    val old = KafkaTopicWriter.writeError(new UnsupportedVersionException("too old"), orders)
    val refused = KafkaTopicWriter.writeError(new InvalidRequestException("bad key"), orders)
    val invalidConfig = KafkaTopicWriter.writeError(new InvalidConfigurationException("bad value"), orders)

    old match {
      case dom.TopicError.Unreachable(detail, retryable) =>
        assertEquals(detail, "this cluster's brokers are too old for this operation")
        // Not retryable: brokers do not get newer while a dialog is open, and a Try-again button here
        // would be a button that cannot work.
        assertEquals(retryable, false)
      case other => fail(s"an unsupported version must be Unreachable, not $other")
    }

    // The parent class, and the sibling that shares its arm: both are refusals of the request, which is
    // the answer the child must not be given.
    assert(
      refused.isInstanceOf[dom.TopicError.Rejected],
      s"an invalid request must be Rejected, not $refused"
    )
    assert(
      invalidConfig.isInstanceOf[dom.TopicError.Rejected],
      s"an invalid configuration must be Rejected, not $invalidConfig"
    )
    assertNotEquals(old.message, refused.message)
  }

  test("a refusal is said in KUI's own words, never in the broker exception's") {
    /*
     * The rule the class comment states: "a Kafka exception's message routinely carries the bootstrap
     * string and, on some SASL paths, the principal". Appending `getMessage` to the forbidden arm left the
     * suite green, and this is the one seam where a mutation of that kind reaches a screen: `TopicError`
     * is rendered into the error envelope a browser is shown.
     */
    val leaky =
      new TopicAuthorizationException("not authorized for kafka-1.internal:9093 as User:CN=svc-kui")
    val error = KafkaTopicWriter.writeError(leaky, orders)

    assertEquals(error, dom.TopicError.Forbidden("TopicAuthorization"))
    assert(!error.message.contains("kafka-1.internal"), s"the bootstrap address reached the wire: $error")
    assert(!error.message.contains("User:CN=svc-kui"), s"the principal reached the wire: $error")
  }

  test("a timed-out mutation says it may still have been applied, and is retryable") {
    // The other half of the same vocabulary: this one is genuinely about the cluster rather than about the
    // request, and `deleteTopics` can be accepted by the controller and still time out on the way back.
    KafkaTopicWriter.writeError(new TimeoutException("no answer"), orders) match {
      case dom.TopicError.Unreachable(detail, retryable) =>
        assertEquals(detail, "the cluster did not answer in time; the change may still have been applied")
        assertEquals(retryable, true)
      case other => fail(s"a timeout must be a retryable Unreachable, not $other")
    }

    KafkaTopicWriter.writeError(new JTimeoutException("future timed out"), orders) match {
      case dom.TopicError.Unreachable(detail, retryable) =>
        assertEquals(detail, "the cluster did not answer in time; the change may still have been applied")
        assertEquals(retryable, true)
      case other => fail(s"a java TimeoutException must be a retryable Unreachable, not $other")
    }
  }

  test("permanent auth and config failures are non-retryable Unreachable and never leak raw text") {
    val sasl = KafkaTopicWriter.writeError(
      new SaslAuthenticationException("bad credentials for User:CN=svc-kui"),
      orders
    )
    val ssl = KafkaTopicWriter.writeError(
      new SslAuthenticationException("invalid keystore secret"),
      orders
    )
    val config = KafkaTopicWriter.writeError(
      new ConfigException("invalid bootstrap secret.internal:9092"),
      orders
    )
    val clientConfig = KafkaTopicWriter.writeError(
      KafkaClientConfigurationFailure(InfrastructureError.AuthFailed("kafka")),
      orders
    )
    val unsupportedSasl = KafkaTopicWriter.writeError(
      new UnsupportedSaslMechanismException("SCRAM-SHA-512 rejected for User:CN=svc-kui"),
      orders
    )
    val illegalSasl = KafkaTopicWriter.writeError(
      new IllegalSaslStateException("unexpected SASL handshake state for secret.internal"),
      orders
    )

    assertEquals(sasl, dom.TopicError.Unreachable("SaslAuthentication", retryable = false))
    assertEquals(ssl, dom.TopicError.Unreachable("SslAuthentication", retryable = false))
    assertEquals(config, dom.TopicError.Unreachable("Config", retryable = false))
    assertEquals(
      clientConfig,
      dom.TopicError.Unreachable("KafkaClientConfigurationFailure", retryable = false)
    )
    assertEquals(unsupportedSasl, dom.TopicError.Unreachable("UnsupportedSaslMechanism", retryable = false))
    assertEquals(illegalSasl, dom.TopicError.Unreachable("IllegalSaslState", retryable = false))
    assert(!sasl.message.contains("svc-kui"))
    assert(!ssl.message.contains("secret"))
    assert(!config.message.contains("secret.internal"))
    assert(!unsupportedSasl.message.contains("svc-kui"))
    assert(!illegalSasl.message.contains("secret.internal"))
  }

  test("all AuthorizationException subclasses map to Forbidden without leaking raw text") {
    val groupAuth = KafkaTopicWriter.writeError(
      new GroupAuthorizationException(secretMarker),
      orders
    )
    val txnAuth = KafkaTopicWriter.writeError(
      new TransactionalIdAuthorizationException(secretMarker),
      orders
    )

    assertEquals(groupAuth, dom.TopicError.Forbidden("GroupAuthorization"))
    assertEquals(txnAuth, dom.TopicError.Forbidden("TransactionalIdAuthorization"))
    assert(!groupAuth.message.contains("svc-kui"))
    assert(!txnAuth.message.contains("kafka-1.internal"))
  }

  test("illegal argument failures map to Rejected rather than a retryable timeout") {
    KafkaTopicWriter.writeError(new IllegalArgumentException("bad uuid: raw-secret"), orders) match {
      case dom.TopicError.Rejected(detail) =>
        assert(!detail.contains("raw-secret"))
      case other => fail(s"expected Rejected, got $other")
    }
  }

  test(
    "every writeError exception arm maps deterministically for both Some(topic) and None without leaking"
  ) {
    val cases: List[(String, Throwable, Option[TopicName], dom.TopicError)] = List(
      (
        "TopicExists with topic",
        new TopicExistsException(secretMarker),
        orders,
        dom.TopicError.AlreadyExists(ordersName)
      ),
      (
        "TopicExists without topic",
        new TopicExistsException(secretMarker),
        None,
        dom.TopicError.Rejected("the topic already exists")
      ),
      (
        "UnknownTopicOrPartition with topic",
        new UnknownTopicOrPartitionException(secretMarker),
        orders,
        dom.TopicError.NotFound(ordersName)
      ),
      (
        "UnknownTopicOrPartition without topic",
        new UnknownTopicOrPartitionException(secretMarker),
        None,
        dom.TopicError.Rejected("the topic does not exist")
      ),
      (
        "UnknownTopicId with topic",
        new UnknownTopicIdException(secretMarker),
        orders,
        dom.TopicError.NotFound(ordersName)
      ),
      (
        "UnknownTopicId without topic",
        new UnknownTopicIdException(secretMarker),
        None,
        dom.TopicError.Rejected("the topic does not exist")
      ),
      (
        "ClusterAuthorization",
        new ClusterAuthorizationException(secretMarker),
        orders,
        dom.TopicError.Forbidden("ClusterAuthorization")
      ),
      (
        "TopicDeletionDisabled",
        new TopicDeletionDisabledException(secretMarker),
        orders,
        dom.TopicError.Rejected(
          "This cluster has delete.topic.enable=false, so its brokers refuse every topic deletion. It is a " +
            "broker setting and cannot be changed from here."
        )
      ),
      (
        "InvalidTopic",
        new InvalidTopicException(secretMarker),
        orders,
        dom.TopicError.Rejected("the broker will not accept that topic name")
      ),
      (
        "InvalidReplicationFactor",
        new InvalidReplicationFactorException(secretMarker),
        orders,
        dom.TopicError.Rejected(
          "the replication factor is larger than the number of brokers this cluster has"
        )
      ),
      (
        "InvalidPartitions",
        new InvalidPartitionsException(secretMarker),
        orders,
        dom.TopicError.Rejected(
          "the broker refused the partition count; a topic's partitions can only ever be increased"
        )
      ),
      (
        "PolicyViolation",
        new PolicyViolationException(secretMarker),
        orders,
        dom.TopicError.Rejected("a policy configured on the broker refused this change")
      ),
      (
        "InvalidReplicaAssignment",
        new InvalidReplicaAssignmentException(secretMarker),
        orders,
        dom.TopicError.Rejected("the broker refused the replica assignment")
      ),
      (
        "ReassignmentInProgress",
        new ReassignmentInProgressException(secretMarker),
        orders,
        dom.TopicError.Rejected(
          "a partition reassignment is already running on this topic; wait for it to finish and try again"
        )
      ),
      (
        "Wrapped ExecutionException unwraps to underlying Kafka exception",
        new ExecutionException("wrapper " + secretMarker, new TopicExistsException(secretMarker)),
        orders,
        dom.TopicError.AlreadyExists(ordersName)
      ),
      (
        "Fallback unknown exception is retryable Unreachable",
        new NetworkException(secretMarker),
        orders,
        dom.TopicError.Unreachable("Network", retryable = true)
      ),
      (
        "Fallback RuntimeException without topic is retryable Unreachable",
        new RuntimeException(secretMarker),
        None,
        dom.TopicError.Unreachable("Runtime", retryable = true)
      )
    )

    cases.foreach { case (label, failure, topic, expected) =>
      val actual = KafkaTopicWriter.writeError(failure, topic)
      assertEquals(actual, expected, label)
      assert(!actual.message.contains("kafka-1.internal"), s"$label leaked bootstrap: $actual")
      assert(!actual.message.contains("svc-kui"), s"$label leaked principal: $actual")
    }
  }
}
