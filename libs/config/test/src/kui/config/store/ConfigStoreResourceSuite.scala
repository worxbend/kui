package kui.config.store

import cats.effect.{IO, Ref, Resource}

import kui.testkit.KuiIOSuite

/** Verifies that `ConfigStoreResource` releases its one-shot bootstrap admin client (and any materialized TLS
  * files it owns) before opening the long-lived store clients.
  */
final class ConfigStoreResourceSuite extends KuiIOSuite {

  test("bootstrapAdminResourceIsReleasedBeforeSubsequentStepsRun") {
    for {
      released <- Ref.of[IO, Boolean](false)
      adminResource = Resource.make(IO.unit)(_ => released.set(true))
      releasedDuringUse <- ConfigStoreResource
        .runBootstrap(adminResource)(_ => IO.pure(Right(())))
        .use(_ => released.get)
    } yield assert(
      releasedDuringUse,
      "the bootstrap admin resource must be released immediately after ensureTopics, not held for the store lifetime"
    )
  }

  test("bootstrapAdminResourceIsReleasedWhenEnsureTopicsFails") {
    for {
      released <- Ref.of[IO, Boolean](false)
      adminResource = Resource.make(IO.unit)(_ => released.set(true))
      outcome <- ConfigStoreResource
        .runBootstrap(adminResource)(_ =>
          IO.pure(Left(StoreError.TopicIncompatible("__kui_config", "cleanup.policy", "compact", "delete")))
        )
        .use(_ => IO.unit)
        .attempt
      wasReleased <- released.get
    } yield {
      assert(outcome.isLeft, s"expected bootstrap failure, got $outcome")
      assert(wasReleased, "the bootstrap admin resource must be released on failure")
    }
  }
}
