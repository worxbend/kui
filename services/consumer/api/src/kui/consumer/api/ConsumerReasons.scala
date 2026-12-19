package kui.consumer.api

import kui.contracts.capability.ReasonCode
import kui.kernel.error.KuiError

/** Why a document is stale, from the error that made it so.
  *
  * Delegates directly to [[ReasonCode.of]] in `libs/contracts-core` — the single exhaustive classifier over
  * `KuiError` — so that stale badges in [[ConsumerMapping]] and sections in [[ConsumerSections]] always agree
  * on `Remote`, `Refused`, and `SerdeUnavailable` failures instead of collapsing them into
  * [[ReasonCode.Unknown]].
  */
object ConsumerReasons {

  def of(error: KuiError): ReasonCode = ReasonCode.of(error)
}
