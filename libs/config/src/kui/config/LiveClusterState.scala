package kui.config

/** Health-aware live cluster-profile state for static-list services overlaid with a live cluster registry.
  *
  * Distinguishes an unloaded profile feed from an authoritative snapshot in which a cluster was deleted at
  * runtime so services neither apply stale startup `readOnly` flags nor serve reads or mutations against
  * deleted clusters.
  */
enum LiveClusterState {

  /** The live profile source has not yet completed an authoritative fetch; retain startup configuration. */
  case Unloaded

  /** The cluster exists in the authoritative live profile snapshot with the given `readOnly` flag. */
  case Present(readOnly: Boolean)

  /** The live profile source has completed an authoritative fetch and does not contain this cluster. */
  case Removed
}

object LiveClusterState {

  given CanEqual[LiveClusterState, LiveClusterState] = CanEqual.derived

  /** Adapts a legacy `Option[Boolean]` read-only lookup where `None` means no opinion / unloaded. */
  def fromReadOnly(value: Option[Boolean]): LiveClusterState =
    value.fold(Unloaded)(Present.apply)
}
