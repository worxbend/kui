package kui.topic.api

import kui.kernel.PageSize
import kui.kernel.search.SearchMode

/** Server-side defaults and upper bound for topic list queries (`kui.topics.*`).
  *
  * Kept outside `services/topic/contract` so `TopicListParams`, `TopicQueryCodecs.listParams`,
  * `TopicEndpoints.listTopics`, and committed OpenAPI documents remain unchanged while operator configuration
  * (`defaultSearchMode`, `defaultPageSize`, `maxPageSize`) takes effect at runtime.
  */
final case class TopicListDefaults(
    defaultSearchMode: SearchMode = SearchMode.Default,
    defaultPageSize: PageSize = PageSize.Default,
    maxPageSize: PageSize = PageSize.Max
) {

  /** Effective default page size applied when a request omits `pageSize`, clamped to `maxPageSize` so
    * configuring `maxPageSize < defaultPageSize` never causes omitted-parameter requests to fail with 400.
    */
  def effectiveDefaultPageSize: PageSize =
    if defaultPageSize.value <= maxPageSize.value then defaultPageSize else maxPageSize
}

object TopicListDefaults {

  val Default: TopicListDefaults = TopicListDefaults()

  given CanEqual[TopicListDefaults, TopicListDefaults] = CanEqual.derived
}
