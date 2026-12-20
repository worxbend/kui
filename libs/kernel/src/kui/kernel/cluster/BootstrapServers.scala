package kui.kernel.cluster

import cats.syntax.all.*

import kui.kernel.{Host, Port, ValidationError}

/** A comma-separated `host:port` list, exactly as Kafka's `bootstrap.servers` wants it.
  *
  * It is a type rather than a `String` because the failure it prevents is expensive and late: an address with
  * no port, or an empty list, is accepted by every layer of KUI and then produces a `ConfigException` inside
  * a Kafka client on a background thread, thirty seconds after startup, with no indication of which
  * configured cluster it came from. Validating at construction turns that into a `ValidationError` the
  * configuration loader accumulates with every other bad field into the single startup message M1's exit
  * criteria require.
  */
opaque type BootstrapServers = String

object BootstrapServers {

  private val Field: String = "bootstrapServers"

  private val Expected: String =
    "a comma-separated list of host:port entries, such as 'broker-1:9092,broker-2:9092'"

  /** Accepts `host:port[,host:port]*`.
    *
    * Whitespace around an entry is trimmed, because a YAML list folded across lines produces it and an
    * operator should not have to know that. Everything else is refused: an empty list, an entry with no port,
    * a port outside 1..65535, and a duplicate entry (which is never intentional and silently halves the
    * client's view of the cluster's seed set).
    */
  def from(raw: String): Either[ValidationError, BootstrapServers] =
    fromList(raw.split(",", -1).toList)

  def fromList(entries: List[String]): Either[ValidationError, BootstrapServers] = {
    val trimmed = entries.map(_.trim)

    if trimmed.forall(_.isEmpty) then Left(ValidationError.Format(Field, Expected, entries.mkString(",")))
    else
      for {
        checked <- trimmed.traverse(checkEntry)
        _ <- rejectDuplicates(checked)
      } yield checked.mkString(",")
  }

  /** Wraps a value that has already been validated somewhere else. Never call it on user input. */
  def unsafe(raw: String): BootstrapServers = raw

  /** One `host:port`. A bracketed IPv6 literal (`[::1]:9092`) keeps the colons inside the brackets; any other
    * entry may contain only one colon, so `::1` is a host with no port and not host `:` with port `1`.
    */
  private def checkEntry(entry: String): Either[ValidationError, String] = {
    val separator = entry.lastIndexOf(':')

    if separator <= 0 || separator == entry.length - 1 then formatError(entry)
    else {
      val host = entry.substring(0, separator)
      val port = entry.substring(separator + 1)

      if !hasRealHost(host) then formatError(entry)
      else checkPort(entry, port)
    }
  }

  /** A host that itself contains a colon is an IPv6 literal, and that is a real host only inside non-empty
    * brackets with no nested brackets. Any other host must not contain brackets at all. Both forms must also
    * satisfy [[Host.from]], which refuses whitespace, path separators, control characters, and over-long
    * names.
    */
  private def hasRealHost(host: String): Boolean = {
    val validShape =
      if host.contains(':') then
        host.startsWith("[") &&
        host.endsWith("]") &&
        host.length > 2 &&
        !host.substring(1, host.length - 1).exists(c => c == '[' || c == ']')
      else host.nonEmpty && !host.contains('[') && !host.contains(']')

    validShape && Host.from(host).isRight
  }

  private def formatError(entry: String): Either[ValidationError, String] =
    Left(ValidationError.Format(Field, Expected, entry))

  private def isAsciiDigit(c: Char): Boolean = c >= '0' && c <= '9'

  private def checkPort(entry: String, port: String): Either[ValidationError, String] =
    if port.isEmpty || (port.length > 1 && port.charAt(0) == '0') || !port.forall(isAsciiDigit) then
      formatError(entry)
    else
      port.toIntOption match {
        case Some(number) => Port.from(number).leftMap(withBootstrapField).as(entry)
        case None =>
          Left(ValidationError.Range(Field, Some(Port.Min.toString), Some(Port.Max.toString), port))
      }

  private def withBootstrapField(error: ValidationError): ValidationError = error match {
    case ValidationError.Format(_, expected, got) => ValidationError.Format(Field, expected, got)
    case ValidationError.Range(_, min, max, got) => ValidationError.Range(Field, min, max, got)
    case ValidationError.Invariant(_, rule) => ValidationError.Invariant(Field, rule)
  }

  private def canonicalBrokerKey(entry: String): (String, String) = {
    val separator = entry.lastIndexOf(':')
    val host = entry.substring(0, separator).toLowerCase(java.util.Locale.ROOT)
    val port = entry.substring(separator + 1)
    (host, port)
  }

  private def rejectDuplicates(entries: List[String]): Either[ValidationError, Unit] = {
    val result = entries.foldLeft(
      (Set.empty[(String, String)], Set.empty[(String, String)], List.empty[String])
    ) { (state, entry) =>
      val seen = state._1
      val reported = state._2
      val duplicatesRev = state._3
      val key = canonicalBrokerKey(entry)
      if !seen.contains(key) then (seen + key, reported, duplicatesRev)
      else if reported.contains(key) then state
      else (seen, reported + key, entry :: duplicatesRev)
    }
    val duplicates = result._3.reverse

    if duplicates.isEmpty then Right(())
    else
      Left(
        ValidationError.Invariant(
          Field,
          s"the same broker is listed more than once: ${duplicates.mkString(", ")}"
        )
      )
  }

  extension (b: BootstrapServers) {

    /** The joined form, ready to be handed to a Kafka client as `bootstrap.servers`. */
    def value: String = b

    /** The individual entries, in the order they were configured. */
    def hosts: List[String] = b.split(",").toList
  }

  given Ordering[BootstrapServers] = Ordering.String
  given CanEqual[BootstrapServers, BootstrapServers] = CanEqual.derived
}
