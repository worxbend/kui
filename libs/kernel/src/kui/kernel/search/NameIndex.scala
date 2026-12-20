package kui.kernel.search

import java.util.Arrays

import scala.annotation.tailrec
import scala.collection.mutable

/** A searchable set of names, built once and queried many times.
  *
  * It is built inside a per-context snapshot (ADR-027) and thrown away with it, so construction cost is paid
  * once per scrape rather than once per request. [[SearchMode.Plain]] needs no index at all and is answered
  * by a scan; the trigram tables exist for [[SearchMode.Fts]] and are built lazily, so a deployment that
  * never sends `mode=fts` never pays for them.
  *
  * It indexes strings. It does not know that they are topic names, or group ids, or anything else — which is
  * what lets the browser use the same matcher over a locally held list as the service uses over a snapshot
  * (ADR-038: one definition of "matches", compiled for both platforms).
  */
final class NameIndex private (names: Vector[String]) {

  /** The names, case-folded once. Every match compares against these rather than re-folding per query. */
  private val folded: Vector[String] = names.map(NameIndex.fold)

  /** Inverted trigram index mapping each distinct trigram to the sorted, distinct document indices that
    * contain it, built on first use of [[SearchMode.Fts]] and kept for the index's lifetime.
    *
    * `lazy` is the whole point: an index over ten thousand names costs a scan and no allocation until
    * somebody actually asks for a fuzzy match.
    */
  private lazy val postingLists: Map[String, IArray[Int]] = {
    val buckets = mutable.HashMap.empty[String, NameIndex.PostingBucket]

    @tailrec
    def indexDoc(docIdx: Int): Unit =
      if docIdx >= folded.length then ()
      else {
        val doc = folded(docIdx)
        val lastStart = doc.length - NameIndex.NGram
        if lastStart >= 0 then {
          @tailrec
          def indexPos(pos: Int): Unit =
            if pos > lastStart then ()
            else {
              val trigram = doc.substring(pos, pos + NameIndex.NGram)
              val bucket = buckets.getOrElseUpdate(trigram, new NameIndex.PostingBucket)
              bucket.addDoc(docIdx)
              indexPos(pos + 1)
            }

          indexPos(0)
        }
        indexDoc(docIdx + 1)
      }

    indexDoc(0)
    val result = Map.newBuilder[String, IArray[Int]]
    buckets.foreach { (trigram, bucket) =>
      val _ = result.addOne(trigram -> bucket.toIArray)
    }
    result.result()
  }

  /** The names matching `query` under `mode`, best first.
    *
    * Ties keep the order the index was built in, which is the caller's order — so a caller that built the
    * index from an already sorted list gets a deterministic result, and a later `sort` is stable over it.
    *
    * A blank query matches every name in build order. That is not a special case bolted on: an empty search
    * box means "no filter", and returning nothing would make the list vanish the moment the user deletes
    * their query. It also falls out of the substring rule for free, because every string contains the empty
    * string.
    */
  def search(query: String, mode: SearchMode): List[String] = {
    val needle = NameIndex.fold(query)
    mode match {
      case SearchMode.Plain => substringMatches(needle)
      case SearchMode.Fts =>
        // A trigram index cannot answer a query it cannot cut into trigrams, and the honest choices for a
        // one- or two-character query are "no results" or "substring". A search box that returns nothing
        // after two keystrokes reads as broken, so the toggle falls back rather than refusing.
        if needle.length < NameIndex.NGram then substringMatches(needle)
        else rankedMatches(needle)
    }
  }

  def size: Int = names.size

  private def substringMatches(needle: String): List[String] =
    if needle.isEmpty then names.toList
    else {
      @tailrec
      def loop(index: Int, acc: List[String]): List[String] =
        if index < 0 then acc
        else if folded(index).contains(needle) then loop(index - 1, names(index) :: acc)
        else loop(index - 1, acc)

      loop(folded.length - 1, Nil)
    }

  private def rankedMatches(needle: String): List[String] = {
    val wanted = NameIndex.trigramsOf(needle)
    val lists = wanted.iterator.flatMap(postingLists.get).toVector

    if lists.isEmpty then Nil
    else if lists.length == 1 then {
      val docs = lists(0)

      @tailrec
      def collectSingle(pos: Int, acc: List[String]): List[String] =
        if pos < 0 then acc
        else collectSingle(pos - 1, names(docs(pos)) :: acc)

      collectSingle(docs.length - 1, Nil)
    } else {
      val totalPostings = sumLengths(lists, 0, 0L)
      // Each doc's score is `hits / wanted.size`; for a fixed query, ordering by `(-hits, docIdx)` matches
      // `(-overlap, buildOrder)` exactly and guarantees stable build-order tie breaking.
      val packed =
        if totalPostings >= (names.length >>> 3).toLong then packDense(lists)
        else packSparse(lists, totalPostings.toInt)
      Arrays.sort(packed)

      @tailrec
      def collectSorted(pos: Int, acc: List[String]): List[String] =
        if pos < 0 then acc
        else {
          val docIdx = (packed(pos) & 0xffffffffL).toInt
          collectSorted(pos - 1, names(docIdx) :: acc)
        }

      collectSorted(packed.length - 1, Nil)
    }
  }

  @tailrec
  private def sumLengths(lists: Vector[IArray[Int]], idx: Int, acc: Long): Long =
    if idx >= lists.length then acc
    else sumLengths(lists, idx + 1, acc + lists(idx).length.toLong)

  private def packDense(lists: Vector[IArray[Int]]): Array[Long] = {
    val counts = new Array[Int](names.length)
    val matched = new Array[Int](names.length)

    @tailrec
    def scanDocs(docs: IArray[Int], pos: Int, matchedCount: Int): Int =
      if pos >= docs.length then matchedCount
      else {
        val docIdx = docs(pos)
        val prev = counts(docIdx)
        counts(docIdx) = prev + 1
        if prev == 0 then {
          matched(matchedCount) = docIdx
          scanDocs(docs, pos + 1, matchedCount + 1)
        } else scanDocs(docs, pos + 1, matchedCount)
      }

    @tailrec
    def scanLists(listIdx: Int, matchedCount: Int): Int =
      if listIdx >= lists.length then matchedCount
      else scanLists(listIdx + 1, scanDocs(lists(listIdx), 0, matchedCount))

    val totalMatched = scanLists(0, 0)
    val maxHits = lists.length
    val packed = new Array[Long](totalMatched)

    @tailrec
    def fill(pos: Int): Unit =
      if pos >= totalMatched then ()
      else {
        val docIdx = matched(pos)
        packed(pos) = ((maxHits - counts(docIdx)).toLong << 32) | docIdx.toLong
        fill(pos + 1)
      }

    fill(0)
    packed
  }

  private def packSparse(lists: Vector[IArray[Int]], totalPostings: Int): Array[Long] =
    if totalPostings == 0 then Array.emptyLongArray
    else {
      val allDocs = new Array[Int](totalPostings)

      @tailrec
      def copyDocs(docs: IArray[Int], pos: Int, dst: Int): Int =
        if pos >= docs.length then dst
        else {
          allDocs(dst) = docs(pos)
          copyDocs(docs, pos + 1, dst + 1)
        }

      @tailrec
      def copyLists(listIdx: Int, dst: Int): Unit =
        if listIdx >= lists.length then ()
        else copyLists(listIdx + 1, copyDocs(lists(listIdx), 0, dst))

      copyLists(0, 0)
      Arrays.sort(allDocs)

      @tailrec
      def countUnique(pos: Int, prev: Int, unique: Int): Int =
        if pos >= totalPostings then unique
        else {
          val doc = allDocs(pos)
          if doc == prev then countUnique(pos + 1, prev, unique)
          else countUnique(pos + 1, doc, unique + 1)
        }

      val uniqueCount = countUnique(1, allDocs(0), 1)
      val maxHits = lists.length
      val packed = new Array[Long](uniqueCount)

      @tailrec
      def rle(pos: Int, currentDoc: Int, hits: Int, outIdx: Int): Unit =
        if pos >= totalPostings then {
          packed(outIdx) = ((maxHits - hits).toLong << 32) | currentDoc.toLong
        } else {
          val doc = allDocs(pos)
          if doc == currentDoc then rle(pos + 1, currentDoc, hits + 1, outIdx)
          else {
            packed(outIdx) = ((maxHits - hits).toLong << 32) | currentDoc.toLong
            rle(pos + 1, doc, 1, outIdx + 1)
          }
        }

      rle(1, allDocs(0), 1, 0)
      packed
    }
}

object NameIndex {

  /** Primitive-backed posting accumulator avoiding `Int` boxing while remaining `var`-free. */
  final private class PostingBucket {
    private val builder = new mutable.ArrayBuilder.ofInt
    private val lastDoc = Array(-1)

    def addDoc(docIdx: Int): Unit =
      if lastDoc(0) != docIdx then {
        lastDoc(0) = docIdx
        val _ = builder.addOne(docIdx)
      }

    def toIArray: IArray[Int] = IArray.unsafeFromArray(builder.result())
  }

  /** The trigram width.
    *
    * Three, not two or four. Two is noise on Kafka names, where `__` and `-` are everywhere and a bigram
    * matches almost anything; four misses every three-character query outright. The reference product's own
    * n-gram range is 1..4, and the reason it needs the short end is prefix queries, which KUI answers with
    * the substring test in [[SearchMode.Plain]] instead.
    */
  val NGram: Int = 3

  /** Builds an index. The input order is the tie-break order of every later query, so pass the list in the
    * order the caller wants ties resolved — usually already sorted.
    */
  def of(names: List[String]): NameIndex = fromVector(names.toVector)

  /** Builds an index directly from a `Vector` without an intermediate `List` conversion. */
  def fromVector(names: Vector[String]): NameIndex = new NameIndex(names)

  /** Lazily scans `items` for up to `limit` elements whose name matches `query` under [[SearchMode.Plain]].
    *
    * Folds `query` once and stops as soon as `limit` matches are found, preserving input order without
    * building a full [[NameIndex]] when the caller queries a list once and caps the result.
    */
  def takePlain[A](items: IterableOnce[A], query: String, limit: Int)(nameOf: A => String): List[A] =
    if limit <= 0 then Nil
    else {
      val needle = fold(query)
      val iter = items.iterator
      val acc = List.newBuilder[A]

      @annotation.tailrec
      def loop(remaining: Int): List[A] =
        if remaining <= 0 || !iter.hasNext then acc.result()
        else {
          val item = iter.next()
          if needle.isEmpty || fold(nameOf(item)).contains(needle) then {
            val _ = acc.addOne(item)
            loop(remaining - 1)
          } else loop(remaining)
        }

      loop(limit)
    }

  /** The scoring function, exposed so a suite can assert ranking without building an index.
    *
    * The score is the fraction of the query's distinct trigrams that appear in the name, in `[0.0, 1.0]`. A
    * query shorter than [[NGram]] cannot be cut into trigrams at all and falls back to the substring test,
    * scoring 1.0 or 0.0.
    */
  def score(name: String, query: String): Double = {
    val foldedName = fold(name)
    val foldedQuery = fold(query)
    if foldedQuery.length < NGram then if foldedName.contains(foldedQuery) then 1.0 else 0.0
    else overlap(trigramsOf(foldedName), trigramsOf(foldedQuery))
  }

  /** Case folding that does not depend on the machine's locale.
    *
    * `String.toLowerCase` with no argument uses the default locale, and in a Turkish one `"I"` folds to a
    * dotless `ı`, so a cluster in Istanbul would match differently from the same cluster in London. That is
    * the class of bug found once a year, by someone who cannot reproduce it. `Character.toLowerCase` is
    * defined per code point with no locale at all, on the JVM and on Scala.js alike.
    */
  private[search] def fold(raw: String): String = {
    val len = raw.length

    @tailrec
    def firstChange(index: Int): Int =
      if index >= len then -1
      else {
        val ch = raw.charAt(index)
        if Character.isHighSurrogate(ch) || Character.toLowerCase(ch) != ch then index
        else firstChange(index + 1)
      }

    val start = firstChange(0)
    if start < 0 then raw
    else {
      val builder = new java.lang.StringBuilder(len)
      val _ = builder.append(raw, 0, start)

      @tailrec
      def appendAt(index: Int): String =
        if index >= len then builder.toString
        else {
          val ch = raw.charAt(index)
          if !Character.isHighSurrogate(ch) then {
            val _ = builder.append(Character.toLowerCase(ch))
            appendAt(index + 1)
          } else {
            val codePoint = raw.codePointAt(index)
            val _ = builder.appendCodePoint(Character.toLowerCase(codePoint))
            appendAt(index + Character.charCount(codePoint))
          }
        }

      appendAt(start)
    }
  }

  /** The distinct trigrams of an already folded string. Shorter than [[NGram]] gives the empty set. */
  private def trigramsOf(folded: String): Set[String] =
    if folded.length < NGram then Set.empty
    else folded.sliding(NGram).toSet

  /** The fraction of `wanted` present in `have`. Zero when `wanted` is empty, so an unanswerable query ranks
    * nothing rather than ranking everything equally.
    */
  private def overlap(have: Set[String], wanted: Set[String]): Double =
    if wanted.isEmpty then 0.0 else wanted.count(have.contains).toDouble / wanted.size.toDouble
}
