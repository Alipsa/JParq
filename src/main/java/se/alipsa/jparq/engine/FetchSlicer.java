package se.alipsa.jparq.engine;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.function.BiPredicate;

/**
 * Applies the row-limiting general rules of 7.13 to an already ordered row
 * list: the OFFSET removal (GR 6), the FETCH row count (GR 7 b), the PERCENT
 * form (GR 7 b ii), and the WITH TIES peer retention (GR 7 d i). Peers are the
 * rows that are not distinct with respect to the sort specifications (10.10 GR
 * 1 i); callers supply that relation as a predicate over the row type.
 *
 * <p>
 * The PERCENT count is {@code CEILING(FFP * LOCT / 100)} where LOCT is the
 * cardinality before the OFFSET removal (GR 7 a, NOTE 251). A computed count
 * below one yields an empty window: the engine-wide convention treats a zero
 * row count as an empty result rather than raising the GR 7 c data exception,
 * matching the pinned treatment of a literal zero count.
 */
public final class FetchSlicer {

  private static final BigDecimal HUNDRED = BigDecimal.valueOf(100);

  /**
   * The half-open row window {@code [start, end)} surviving OFFSET and FETCH.
   *
   * @param start
   *          the first surviving index, after the OFFSET removal
   * @param end
   *          the exclusive index after FETCH, including any WITH TIES peers
   */
  public record Bounds(int start, int end) {
  }

  private FetchSlicer() {
  }

  /**
   * Computes the surviving window of an ordered list. The list must already be
   * sorted by the ORDER BY the FETCH clause applies to; DISTINCT must already
   * have been applied, because GR 7 operates on the table T that DISTINCT
   * produces.
   *
   * @param sortedRows
   *          the ordered rows T before the OFFSET removal, never null
   * @param offset
   *          the OFFSET row count (GR 6), clamped to the list size
   * @param limit
   *          the resolved integer row count from LIMIT and FETCH, or {@code -1}
   *          when neither specifies a count
   * @param percent
   *          the FETCH PERCENT value (GR 7 b ii), or {@code null} when the clause
   *          does not use PERCENT
   * @param withTies
   *          whether WITH TIES retains the peers of the last counted row (GR 7 d
   *          i)
   * @param arePeers
   *          the peer relation over two rows, or {@code null} when peers cannot
   *          be determined; consulted only for WITH TIES
   * @return the surviving {@link Bounds}
   */
  public static <T> Bounds bounds(List<T> sortedRows, int offset, int limit, BigDecimal percent, boolean withTies,
      BiPredicate<T, T> arePeers) {
    int total = sortedRows.size();
    int start = Math.min(Math.max(0, offset), total);
    int count = effectiveCount(total, limit, percent);
    if (count < 0) {
      return new Bounds(start, total);
    }
    long endLong = (long) start + count;
    int end = endLong >= total ? total : (int) endLong;
    if (withTies && arePeers != null && end > start && end < total) {
      T last = sortedRows.get(end - 1);
      int candidate = end;
      while (candidate < total && arePeers.test(last, sortedRows.get(candidate))) {
        candidate++;
      }
      end = candidate;
    }
    return new Bounds(start, end);
  }

  /**
   * Computes the FETCH row count (FFRC) of GR 7 b: the PERCENT value scaled by
   * the cardinality before the OFFSET removal and rounded up, combined with an
   * integer count by taking the more restrictive value so the result never
   * exceeds either clause.
   *
   * @param total
   *          the cardinality of T before the OFFSET removal (LOCT, NOTE 251)
   * @param limit
   *          the integer count contribution, or {@code -1} when absent
   * @param percent
   *          the PERCENT value, or {@code null} when absent
   * @return the effective count, never negative; {@code -1} when unbounded
   */
  static int effectiveCount(int total, int limit, BigDecimal percent) {
    if (percent == null) {
      return limit;
    }
    BigDecimal scaled = percentRowCount(percent, total);
    int percentCount = scaled.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) >= 0
        ? Integer.MAX_VALUE
        : scaled.intValue();
    if (limit >= 0) {
      return Math.min(limit, percentCount);
    }
    return percentCount;
  }

  /**
   * Computes {@code CEILING(FFP * LOCT / 100)} exactly (7.13 GR 7 b ii).
   *
   * @param percent
   *          the fetch first percentage value FFP, non-negative
   * @param rowCount
   *          the cardinality LOCT the percentage applies to
   * @return the ceiling of the percentage of the cardinality
   */
  public static BigDecimal percentRowCount(BigDecimal percent, int rowCount) {
    return percent.multiply(BigDecimal.valueOf(rowCount)).divide(HUNDRED, 0, RoundingMode.CEILING);
  }
}