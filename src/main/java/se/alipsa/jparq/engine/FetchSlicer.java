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
 * matching the pinned treatment of a literal zero count. The non-standard LIMIT
 * clause caps the final window as a hard output limit, so WITH TIES peers never
 * extend the result beyond the LIMIT row count.
 */
public final class FetchSlicer {

  private static final BigDecimal HUNDRED = BigDecimal.valueOf(100);

  /**
   * The largest FETCH PERCENT value the engine distinguishes (7.13 GR 7 b ii).
   * Any percentage at or above 100 yields FFRC >= LOCT, so the full result
   * survives either way; larger values clamp to this bound at parse or bind time,
   * which keeps the rendered literal small without changing the result.
   */
  public static final BigDecimal MAX_PERCENT = HUNDRED;

  /**
   * The smallest positive FETCH PERCENT value the engine distinguishes (7.13 GR 7
   * b ii). The cardinality LOCT never exceeds {@link Integer#MAX_VALUE}, so any
   * percentage in (0, 1E-12] yields FFRC = 1; smaller positive values clamp to
   * this bound at parse or bind time, which keeps the rendered literal small
   * without changing the result.
   */
  public static final BigDecimal MIN_PERCENT = new BigDecimal("1E-12");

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
   * Clamps a nonnegative FETCH PERCENT value to the engine bounds. A zero of any
   * scale normalizes to {@code BigDecimal.ZERO}, because scaling or rendering a
   * zero with an extreme exponent expands it into a huge digit string; values
   * above {@link #MAX_PERCENT} and positive values below {@link #MIN_PERCENT}
   * clamp to those bounds without changing the computed window (GR 7 b ii).
   * Callers classify negative values before clamping.
   *
   * @param percent
   *          the nonnegative percentage to clamp
   * @return the clamped percentage
   */
  public static BigDecimal clampPercent(BigDecimal percent) {
    if (percent.signum() == 0) {
      return BigDecimal.ZERO;
    }
    if (percent.compareTo(MAX_PERCENT) > 0) {
      return MAX_PERCENT;
    }
    if (percent.compareTo(MIN_PERCENT) < 0) {
      return MIN_PERCENT;
    }
    return percent;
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
   * @param limitCap
   *          the original LIMIT clause value, or {@code -1} when the query has no
   *          LIMIT clause; a hard cap on the final window so the result never
   *          exceeds the LIMIT row count even when WITH TIES extends the counted
   *          window
   * @param percent
   *          the FETCH PERCENT value (GR 7 b ii), or {@code null} when the clause
   *          does not use PERCENT
   * @param withTies
   *          whether WITH TIES retains the peers of the last counted row (GR 7 d
   *          i)
   * @param arePeers
   *          the peer relation over two rows, or {@code null} when peers cannot
   *          be determined; consulted only for WITH TIES
   * @param <T>
   *          the row type
   * @return the surviving {@link Bounds}
   */
  public static <T> Bounds bounds(List<T> sortedRows, int offset, int limit, int limitCap, BigDecimal percent,
      boolean withTies, BiPredicate<T, T> arePeers) {
    int total = sortedRows.size();
    int start = Math.min(Math.max(0, offset), total);
    // The LIMIT clause caps the final window as a hard output limit, so the
    // peer scan stops at the cap and the result never exceeds the LIMIT count.
    int cap = limitCap >= 0 ? (int) Math.min((long) start + limitCap, total) : total;
    int count = effectiveCount(total, limit, percent);
    int end;
    if (count < 0) {
      end = total;
    } else {
      long endLong = (long) start + count;
      end = endLong >= total ? total : (int) endLong;
    }
    if (withTies && arePeers != null && end > start && end < cap) {
      T last = sortedRows.get(end - 1);
      int candidate = end;
      while (candidate < cap && arePeers.test(last, sortedRows.get(candidate))) {
        candidate++;
      }
      end = candidate;
    }
    return new Bounds(start, Math.min(end, cap));
  }

  /**
   * Computes the FETCH row count (FFRC) of GR 7 b: the PERCENT value scaled by
   * the cardinality before the OFFSET removal and rounded up, combined with an
   * integer count by taking the more restrictive value so the counted window
   * never exceeds either clause. WITH TIES may extend the window beyond this
   * count with the peers of the last counted row.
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
