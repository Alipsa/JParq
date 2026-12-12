package se.alipsa.jparq.engine;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.io.api.Binary;

/** Applies the SQL PAD SPACE collation to Parquet character comparisons. */
public final class CharacterPredicate extends UserDefinedPredicate<Binary> implements Serializable {
  private static final long serialVersionUID = 1L;
  private final String bound;
  private final String operator;
  private final byte[] equalityBytes;

  /**
   * Captures a character comparison for Parquet record filtering.
   *
   * @param bound
   *          character operand
   * @param operator
   *          SQL comparison operator
   */
  public CharacterPredicate(String bound, String operator) {
    this.bound = PadSpaceCollation.key(bound);
    this.operator = operator;
    this.equalityBytes = this.bound.getBytes(StandardCharsets.UTF_8);
  }

  /** {@inheritDoc} */
  @Override
  public boolean keep(Binary value) {
    if (value == null) {
      return false;
    }
    if ("=".equals(operator)) {
      byte[] bytes = value.getBytesUnsafe();
      int end = bytes.length;
      while (end > 0 && bytes[end - 1] == 0x20) {
        end--;
      }
      return Arrays.equals(bytes, 0, end, equalityBytes, 0, equalityBytes.length);
    }
    return SqlComparisons.compare(operator, PadSpaceCollation.compare(value.toStringUsingUTF8(), bound));
  }

  /**
   * Prunes equality groups outside the unsigned UTF-8 range containing all padded
   * matches. Other operators retain groups because binary bounds do not follow
   * their character order.
   *
   * @param statistics
   *          binary bounds
   * @return true only when the binary bounds exclude every possible equality
   *         match
   */
  @Override
  public boolean canDrop(Statistics<Binary> statistics) {
    if (!"=".equals(operator) || statistics.getMin() == null || statistics.getMax() == null
        || statistics.getComparator() == null) {
      return false;
    }
    var comparator = statistics.getComparator();
    return comparator.compare(statistics.getMax(), Binary.fromConstantByteArray(equalityBytes)) < 0
        || comparator.compare(statistics.getMin(), Binary.fromString(bound + "!")) >= 0;
  }

  /**
   * Retains groups for inverse predicates for the same collation reason.
   *
   * @param statistics
   *          binary bounds
   * @return false
   */
  @Override
  public boolean inverseCanDrop(Statistics<Binary> statistics) {
    return false;
  }

  /** {@inheritDoc} */
  @Override
  public boolean equals(Object other) {
    return other instanceof CharacterPredicate predicate && bound.equals(predicate.bound)
        && operator.equals(predicate.operator);
  }

  /** {@inheritDoc} */
  @Override
  public int hashCode() {
    return Objects.hash(bound, operator);
  }

  /**
   * Describes this predicate without object identities.
   *
   * @return deterministic SQL-like comparison text for pushdown diagnostics
   */
  @Override
  public String toString() {
    return "character " + operator + " '" + bound.replace("'", "''") + "'";
  }
}
