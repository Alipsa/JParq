package se.alipsa.jparq.engine;

import java.io.Serializable;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.io.api.Binary;

/** Applies the SQL PAD SPACE collation to Parquet character comparisons. */
final class CharacterPredicate extends UserDefinedPredicate<Binary> implements Serializable {
  private static final long serialVersionUID = 1L;
  private final String bound;
  private final String operator;

  /**
   * Captures a character comparison for Parquet record filtering.
   *
   * @param bound
   *          character operand
   * @param operator
   *          SQL comparison operator
   */
  CharacterPredicate(String bound, String operator) {
    this.bound = bound;
    this.operator = operator;
  }

  /** {@inheritDoc} */
  @Override
  public boolean keep(Binary value) {
    return value != null
        && SqlComparisons.compare(operator, PadSpaceCollation.compare(value.toStringUsingUTF8(), bound));
  }

  /**
   * Retains groups because binary statistics do not follow the character
   * collation.
   *
   * @param statistics
   *          binary bounds
   * @return false, preserving all potentially matching character values
   */
  @Override
  public boolean canDrop(Statistics<Binary> statistics) {
    return false;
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
}
