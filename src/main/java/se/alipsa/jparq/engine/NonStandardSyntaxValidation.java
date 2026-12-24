package se.alipsa.jparq.engine;

import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.OverlapsCondition;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.ComparisonOperator;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExistsExpression;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsBooleanExpression;
import net.sf.jsqlparser.expression.operators.relational.IsDistinctExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.IsUnknownExpression;
import net.sf.jsqlparser.expression.operators.relational.JsonOperator;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.expression.operators.relational.Matches;
import net.sf.jsqlparser.expression.operators.relational.RegExpMatchOperator;
import net.sf.jsqlparser.expression.operators.relational.SimilarToExpression;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;

/**
 * Rejects query syntax that ISO/IEC 9075-2 forbids and that the JSqlParser 5.4
 * grammar rejected while parsing, which the relaxed Manticore grammar now
 * accepts:
 *
 * <ul>
 * <li>FROM-first query specifications: the 7.12 &lt;query specification&gt;
 * Format puts SELECT before the select list and the table expression</li>
 * <li>unary signs nested without parentheses: the 6.27 &lt;numeric value
 * expression&gt; Format allows at most one &lt;sign&gt; per &lt;factor&gt;</li>
 * <li>the {@code ==} comparison operator: the 8.2 &lt;comparison predicate&gt;
 * Format defines &lt;comp op&gt; as the equals, not-equals, less-than,
 * greater-than, less-than-or-equals, and greater-than-or-equals operators
 * only</li>
 * <li>chained IS tests: the 6.35 &lt;boolean test&gt; Format applies
 * {@code IS [ NOT ] <truth value>} to a &lt;boolean primary&gt;, and the 8.8
 * &lt;null predicate&gt; applies {@code IS [ NOT ] NULL} to a &lt;row value
 * predicand&gt;, so an IS test nested directly in another one needs
 * parentheses</li>
 * <li>predicate operands of IS NULL tests: the 8.8 &lt;null predicate&gt;
 * applies {@code IS [ NOT ] NULL} to a &lt;row value predicand&gt; (7.2), which
 * an unparenthesized comparison, IN, BETWEEN, LIKE, OVERLAPS, or similar
 * predicate — including the dialect {@code ~}, {@code @@}, {@code @>}, and
 * {@code <@} operators — is not</li>
 * </ul>
 *
 * <p>
 * The checks run over every query scope, including nested scopes that execution
 * might skip, before expression normalization so the malformed shapes never
 * reach the normalizer.
 *
 * <p>
 * Trailing commas in select lists are not checked: the relaxed parser discards
 * them during parsing, leaving no AST trace (#762).
 */
final class NonStandardSyntaxValidation extends QueryScopeWalker {

  /** Prevents instantiation outside the validate entry point. */
  private NonStandardSyntaxValidation() {
  }

  /**
   * Validates every query scope in the statement, including nested scopes that
   * execution might skip.
   *
   * @param query
   *          parsed statement
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the query uses one of the rejected
   *           non-standard forms
   */
  static void validate(Select query) {
    new NonStandardSyntaxValidation().walk(query);
  }

  /** {@inheritDoc} */
  @Override
  protected void checkQuerySpecification(PlainSelect query) {
    if (query.isFromFirst() || query.getSelectItems() == null) {
      throw SqlExceptions
          .syntaxFailure("A query specification must start with SELECT; the FROM-first form is not supported");
    }
  }

  /** {@inheritDoc} */
  @Override
  protected void checkSignedExpression(SignedExpression signed) {
    if (signed.getExpression() instanceof SignedExpression) {
      throw SqlExceptions.syntaxFailure("At most one sign may precede a numeric value; nest signs with parentheses");
    }
  }

  /** {@inheritDoc} */
  @Override
  protected void checkEqualsTo(EqualsTo comparison) {
    if ("==".equals(comparison.getStringExpression())) {
      throw SqlExceptions.syntaxFailure("The == operator is not a valid comparison operator; use =");
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * The operand of an IS TRUE or IS FALSE test is a &lt;boolean primary&gt;
   * (6.35); another boolean test is neither a &lt;predicate&gt; nor a &lt;boolean
   * predicand&gt;, so the chain needs parentheses. An IS NULL test is a
   * &lt;predicate&gt; (8.8) and stays a legal operand, as in
   * {@code carb IS NOT NULL IS TRUE}.
   */
  @Override
  protected void checkIsBooleanExpression(IsBooleanExpression expression) {
    Expression left = expression.getLeftExpression();
    if (left instanceof IsBooleanExpression || left instanceof IsUnknownExpression) {
      throw SqlExceptions
          .syntaxFailure("A boolean test cannot be the operand of another IS TRUE or IS FALSE test; add parentheses");
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * The operand of an IS NULL test is a &lt;row value predicand&gt; (7.2, 8.8):
   * no IS test form is one, so a chain needs parentheses, and no predicate is one
   * either — comparisons, IN, BETWEEN, LIKE, DISTINCT, OVERLAPS, quantified
   * comparisons, EXISTS, and the dialect {@code ~}, {@code @@}, {@code @>}, and
   * {@code <@} operators are all predicates, so an unparenthesized predicate
   * operand is rejected as well.
   */
  @Override
  protected void checkIsNullExpression(IsNullExpression expression) {
    Expression left = expression.getLeftExpression();
    if (left instanceof IsBooleanExpression || left instanceof IsNullExpression
        || left instanceof IsUnknownExpression) {
      throw SqlExceptions
          .syntaxFailure("An IS NULL test cannot be applied to the result of another IS test; add parentheses");
    }
    if (isPredicateForm(left)) {
      throw SqlExceptions.syntaxFailure("An IS NULL test cannot be applied to a predicate; add parentheses");
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * IS UNKNOWN is a &lt;boolean test&gt; like IS TRUE and IS FALSE, because the
   * 6.35 &lt;truth value&gt; production includes UNKNOWN, so its operand must be
   * a &lt;boolean primary&gt; too; an IS NULL test is a &lt;predicate&gt; (8.8)
   * and stays a legal operand.
   */
  @Override
  protected void checkIsUnknownExpression(IsUnknownExpression expression) {
    Expression left = expression.getLeftExpression();
    if (left instanceof IsBooleanExpression || left instanceof IsUnknownExpression) {
      throw SqlExceptions.syntaxFailure("A boolean test cannot be the operand of an IS UNKNOWN test; add parentheses");
    }
  }

  /**
   * Reports whether an expression is one of the predicate forms the relaxed
   * grammar accepts as the operand of an IS NULL test.
   *
   * @param expression
   *          the left operand of an IS NULL test, or null when the position is
   *          unoccupied
   * @return whether the operand is a predicate rather than a &lt;row value
   *         predicand&gt;
   */
  private static boolean isPredicateForm(Expression expression) {
    return expression instanceof ComparisonOperator || expression instanceof AnyComparisonExpression
        || expression instanceof InExpression || expression instanceof Between || expression instanceof LikeExpression
        || expression instanceof SimilarToExpression || expression instanceof IsDistinctExpression
        || expression instanceof ExistsExpression || expression instanceof RegExpMatchOperator
        || expression instanceof OverlapsCondition || expression instanceof Matches
        || expression instanceof JsonOperator;
  }
}
