package se.alipsa.jparq.engine;

import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.ArrayConstructor;
import net.sf.jsqlparser.expression.BooleanValue;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.CollateExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.ExtractExpression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.HexValue;
import net.sf.jsqlparser.expression.IntervalExpression;
import net.sf.jsqlparser.expression.JdbcNamedParameter;
import net.sf.jsqlparser.expression.JdbcParameter;
import net.sf.jsqlparser.expression.JsonFunction;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.expression.TranscodingFunction;
import net.sf.jsqlparser.expression.TrimFunction;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Concat;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.arithmetic.Exponentiation;
import net.sf.jsqlparser.expression.operators.arithmetic.Modulo;
import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.FullTextSearch;
import net.sf.jsqlparser.expression.operators.relational.IsBooleanExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.IsUnknownExpression;
import net.sf.jsqlparser.expression.operators.relational.MemberOfExpression;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;

/**
 * Rejects query syntax that ISO/IEC 9075-2 forbids: forms the JSqlParser 5.4
 * grammar rejected while parsing that the relaxed Manticore grammar now
 * accepts, and literals whose value violates the constraint their Syntax Rule
 * states:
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
 * <li>the {@code **} exponentiation operator: the 6.27 &lt;numeric value
 * expression&gt; Format has no exponentiation operator — exponentiation is the
 * POWER function — but the Manticore grammar parses {@code **} into an
 * Exponentiation node the evaluator does not support</li>
 * <li>approximate numeric literals that overflow the approximate range: the 5.3
 * SR 23 Syntax Rule requires the value of an &lt;approximate numeric
 * literal&gt; to be no greater than the maximum and no less than the minimum
 * value representable in the approximate numeric types, and NOTE 111 makes that
 * overflow the literal's only syntax error, so {@code 1e400} is rejected with
 * 42000 at prepare time whether or not rows exist; underflow to zero is not a
 * syntax error (NOTE 111) and keeps the rounded zero value (5.3 GR 5)</li>
 * <li>chained IS tests: the 6.35 &lt;boolean test&gt; Format applies
 * {@code IS [ NOT ] <truth value>} to a &lt;boolean primary&gt;, and the 8.8
 * &lt;null predicate&gt; applies {@code IS [ NOT ] NULL} to a &lt;row value
 * predicand&gt;, so an IS test nested directly in another one needs
 * parentheses</li>
 * <li>non-value operands of IS NULL tests: the 8.8 &lt;null predicate&gt;
 * applies {@code IS [ NOT ] NULL} to a &lt;row value predicand&gt; (7.2), which
 * no predicate — an unparenthesized comparison, IN, BETWEEN, LIKE, OVERLAPS, or
 * similar predicate, including the dialect {@code ~}, {@code @@}, {@code @>},
 * and {@code <@} operators — is, and which no unsupported dialect expression is
 * either; the check is deny-by-default over the value expression forms JParq
 * evaluates, so a future expression class fails safe instead of slipping
 * through</li>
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

  /**
   * {@inheritDoc}
   *
   * <p>
   * The 5.3 SR 23 Syntax Rule requires the value of an &lt;approximate numeric
   * literal&gt; to be no greater than the maximum and no less than the minimum
   * value representable in the approximate numeric types, and NOTE 111 makes that
   * overflow "the only syntax error" for the literal, so an overflowing literal
   * is rejected with 42000 at prepare time: a Syntax Rule does not depend on
   * rows, so {@code SELECT 1e400 FROM t WHERE 1 = 0} fails like any other invalid
   * syntax. Underflow is not a syntax error (NOTE 111): the value is the closest
   * member of the type obtained from the literal by rounding (5.3 GR 5), zero,
   * and the literal stays valid. An exact numeric literal without an exponent (SR
   * 22) is not approximate and keeps the exact decimal bounds.
   */
  @Override
  protected void checkDoubleValue(DoubleValue literal) {
    String text = literal.toString();
    if ((text.indexOf('e') >= 0 || text.indexOf('E') >= 0) && Double.isInfinite(Double.parseDouble(text))) {
      throw SqlExceptions.syntaxFailure("approximate numeric literal out of range: " + text);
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
   * The 6.27 &lt;numeric value expression&gt; Format defines only the {@code +},
   * {@code -}, {@code *}, and {@code /} operators; exponentiation is the POWER
   * function, so the dialect {@code **} operator is rejected with 42000 at
   * prepare time like the other non-standard shapes.
   */
  @Override
  protected void checkExponentiation(Exponentiation exponentiation) {
    throw SqlExceptions.syntaxFailure("The ** exponentiation operator is not standard; use the POWER function");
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
   * {@code <@} operators are all predicates. The value-form check is
   * deny-by-default: only the forms in {@link #isValueOperandForm(Expression)}
   * pass, so unsupported dialect value operators ({@code INCLUDES},
   * {@code EXCLUDES}, {@code IS NORMALIZED}, the bitwise and shift operators,
   * {@code DIV}, {@code #}, {@code **}, user variables, sequence values,
   * {@code STRUCT}) are rejected as well.
   */
  @Override
  protected void checkIsNullExpression(IsNullExpression expression) {
    Expression left = expression.getLeftExpression();
    if (left instanceof IsBooleanExpression || left instanceof IsNullExpression
        || left instanceof IsUnknownExpression) {
      throw SqlExceptions
          .syntaxFailure("An IS NULL test cannot be applied to the result of another IS test; add parentheses");
    }
    if (!isValueOperandForm(left)) {
      throw SqlExceptions.syntaxFailure("An IS NULL test can only be applied to a value expression; add parentheses");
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
   * Reports whether an expression is a value form the 8.8 &lt;null predicate&gt;
   * may apply {@code IS [ NOT ] NULL} to. The check is deny-by-default: only the
   * forms listed here pass, so a parser upgrade that introduces a new expression
   * class fails safe instead of reopening the gap that repeatedly missing
   * predicate classes kept exposing.
   *
   * <p>
   * The list covers the value expression forms JParq evaluates or that carry no
   * evaluation of their own — column references, literals (including date, time,
   * timestamp, ODBC escape, and hex literals), the numeric and concatenation
   * operators with an evaluator branch, function calls, window functions,
   * {@code TRIM}, {@code EXTRACT}, {@code CONVERT}, SQL/JSON value functions,
   * parenthesized expressions and row constructors, scalar subqueries, CASE,
   * CAST, array constructors, {@code COLLATE}, and dynamic parameters — plus the
   * {@code MEMBER OF} and {@code MATCH ... AGAINST} dialect predicates, which
   * main already accepts at parse time and which #764 tracks. Dialect value
   * operators without an evaluator branch (the bitwise and shift operators,
   * {@code DIV}, {@code #}, {@code **}, {@code @x}, sequence values,
   * {@code STRUCT}, JSON aggregates, array element access) and every predicate
   * form are rejected, so they fail at prepare time instead of at evaluation.
   *
   * @param expression
   *          the left operand of an IS NULL test, or null when the position is
   *          unoccupied
   * @return whether the operand is a value form rather than a predicate or an
   *         unsupported expression
   */
  private static boolean isValueOperandForm(Expression expression) {
    return expression instanceof Column || expression instanceof StringValue || expression instanceof LongValue
        || expression instanceof DoubleValue || expression instanceof HexValue || expression instanceof BooleanValue
        || expression instanceof NullValue || expression instanceof DateValue || expression instanceof TimeValue
        || expression instanceof TimestampValue || expression instanceof DateTimeLiteralExpression
        || expression instanceof TimeKeyExpression || expression instanceof IntervalExpression
        || expression instanceof SignedExpression || expression instanceof JdbcParameter
        || expression instanceof JdbcNamedParameter || expression instanceof Addition
        || expression instanceof Subtraction || expression instanceof Multiplication || expression instanceof Division
        || expression instanceof Modulo || expression instanceof Concat || expression instanceof Function
        || expression instanceof TrimFunction || expression instanceof ExtractExpression
        || expression instanceof AnalyticExpression || expression instanceof TranscodingFunction
        || expression instanceof JsonFunction || expression instanceof ParenthesedExpressionList
        || expression instanceof ParenthesedSelect || expression instanceof CaseExpression
        || expression instanceof CastExpression || expression instanceof ArrayConstructor
        || expression instanceof CollateExpression || expression instanceof MemberOfExpression
        || expression instanceof FullTextSearch;
  }
}
