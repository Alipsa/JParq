package se.alipsa.jparq.engine;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.AnyType;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.ComparisonOperator;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsDistinctExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.Schema;
import se.alipsa.jparq.engine.TemporalOperands.Operand;
import se.alipsa.jparq.helper.JdbcTypeMapper;

/**
 * Evaluates row predicates with fieldwise equality and lexicographic ordering.
 */
public final class RowPredicates {
  /** Prevents utility class instantiation. */
  private RowPredicates() {
  }

  /**
   * Finds the fields of an explicit row constructor, preserving scalar arrays.
   *
   * @param expression
   *          operand to inspect
   * @return row fields, or null for a scalar or subquery
   */
  public static ExpressionList<?> fields(Expression expression) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    if (unwrapped instanceof ExpressionList<?> list) {
      return list;
    }
    if (unwrapped instanceof net.sf.jsqlparser.expression.Function function
        && "ROW".equalsIgnoreCase(function.getName())) {
      return function.getParameters();
    }
    return null;
  }

  /**
   * Identifies predicates requiring row-aware operand evaluation.
   *
   * @param expression
   *          predicate to inspect
   * @return whether the shared row evaluator handles this predicate
   */
  public static boolean handles(Expression expression) {
    if (expression instanceof IsNullExpression isNull) {
      return fields(isNull.getLeftExpression()) != null
          || ExpressionEvaluator.unwrapParenthesis(isNull.getLeftExpression()) instanceof Select;
    }
    if (expression instanceof InExpression in) {
      return fields(in.getLeftExpression()) != null
          || ExpressionEvaluator.unwrapParenthesis(in.getLeftExpression()) instanceof Select;
    }
    if (expression instanceof Between between) {
      return fields(between.getLeftExpression()) != null
          || ExpressionEvaluator.unwrapParenthesis(between.getLeftExpression()) instanceof Select;
    }
    if (expression instanceof BinaryExpression binary
        && (expression instanceof ComparisonOperator || expression instanceof IsDistinctExpression)) {
      Expression left = ExpressionEvaluator.unwrapParenthesis(binary.getLeftExpression());
      Expression right = ExpressionEvaluator.unwrapParenthesis(binary.getRightExpression());
      return fields(left) != null || fields(right) != null || left instanceof Select || right instanceof Select;
    }
    return false;
  }

  /**
   * Evaluates a predicate in either a row or aggregate context.
   *
   * @param expression
   *          predicate selected by {@link #handles(Expression)}
   * @param scalars
   *          evaluates individual fields with their source declarations
   * @param subqueries
   *          executes subqueries in the current correlation scope
   * @param compare
   *          compares individual fields, returning null for UNKNOWN
   * @param resolvedDegrees
   *          resolves a value-list candidate subquery's degree with the
   *          prepare-time source lookup, returning null for a candidate that
   *          preparation could not resolve
   * @param columnCounts
   *          resolves a value-list candidate subquery's degree with the static
   *          lookup prepare-time validation uses, extended with UNNEST widths and
   *          the executor's outer scope, without running it; null marks a
   *          candidate whose degree no static lookup can resolve
   * @return SQL truth value, including null for UNKNOWN
   * @throws IllegalArgumentException
   *           for unequal degrees, row cardinality violations, or an IN right
   *           operand that is neither a table subquery nor a parenthesized value
   *           list
   */
  public static Boolean evaluate(Expression expression, Function<Expression, Operand> scalars,
      Function<Select, SubqueryExecutor.SubqueryResult> subqueries, BiFunction<Operand, Operand, Integer> compare,
      Function<Select, Integer> resolvedDegrees, Function<Select, Integer> columnCounts) {
    var evaluator = new Evaluator(scalars, subqueries, compare, resolvedDegrees, columnCounts);
    if (expression instanceof IsNullExpression isNull) {
      // 8.8 GR 2b: mixed NULL/non-NULL rows satisfy neither null predicate.
      return evaluator.row(isNull.getLeftExpression()).stream()
          .allMatch(field -> isNull.isNot() ? field.value() != null : field.value() == null);
    }
    if (expression instanceof InExpression in) {
      List<Operand> left = evaluator.row(in.getLeftExpression());
      Expression right = ExpressionEvaluator.unwrapParenthesis(in.getRightExpression());
      Boolean result;
      if (right instanceof Select select) {
        result = evaluator.quantify(left, evaluator.table(select, left.size()).iterator(), "=", false, false);
      } else if (in.getRightExpression() instanceof ExpressionList<?> list) {
        // Candidates are pulled on demand, so a decisive comparison skips the
        // remaining entries; see listCandidates for the candidates whose degree
        // preparation could not resolve and are checked up front.
        result = evaluator.quantify(left, evaluator.listCandidates(left.size(), list), "=", false, false);
      } else {
        // 8.4 <in predicate value> admits only a table subquery or a
        // parenthesized in value list; a bare operand is a syntax error, not
        // an empty candidate set. A source without rows never evaluates the
        // predicate, so the prepare-time rejection of bare operands stays with
        // issue 769.
        throw SqlExceptions.syntaxFailure("IN right operand must be a table subquery or a parenthesized value list: "
            + SqlExceptions.describe(in.getRightExpression()));
      }
      return in.isNot() ? SqlTruth.not(result) : result;
    }
    if (expression instanceof Between between) {
      List<Operand> row = evaluator.row(between.getLeftExpression());
      Boolean result = SqlTruth.and(
          evaluator.compare(row, evaluator.row(between.getBetweenExpressionStart(), row.size()), ">="),
          evaluator.compare(row, evaluator.row(between.getBetweenExpressionEnd(), row.size()), "<="));
      return between.isNot() ? SqlTruth.not(result) : result;
    }
    BinaryExpression binary = (BinaryExpression) expression;
    Expression left = ExpressionEvaluator.unwrapParenthesis(binary.getLeftExpression());
    Expression right = ExpressionEvaluator.unwrapParenthesis(binary.getRightExpression());
    boolean reversed = JSqlParserSupport.isQuantifiedOperand(left);
    Expression quantified = reversed ? left : right;
    if (quantified instanceof AnyComparisonExpression any) {
      List<Operand> row = evaluator.row(reversed ? right : left);
      return evaluator.quantify(row, evaluator.table(any.getSelect(), row.size()).iterator(),
          binary.getStringExpression(), any.getAnyType() == AnyType.ALL, reversed);
    }
    if (quantified instanceof net.sf.jsqlparser.expression.Function function
        && JSqlParserSupport.isQuantifiedOperand(function)) {
      // 8.9: a function quantifier ranges over the elements of its array operand.
      List<Operand> row = evaluator.row(reversed ? right : left, 1);
      requireDegree(row.size(), 1);
      List<List<Operand>> candidates = evaluator.arrayTable(function);
      return candidates == null
          ? null
          : evaluator.quantify(row, candidates.iterator(), binary.getStringExpression(),
              "ALL".equalsIgnoreCase(function.getName()), reversed);
    }
    List<Operand> leftRow = evaluator.row(left, declaredDegree(right));
    List<Operand> rightRow = evaluator.row(right, leftRow.size());
    if (binary instanceof IsDistinctExpression distinct) {
      requireDegree(leftRow.size(), rightRow.size());
      boolean different = false;
      for (int i = 0; i < leftRow.size(); i++) {
        Operand a = leftRow.get(i);
        Operand b = rightRow.get(i);
        different |= a.value() == null || b.value() == null
            ? a.value() != b.value()
            : !Integer.valueOf(0).equals(compare.apply(a, b));
      }
      return distinct.isNot() != different;
    }
    return evaluator.compare(leftRow, rightRow, binary.getStringExpression());
  }

  /**
   * Enforces the degree rule even for empty subqueries and skipped candidates.
   *
   * @param expected
   *          predicand degree
   * @param actual
   *          candidate degree
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unequal degrees
   */
  public static void requireDegree(int expected, int actual) {
    if (expected != actual) {
      throw SqlExceptions.syntaxFailure("Row predicate degree mismatch: " + expected + " versus " + actual);
    }
  }

  /**
   * Resolves an explicit predicand degree before a subquery is executed.
   *
   * @param expression
   *          predicand to inspect
   * @return degree, or null when subquery metadata is required
   */
  private static Integer declaredDegree(Expression expression) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    ExpressionList<?> fields = fields(unwrapped);
    if (unwrapped instanceof Select) {
      return null;
    }
    return fields == null ? 1 : fields.size();
  }

  /**
   * Supplies execution-context callbacks without duplicating row semantics.
   *
   * @param scalars
   *          evaluates scalar fields
   * @param subqueries
   *          executes predicate subqueries
   * @param fields
   *          compares typed scalar fields
   * @param resolvedDegrees
   *          resolves a value-list candidate subquery's degree with the
   *          prepare-time source lookup; null marks a candidate that preparation
   *          could not resolve
   * @param columnCounts
   *          resolves a value-list candidate subquery's degree with the static
   *          lookup prepare-time validation uses, extended with UNNEST widths and
   *          the executor's outer scope, without running it; null marks a
   *          candidate whose degree no static lookup can resolve
   */
  private record Evaluator(Function<Expression, Operand> scalars,
      Function<Select, SubqueryExecutor.SubqueryResult> subqueries, BiFunction<Operand, Operand, Integer> fields,
      Function<Select, Integer> resolvedDegrees, Function<Select, Integer> columnCounts) {
    /**
     * Resolves one row, enforcing row-subquery cardinality (7.15 GR 2).
     *
     * @param expression
     *          row or scalar expression
     * @return ordered fields, with NULL fields for an empty row subquery
     */
    private List<Operand> row(Expression expression) {
      return row(expression, null);
    }

    /**
     * Checks a known opposite degree before row-subquery cardinality.
     *
     * @param expression
     *          predicand to evaluate
     * @param expected
     *          opposite degree, or null when unknown
     * @return ordered typed fields
     */
    private List<Operand> row(Expression expression, Integer expected) {
      Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
      if (unwrapped instanceof Select select) {
        var result = subqueries.apply(select);
        if (expected != null) {
          requireDegree(expected, result.columnLabels().size());
        }
        if (result.rows().size() > 1) {
          throw SqlExceptions.scalarCardinalityFailure();
        }
        List<Object> values = result.rows().isEmpty()
            ? Collections.nCopies(result.columnLabels().size(), null)
            : result.rows().getFirst();
        return operands(values, result);
      }
      ExpressionList<?> expressions = RowPredicates.fields(unwrapped);
      return expressions == null ? List.of(scalars.apply(unwrapped)) : expressions.stream().map(this::row).map(row -> {
        requireDegree(1, row.size());
        return row.getFirst();
      }).toList();
    }

    /**
     * Materializes table candidates after checking the declared degree.
     *
     * @param select
     *          table subquery
     * @param degree
     *          expected degree
     * @return ordered candidate rows
     */
    private List<List<Operand>> table(Select select, int degree) {
      var result = subqueries.apply(select);
      requireDegree(degree, result.columnLabels().size());
      return result.rows().stream().map(values -> operands(values, result)).toList();
    }

    /**
     * Evaluates parenthesized in value list candidates one at a time, so a decisive
     * comparison never evaluates the remaining candidates. A degree mismatch breaks
     * 8.4 SR 2 with 7.3 SR 1, which the evaluation-order freedom of 6.3.3.3 does
     * not excuse, so a candidate whose degree preparation could not resolve is
     * checked up front and its degree error fires even when an earlier candidate
     * decides. Candidates whose degree preparation resolved were validated during
     * preparation and stay lazy.
     *
     * @param degree
     *          predicand degree
     * @param list
     *          parenthesized in value list
     * @return iterator materializing each candidate on demand
     */
    private Iterator<List<Operand>> listCandidates(int degree, ExpressionList<?> list) {
      for (Expression candidate : list) {
        if (ExpressionEvaluator.unwrapParenthesis(candidate) instanceof Select select
            && resolvedDegrees.apply(select) == null) {
          checkUnresolvedDegree(degree, select);
        }
      }
      Iterator<? extends Expression> expressions = list.iterator();
      return new Iterator<>() {
        /** {@inheritDoc} */
        @Override
        public boolean hasNext() {
          return expressions.hasNext();
        }

        /** {@inheritDoc} */
        @Override
        public List<Operand> next() {
          Expression candidate = expressions.next();
          List<Operand> row = row(candidate);
          requireDegree(degree, row.size());
          return row;
        }
      };
    }

    /**
     * Checks the degree of a candidate whose preparation could not resolve it,
     * comparing the statically declared column count before any cardinality rule,
     * so the degree error (42000) wins over the row-count error (21000) and over an
     * execution failure: reading the count never runs the candidate. A degree
     * mismatch breaks the syntax rules of 8.4 SR 2 with 7.3 SR 1, which the
     * evaluation-order freedom of 6.3.3.3 does not excuse; only a candidate whose
     * degree no static lookup can resolve (an unresolved NATURAL JOIN source, an
     * unknown source) keeps the pull path's behavior, because there is then no
     * degree error to report.
     *
     * @param degree
     *          predicand degree
     * @param select
     *          subquery candidate whose declared column count the static lookup
     *          supplies
     */
    private void checkUnresolvedDegree(int degree, Select select) {
      Integer columns = columnCounts.apply(select);
      if (columns != null) {
        requireDegree(degree, columns);
      }
    }

    /**
     * Materializes degree-one candidates from a function ANY/SOME/ALL array
     * operand, mirroring the scalar quantifier rules.
     *
     * @param function
     *          quantified function operand
     * @return ordered candidate rows, or null for a null array (UNKNOWN)
     */
    private List<List<Operand>> arrayTable(net.sf.jsqlparser.expression.Function function) {
      if (function.getParameters() == null || function.getParameters().size() != 1) {
        throw new IllegalArgumentException("ANY/SOME/ALL requires exactly one array operand");
      }
      Operand array = scalars.apply(function.getParameters().getFirst());
      if (array.value() == null) {
        return null;
      }
      Iterable<?> values = TemporalOperands.elementsOf(array.value());
      if (values == null) {
        throw new IllegalArgumentException("ANY/SOME/ALL requires an array operand");
      }
      Schema declaration = JdbcTypeMapper.nonNullSchema(array.declaration());
      Schema element = declaration != null && declaration.getType() == Schema.Type.ARRAY
          ? declaration.getElementType()
          : null;
      List<List<Operand>> candidates = new ArrayList<>();
      for (Object value : values) {
        if (QuantifiedComparisons.isNonScalar(value)) {
          throw new IllegalArgumentException("ANY/SOME/ALL requires scalar candidate values");
        }
        candidates.add(List.of(new Operand(value, element)));
      }
      return candidates;
    }

    /**
     * Retains the available subquery source declaration.
     *
     * @param values
     *          materialized row fields
     * @param result
     *          subquery metadata
     * @return typed fields
     */
    private List<Operand> operands(List<Object> values, SubqueryExecutor.SubqueryResult result) {
      List<Operand> operands = new ArrayList<>();
      for (int i = 0; i < values.size(); i++) {
        operands.add(new Operand(values.get(i),
            i < result.fieldSchemas().size()
                ? result.fieldSchemas().get(i)
                : i == 0 ? result.projectionSchema() : null));
      }
      return operands;
    }

    /**
     * Combines field comparisons per 8.2 GR 1b(i).
     *
     * @param left
     *          left row
     * @param right
     *          right row
     * @param operator
     *          comparison operator
     * @return SQL truth value
     */
    private Boolean compare(List<Operand> left, List<Operand> right, String operator) {
      requireDegree(left.size(), right.size());
      boolean equality = "=".equals(operator) || "<>".equals(operator) || "!=".equals(operator);
      Boolean equal = true;
      for (int i = 0; i < left.size(); i++) {
        Integer comparison = fields.apply(left.get(i), right.get(i));
        if (equality) {
          equal = SqlTruth.and(equal, SqlComparisons.compare("=", comparison));
          if (Boolean.FALSE.equals(equal)) {
            break;
          }
        } else if (comparison == null || comparison != 0) {
          return SqlComparisons.compare(operator, comparison);
        }
      }
      return equality ? "=".equals(operator) ? equal : SqlTruth.not(equal) : SqlComparisons.compare(operator, 0);
    }

    /**
     * Reduces comparisons with SQL ANY/ALL truth identities (8.9 GR 2), pulling
     * candidates only until the result is decisive.
     *
     * @param row
     *          predicand
     * @param candidates
     *          candidate rows, evaluated on demand by the iterator
     * @param operator
     *          comparison operator
     * @param all
     *          whether ALL was specified
     * @param reversed
     *          whether the table is on the left
     * @return SQL truth value
     */
    private Boolean quantify(List<Operand> row, Iterator<List<Operand>> candidates, String operator, boolean all,
        boolean reversed) {
      Boolean result = all;
      while (candidates.hasNext()) {
        List<Operand> candidate = candidates.next();
        Boolean comparison = reversed ? compare(candidate, row, operator) : compare(row, candidate, operator);
        result = all ? SqlTruth.and(result, comparison) : SqlTruth.or(result, comparison);
        if (all ? Boolean.FALSE.equals(result) : Boolean.TRUE.equals(result)) {
          break;
        }
      }
      return result;
    }
  }
}
