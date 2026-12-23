package se.alipsa.jparq.engine;

import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.statement.select.AllTableColumns;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.ParenthesedFromItem;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.TableFunction;
import net.sf.jsqlparser.statement.select.Values;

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
final class NonStandardSyntaxValidation {

  /** Prevents utility class instantiation. */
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
    visitSelect(query);
  }

  /**
   * Checks the query's own clauses, then descends into CTE bodies, set-operation
   * branches, and values rows.
   *
   * @param query
   *          query to inspect
   */
  private static void visitSelect(Select query) {
    if (query.getWithItemsList() != null) {
      for (var item : query.getWithItemsList()) {
        visitSelect(item.getSelect());
      }
    }
    if (query instanceof ParenthesedSelect nested) {
      visitSelect(nested.getSelect());
    } else if (query instanceof SetOperationList set) {
      set.getSelects().forEach(NonStandardSyntaxValidation::visitSelect);
      if (set.getOrderByElements() != null) {
        set.getOrderByElements().forEach(key -> visitExpression(key.getExpression()));
      }
    } else if (query instanceof Values values) {
      visitExpression(values.getExpressions());
    } else if (query instanceof PlainSelect plain) {
      visitPlainSelect(plain);
    }
  }

  /**
   * Rejects a FROM-first query specification, then checks the projection, inputs,
   * and clause expressions of a SELECT body.
   *
   * @param query
   *          SELECT body to inspect
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the body starts with FROM
   */
  private static void visitPlainSelect(PlainSelect query) {
    if (query.isFromFirst() || query.getSelectItems() == null) {
      throw SqlExceptions
          .syntaxFailure("A query specification must start with SELECT; the FROM-first form is not supported");
    }
    visitInput(query.getFromItem());
    if (query.getJoins() != null) {
      for (var join : query.getJoins()) {
        visitInput(join.getFromItem());
        join.getOnExpressions().forEach(NonStandardSyntaxValidation::visitExpression);
      }
    }
    query.getSelectItems().forEach(item -> {
      if (!(item.getExpression() instanceof AllTableColumns)) {
        visitExpression(item.getExpression());
      }
    });
    visitExpression(query.getWhere());
    visitExpression(query.getPreWhere());
    visitExpression(query.getHaving());
    visitExpression(query.getQualify());
    if (query.getGroupBy() != null) {
      visitExpression(query.getGroupBy().getGroupByExpressionList());
      if (query.getGroupBy().getGroupingSets() != null) {
        query.getGroupBy().getGroupingSets().forEach(NonStandardSyntaxValidation::visitExpression);
      }
    }
    if (query.getOrderByElements() != null) {
      query.getOrderByElements().forEach(key -> visitExpression(key.getExpression()));
    }
    if (query.getDistinct() != null && query.getDistinct().getOnSelectItems() != null) {
      query.getDistinct().getOnSelectItems().forEach(item -> visitExpression(item.getExpression()));
    }
    if (query.getWindowDefinitions() != null) {
      query.getWindowDefinitions()
          .forEach(window -> window.getAllExpressions().forEach(NonStandardSyntaxValidation::visitExpression));
    }
  }

  /**
   * Checks a FROM input: nested queries and the joins of grouped inputs.
   *
   * @param input
   *          FROM input, or null for a table-free query
   */
  private static void visitInput(FromItem input) {
    if (input == null) {
      return;
    }
    if (input instanceof ParenthesedSelect nested) {
      visitSelect(nested);
    } else if (input instanceof ParenthesedFromItem group) {
      visitInput(group.getFromItem());
      if (group.getJoins() != null) {
        for (var join : group.getJoins()) {
          visitInput(join.getFromItem());
          join.getOnExpressions().forEach(NonStandardSyntaxValidation::visitExpression);
        }
      }
    } else if (input instanceof TableFunction function) {
      visitExpression(function.getFunction());
    }
  }

  /**
   * Visits an expression with nested query scope boundaries, rejecting doubled
   * unary signs and the {@code ==} operator anywhere in the expression tree.
   *
   * @param expression
   *          expression to inspect, or null
   */
  private static void visitExpression(Expression expression) {
    if (expression == null) {
      return;
    }
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Select nested, S context) {
        visitSelect(nested);
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(ParenthesedSelect nested, S context) {
        return visit((Select) nested, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(AnyComparisonExpression comparison, S context) {
        visitSelect(comparison.getSelect());
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(SignedExpression signed, S context) {
        if (signed.getExpression() instanceof SignedExpression) {
          throw SqlExceptions
              .syntaxFailure("At most one sign may precede a numeric value; nest signs with parentheses");
        }
        return super.visit(signed, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(EqualsTo comparison, S context) {
        if ("==".equals(comparison.getStringExpression())) {
          throw SqlExceptions.syntaxFailure("The == operator is not a valid comparison operator; use =");
        }
        return super.visit(comparison, context);
      }
    }, null);
  }
}
