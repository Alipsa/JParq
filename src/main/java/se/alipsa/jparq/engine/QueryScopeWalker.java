package se.alipsa.jparq.engine;

import java.util.List;
import net.sf.jsqlparser.expression.Alias;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.operators.arithmetic.Exponentiation;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.IsBooleanExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.IsUnknownExpression;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.AllTableColumns;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.Join;
import net.sf.jsqlparser.statement.select.ParenthesedFromItem;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SetOperationList;
import net.sf.jsqlparser.statement.select.TableFunction;
import net.sf.jsqlparser.statement.select.Values;

/**
 * Walks every query scope of a parsed statement and reports identifier
 * definitions and expression shapes to overridable hooks, so prepare-time
 * validations share one traversal of CTE bodies, set-operation branches, FROM
 * inputs, joins, clauses, and nested query scopes that execution might skip.
 *
 * <p>
 * Every identifier position is reported through
 * {@link #checkDefinition(String, String)}, every column reference through
 * {@link #checkColumnReference(Column)}, and every expression shape an
 * individual validation rejects through the {@code check} hook for that shape.
 * A hook that concerns a validation stays empty there, so a fix to the
 * traversal lands once for all validations built on this walker.
 */
abstract class QueryScopeWalker {

  /**
   * Creates a walker that reports to one validation's hooks.
   */
  QueryScopeWalker() {
  }

  /**
   * Walks every query scope in the statement, including nested scopes that
   * execution might skip.
   *
   * @param query
   *          parsed statement
   */
  final void walk(Select query) {
    visitSelect(query);
  }

  /**
   * Checks the query's own clauses, then descends into CTE bodies, set-operation
   * branches, and values rows. The ORDER BY, LIMIT, OFFSET, and FETCH clauses are
   * walked for every query shape, including the parenthesed selects and top-level
   * VALUES queries whose clauses execution might skip.
   *
   * @param query
   *          query to inspect
   */
  private void visitSelect(Select query) {
    if (query.getWithItemsList() != null) {
      for (var item : query.getWithItemsList()) {
        checkDefinition(item.getAliasName(), "common table expression name");
        if (item.getWithItemList() != null) {
          for (var column : item.getWithItemList()) {
            if (column.getExpression() instanceof Column columnName) {
              checkDefinition(columnName.getColumnName(), "common table expression column name");
            }
          }
        }
        visitSelect(item.getSelect());
      }
    }
    if (query instanceof ParenthesedSelect nested) {
      visitSelect(nested.getSelect());
    } else if (query instanceof SetOperationList set) {
      set.getSelects().forEach(this::visitSelect);
    } else if (query instanceof Values values) {
      visitExpression(values.getExpressions());
    } else if (query instanceof PlainSelect plain) {
      visitPlainSelect(plain);
    }
    visitQueryClauses(query);
  }

  /**
   * Walks the ORDER BY, LIMIT, OFFSET, and FETCH expressions a query carries on
   * the {@link Select} base class, so a nested scope's own clauses reach the
   * hooks like the clauses of a plain SELECT body.
   *
   * @param query
   *          query whose ORDER BY, LIMIT, OFFSET, and FETCH clauses to inspect
   */
  private void visitQueryClauses(Select query) {
    if (query.getOrderByElements() != null) {
      query.getOrderByElements().forEach(key -> visitExpression(key.getExpression()));
    }
    var limit = query.getLimit();
    if (limit != null) {
      visitExpression(limit.getRowCount());
      visitExpression(limit.getOffset());
    }
    if (query.getOffset() != null) {
      visitExpression(query.getOffset().getOffset());
    }
    if (query.getFetch() != null) {
      visitExpression(query.getFetch().getExpression());
    }
  }

  /**
   * Offers the query specification to the hooks, then checks the projection,
   * inputs, and clause expressions of a SELECT body.
   *
   * @param query
   *          SELECT body to inspect
   */
  private void visitPlainSelect(PlainSelect query) {
    checkQuerySpecification(query);
    visitInput(query.getFromItem());
    if (query.getJoins() != null) {
      query.getJoins().forEach(this::visitJoin);
    }
    if (query.getSelectItems() != null) {
      query.getSelectItems().forEach(item -> {
        checkDefinition(item.getAliasName(), "output column alias");
        if (item.getExpression() instanceof AllTableColumns wildcard) {
          // A qualified wildcard carries no expression; report its qualifier.
          checkTableQualifier(wildcard.getTable());
        } else {
          visitExpression(item.getExpression());
        }
      });
    }
    visitExpression(query.getWhere());
    visitExpression(query.getPreWhere());
    visitExpression(query.getHaving());
    visitExpression(query.getQualify());
    if (query.getGroupBy() != null) {
      visitExpression(query.getGroupBy().getGroupByExpressionList());
      if (query.getGroupBy().getGroupingSets() != null) {
        query.getGroupBy().getGroupingSets().forEach(this::visitExpression);
      }
    }
    if (query.getDistinct() != null && query.getDistinct().getOnSelectItems() != null) {
      query.getDistinct().getOnSelectItems().forEach(item -> visitExpression(item.getExpression()));
    }
    if (query.getWindowDefinitions() != null) {
      for (var window : query.getWindowDefinitions()) {
        checkDefinition(window.getWindowName(), "window name");
        checkDefinition(window.getBaseWindowName(), "window name");
        window.getAllExpressions().forEach(this::visitExpression);
      }
    }
  }

  /**
   * Checks a join's input, USING column names, and ON conditions.
   *
   * @param join
   *          join to inspect
   */
  private void visitJoin(Join join) {
    visitInput(join.getFromItem());
    if (join.getUsingColumns() != null) {
      for (var column : join.getUsingColumns()) {
        checkDefinition(column.getColumnName(), "join USING column name");
      }
    }
    join.getOnExpressions().forEach(this::visitExpression);
  }

  /**
   * Checks a FROM input: nested queries including values rows, grouped inputs
   * with joins, table functions, table names, and every alias the input carries,
   * including its column list.
   *
   * @param input
   *          FROM input, or null for a table-free query
   */
  private void visitInput(FromItem input) {
    if (input == null) {
      return;
    }
    if (input instanceof Select nested) {
      // ParenthesedSelect, LateralSubSelect, and Values rows in FROM position.
      visitSelect(nested);
    } else if (input instanceof ParenthesedFromItem group) {
      visitInput(group.getFromItem());
      if (group.getJoins() != null) {
        group.getJoins().forEach(this::visitJoin);
      }
    } else if (input instanceof TableFunction function) {
      visitExpression(function.getFunction());
    }
    Alias alias = input.getAlias();
    if (alias != null) {
      checkDefinition(alias.getName(), "alias");
      if (alias.getAliasColumns() != null) {
        for (Alias.AliasColumn column : alias.getAliasColumns()) {
          checkDefinition(column.name, "derived table column name");
        }
      }
    }
    if (input instanceof Table table) {
      checkDefinition(table.getName(), "table name");
      checkDefinition(table.getSchemaName(), "schema name");
    }
  }

  /**
   * Visits an expression with nested query scope boundaries, reporting each
   * expression shape to the hooks.
   *
   * @param expression
   *          expression to inspect, or null
   */
  private void visitExpression(Expression expression) {
    if (expression == null) {
      return;
    }
    expression.accept(new ScopeVisitor(), null);
  }

  /**
   * Offers a query specification to the validation before its clauses are walked.
   *
   * @param query
   *          SELECT body whose specification shape may be inspected
   */
  protected void checkQuerySpecification(PlainSelect query) {
    // Subclasses may reject query specifications the standard forbids.
  }

  /**
   * Reports one identifier the query defines or references.
   *
   * @param raw
   *          identifier text as the parser preserved it, including any quote
   *          characters, or null when the position is unoccupied
   * @param position
   *          human-readable name of the identifier position
   */
  protected void checkDefinition(String raw, String position) {
    // Subclasses may inspect identifier definitions and references.
  }

  /**
   * Reports a column reference with its table qualifier.
   *
   * @param column
   *          column reference to inspect
   */
  protected void checkColumnReference(Column column) {
    // Subclasses may inspect column references.
  }

  /**
   * Reports each part of a table qualifier (the table and schema names of a
   * qualified column reference, of a qualified wildcard projection, or of a
   * qualified wildcard nested inside an expression) as a column qualifier.
   *
   * @param table
   *          qualified table reference, or null when the position carries no
   *          qualifier
   */
  protected void checkTableQualifier(Table table) {
    if (table == null) {
      return;
    }
    List<String> parts = table.getNameParts();
    if (parts != null && !parts.isEmpty()) {
      parts.forEach(part -> checkDefinition(part, "column qualifier"));
    } else {
      checkDefinition(table.getName(), "column qualifier");
      checkDefinition(table.getSchemaName(), "column qualifier");
    }
  }

  /**
   * Reports a signed expression.
   *
   * @param signed
   *          signed expression to inspect
   */
  protected void checkSignedExpression(SignedExpression signed) {
    // Subclasses may reject invalid sign nesting.
  }

  /**
   * Reports a double literal node, the parser form of a numeric literal with a
   * period or an exponent.
   *
   * @param literal
   *          double literal to inspect
   */
  protected void checkDoubleValue(DoubleValue literal) {
    // Subclasses may inspect the value of numeric literals.
  }

  /**
   * Reports an equals comparison.
   *
   * @param comparison
   *          equals comparison to inspect
   */
  protected void checkEqualsTo(EqualsTo comparison) {
    // Subclasses may reject non-standard equality operators.
  }

  /**
   * Reports an exponentiation expression.
   *
   * @param exponentiation
   *          exponentiation expression to inspect
   */
  protected void checkExponentiation(Exponentiation exponentiation) {
    // Subclasses may reject non-standard exponentiation operators.
  }

  /**
   * Reports an IS [ NOT ] truth-value test.
   *
   * @param expression
   *          boolean test to inspect
   */
  protected void checkIsBooleanExpression(IsBooleanExpression expression) {
    // Subclasses may reject chained boolean tests.
  }

  /**
   * Reports an IS [ NOT ] NULL test.
   *
   * @param expression
   *          null test to inspect
   */
  protected void checkIsNullExpression(IsNullExpression expression) {
    // Subclasses may reject chained null tests.
  }

  /**
   * Reports an IS [ NOT ] UNKNOWN test.
   *
   * @param expression
   *          unknown test to inspect
   */
  protected void checkIsUnknownExpression(IsUnknownExpression expression) {
    // Subclasses may reject chained unknown tests.
  }

  /**
   * Expression visitor that routes nested query scopes back to the walker and
   * reports expression shapes to the hooks.
   */
  private class ScopeVisitor extends JSqlParserSupport.NamedArgumentVisitor {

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
    public <S> Void visit(AnalyticExpression analytic, S context) {
      checkDefinition(analytic.getWindowName(), "window name");
      // An inline window specification references an existing window through
      // its base window name, which the OVER w form carries on the analytic
      // expression itself.
      var definition = analytic.getWindowDefinition();
      if (definition != null) {
        checkDefinition(definition.getWindowName(), "window name");
        checkDefinition(definition.getBaseWindowName(), "window name");
      }
      return super.visit(analytic, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(Function function, S context) {
      // The 5.2 SR 26 rule applies to the <routine name> identifiers of a
      // function call, each part of a qualified or schema-qualified name.
      List<String> parts = function.getMultipartName();
      if (parts != null) {
        parts.forEach(part -> checkDefinition(part, "function name"));
      }
      return super.visit(function, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(Column column, S context) {
      checkColumnReference(column);
      return super.visit(column, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(AllTableColumns wildcard, S context) {
      // A wildcard nested in an expression (COUNT(t.*), ARRAY[t.*]) reaches
      // the qualifier check through the expression walk; the qualified
      // asterisk inside expressions is itself non-standard and stays
      // accepted for now (#767).
      checkTableQualifier(wildcard.getTable());
      return super.visit(wildcard, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(SignedExpression signed, S context) {
      checkSignedExpression(signed);
      return super.visit(signed, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(DoubleValue literal, S context) {
      checkDoubleValue(literal);
      return super.visit(literal, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(EqualsTo comparison, S context) {
      checkEqualsTo(comparison);
      return super.visit(comparison, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(Exponentiation exponentiation, S context) {
      checkExponentiation(exponentiation);
      return super.visit(exponentiation, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(IsBooleanExpression expression, S context) {
      checkIsBooleanExpression(expression);
      return super.visit(expression, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(IsNullExpression expression, S context) {
      checkIsNullExpression(expression);
      return super.visit(expression, context);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(IsUnknownExpression expression, S context) {
      checkIsUnknownExpression(expression);
      return super.visit(expression, context);
    }
  }
}
