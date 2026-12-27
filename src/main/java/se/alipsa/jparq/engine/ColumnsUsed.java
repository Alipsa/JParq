package se.alipsa.jparq.engine;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import net.sf.jsqlparser.expression.Alias;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.TranscodingFunction;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.Select;
/** Collects column names referenced by an expression. */
public final class ColumnsUsed {

  private ColumnsUsed() {
  }

  /**
   * Extract all column names referenced in a SQL {@code WHERE} expression.
   *
   * <p>
   * This method traverses the provided
   * {@link net.sf.jsqlparser.expression.Expression} tree and collects the names
   * of all {@link net.sf.jsqlparser.schema.Column} instances that appear in the
   * expression. The returned set preserves the order in which the columns are
   * first encountered.
   *
   * <p>
   * It is typically used for projection pushdown or other optimizations where it
   * is necessary to know which columns are actually used in a query filter.
   *
   * <p>
   * <b>Example:</b>
   * 
   * <pre>{@code
   * Expression where = CCJSqlParserUtil.parseCondExpression("age > 30 AND name = 'Alice'");
   * Set<String> cols = ColumnsUsed.inWhere(where);
   * // cols = ["age", "name"]
   * }</pre>
   *
   * @param where
   *          the expression (may be null)
   * @return set of column names referenced by the expression (empty if none)
   */
  public static Set<String> inWhere(Expression where) {
    return inWhere(where, name -> false);
  }

  /**
   * Extract all column names referenced in a SQL {@code WHERE} expression, using
   * visible source column names to resolve cast-style CONVERT arguments.
   *
   * @param where
   *          the expression (may be null)
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return set of column names referenced by the expression (empty if none)
   */
  public static Set<String> inWhere(Expression where, Predicate<String> schemaColumns) {
    return collect(where, true, schemaColumns);
  }

  /**
   * Collects column names in an expression without entering nested query scopes.
   *
   * @param expression
   *          expression to inspect, or null
   * @return column names belonging to the current query scope
   */
  public static Set<String> inScope(Expression expression) {
    return inScope(expression, name -> false);
  }

  /**
   * Collects column names in an expression without entering nested query scopes,
   * using visible source column names to resolve cast-style CONVERT arguments.
   *
   * @param expression
   *          expression to inspect, or null
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return column names belonging to the current query scope
   */
  public static Set<String> inScope(Expression expression, Predicate<String> schemaColumns) {
    return collect(expression, false, schemaColumns);
  }

  /**
   * Retains table qualifiers while collecting references in the current scope.
   *
   * @param expression
   *          expression to inspect, or null
   * @return column nodes without references inside nested queries
   */
  public static List<Column> referencesInScope(Expression expression) {
    return referencesInScope(expression, name -> false);
  }

  /**
   * Retains table qualifiers while collecting references in the current scope,
   * using visible source column names to resolve cast-style CONVERT arguments.
   *
   * @param expression
   *          expression to inspect, or null
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return column nodes without references inside nested queries
   */
  public static List<Column> referencesInScope(Expression expression, Predicate<String> schemaColumns) {
    List<Column> columns = new ArrayList<>();
    walk(expression, false, schemaColumns, columns::add);
    return List.copyOf(columns);
  }

  /**
   * A column reference together with its query-scope nesting.
   *
   * @param column
   *          the referenced column
   * @param nested
   *          whether the reference appears inside a nested query within the
   *          inspected expression
   */
  public record ScopedColumnReference(Column column, boolean nested) {
  }

  /**
   * Column references collected across nested query boundaries, together with the
   * table qualifiers those nested queries own.
   *
   * @param references
   *          the column references in visitation order
   * @param nestedQualifiers
   *          the raw table names and aliases owned by the nested queries; an
   *          aliased table is referenced by its alias alone, an unaliased one by
   *          its name
   */
  public record ScopedReferences(List<ScopedColumnReference> references, Set<String> nestedQualifiers) {
  }

  /**
   * Collects column references including those inside nested queries, tagging
   * each reference with its scope and recording the table qualifiers the nested
   * queries own. A qualified reference whose qualifier names one of those
   * qualifiers belongs to the nested query itself; other qualified references are
   * correlated references to the enclosing query.
   *
   * @param expression
   *          expression to inspect, or null
   * @return the references and the nested qualifiers, never null
   */
  public static ScopedReferences referencesAcrossScopes(Expression expression) {
    if (expression == null) {
      return new ScopedReferences(List.of(), Set.of());
    }
    List<ScopedColumnReference> references = new ArrayList<>();
    List<Select> subqueries = new ArrayList<>();
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Select select, S context) {
        // A select in an expression position is a nested query; collect it
        // separately and do not descend, so the enclosing scope's references
        // stay distinct from the nested query's own.
        subqueries.add(select);
        return null;
      }

      @Override
      public <S> Void visit(Column column, S context) {
        if (!SqlParser.isTimeKeyword(column.getColumnName())) {
          references.add(new ScopedColumnReference(column, false));
        }
        return null;
      }
    });
    Set<String> nestedQualifiers = new LinkedHashSet<>();
    for (Select subquery : subqueries) {
      collectNestedReferences(subquery, references, nestedQualifiers);
    }
    return new ScopedReferences(List.copyOf(references), nestedQualifiers);
  }

  /**
   * Collects the column references of one nested query into the shared list,
   * tagging them as nested, and records the table qualifiers the query and its
   * own nested queries own.
   *
   * @param subquery
   *          the nested query to traverse
   * @param into
   *          receiver for the nested references
   * @param qualifiers
   *          receiver for the qualifiers the nested query owns
   */
  private static void collectNestedReferences(Select subquery, List<ScopedColumnReference> into,
      Set<String> qualifiers) {
    JSqlParserSupport.visitExpressions(subquery, new JSqlParserSupport.StatementExpressionVisitor() {
      @Override
      public <S> Void visit(Column column, S context) {
        if (!SqlParser.isTimeKeyword(column.getColumnName())) {
          into.add(new ScopedColumnReference(column, true));
        }
        return null;
      }

      @Override
      protected void inspectTable(Table table) {
        // An aliased table is referenced by its alias alone, an unaliased one
        // by its name.
        Alias alias = table.getAlias();
        if (alias != null && alias.getName() != null && !alias.getName().isBlank()) {
          qualifiers.add(alias.getName());
        } else if (table.getName() != null && !table.getName().isBlank()) {
          qualifiers.add(table.getName());
        }
      }
    });
  }

  /**
   * Walks an expression with the requested query-scope boundary.
   *
   * @param where
   *          expression to inspect
   * @param includeSubqueries
   *          whether nested query expressions should be visited
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return referenced column names
   */
  private static Set<String> collect(Expression where, boolean includeSubqueries, Predicate<String> schemaColumns) {
    LinkedHashSet<String> cols = new LinkedHashSet<>();
    walk(where, includeSubqueries, schemaColumns, column -> cols.add(column.getColumnName()));
    return cols;
  }

  /**
   * Visits columns with an explicit query-scope boundary.
   *
   * @param where
   *          expression to inspect
   * @param includeSubqueries
   *          whether nested expressions should be visited
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @param consumer
   *          receiver for each column reference
   */
  private static void walk(Expression where, boolean includeSubqueries, Predicate<String> schemaColumns,
      Consumer<Column> consumer) {
    if (where == null) {
      return;
    }
    var walker = new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Select select, S context) {
        return includeSubqueries ? super.visit(select, context) : null;
      }

      @Override
      public <S> Void visit(net.sf.jsqlparser.statement.select.ParenthesedSelect select, S context) {
        return includeSubqueries ? super.visit(select, context) : null;
      }

      @Override
      public <S> Void visit(Column column, S context) {
        if (!SqlParser.isTimeKeyword(column.getColumnName())) {
          consumer.accept(column);
        }
        return null;
      }

      @Override
      public <S> Void visit(TranscodingFunction convert, S context) {
        SqlParser.ConvertProcessingResult result = SqlParser.analyzeConvertFunction(convert, schemaColumns);
        if (result.syntheticColumnName() != null) {
          consumer.accept(new Column(result.syntheticColumnName()));
          return null;
        }
        if (result.processInner() && convert != null) {
          Expression expr = convert.getExpression();
          if (expr != null) {
            expr.accept(this, context);
          }
        }
        return null;
      }
    };
    where.accept(walker);
  }
}
