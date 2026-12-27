package se.alipsa.jparq.engine;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import net.sf.jsqlparser.expression.Alias;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.TranscodingFunction;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.FromItem;
import net.sf.jsqlparser.statement.select.Join;
import net.sf.jsqlparser.statement.select.ParenthesedFromItem;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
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
   * The scope a column reference inside a nested query resolves to.
   */
  public enum Resolution {
    /** A nested query or one of its ancestors declares the reference. */
    LOCAL,
    /** The outermost query declares the reference, making it correlated. */
    CORRELATED,
    /**
     * The declaring scope is unknown, so the reference's origin is undetermined.
     */
    UNRESOLVED
  }

  /**
   * A column reference together with its query-scope nesting and how it resolves
   * across scopes.
   *
   * @param column
   *          the referenced column
   * @param nested
   *          whether the reference appears inside a nested query within the
   *          inspected expression
   * @param resolution
   *          how the reference resolves across scopes;
   *          {@link Resolution#UNRESOLVED} for a reference outside any nested
   *          query
   */
  public record ScopedColumnReference(Column column, boolean nested, Resolution resolution) {
  }

  /**
   * One visible query scope on the reference stack: the query itself plus the
   * table qualifiers and normalized column names its FROM inputs declare.
   *
   * @param target
   *          the scope's query, or null for the inspected query's own scope
   * @param qualifiers
   *          mutable set of normalized table qualifiers the scope declares
   * @param columns
   *          normalized column names the scope declares, or null when unknown
   * @param outermost
   *          whether the scope belongs to the inspected query itself
   */
  private record Scope(Select target, Set<String> qualifiers, Set<String> columns, boolean outermost) {
  }

  /**
   * Collects column references including those inside nested queries, resolving
   * each nested reference against the query scopes visible to it. The inspected
   * query forms the outermost scope, so a nested reference resolved to that scope
   * is correlated to the enclosing query, while a reference owned by a nested
   * scope or its ancestors is local. A reference whose declaring scope cannot be
   * determined resolves to {@link Resolution#UNRESOLVED}.
   *
   * @param expression
   *          expression to inspect, or null
   * @param outerColumns
   *          normalized column names the outermost scope declares, or null when
   *          unknown
   * @param outerQualifiers
   *          normalized table names and aliases the outermost scope declares
   * @param scopeColumns
   *          resolver returning the normalized names a nested query scope
   *          declares through its FROM inputs, or null when unavailable
   * @return the references in visitation order, never null
   */
  public static List<ScopedColumnReference> referencesAcrossScopes(Expression expression, Set<String> outerColumns,
      Set<String> outerQualifiers, Function<Select, Set<String>> scopeColumns) {
    if (expression == null) {
      return List.of();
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
          references.add(new ScopedColumnReference(column, false, Resolution.UNRESOLVED));
        }
        return null;
      }
    });
    if (subqueries.isEmpty()) {
      return List.copyOf(references);
    }
    // The inspected query is the outermost scope; each nested query pushes a
    // scope while its references are resolved at visit time.
    Deque<Scope> scopes = new ArrayDeque<>();
    scopes.push(new Scope(null, outerQualifiers, outerColumns, true));
    JSqlParserSupport.StatementExpressionVisitor collector = new JSqlParserSupport.StatementExpressionVisitor() {
      @Override
      public <S> Void visit(Column column, S context) {
        if (!SqlParser.isTimeKeyword(column.getColumnName())) {
          references.add(new ScopedColumnReference(column, true, resolve(scopes, column)));
        }
        return null;
      }

      @Override
      protected void visitQuery(Select select, Runnable traversal) {
        // A parenthesized select visits its inner query again; resolving one
        // scope once keeps each reference visited exactly once.
        Select target = select instanceof ParenthesedSelect parenthesed ? parenthesed.getSelect() : select;
        Scope current = scopes.peek();
        if (current != null && current.target() == target) {
          traversal.run();
          return;
        }
        scopes.push(new Scope(target, fromQualifiers(target), declareColumns(scopeColumns, target), false));
        try {
          traversal.run();
        } finally {
          scopes.pop();
        }
      }

      @Override
      protected void inspectTable(Table table) {
        // A safety net for table sources the visit-time collection did not
        // cover; the outermost scope belongs to the caller and stays intact.
        Scope current = scopes.peek();
        if (current != null && !current.outermost()) {
          registerTableQualifier(current.qualifiers(), table);
        }
      }
    };
    for (Select subquery : subqueries) {
      JSqlParserSupport.visitExpressions(subquery, collector);
    }
    return List.copyOf(references);
  }

  /**
   * Resolves a reference against the scope stack, innermost scope first.
   *
   * @param scopes
   *          the visible scopes, innermost first
   * @param column
   *          the referenced column
   * @return how the reference resolves across scopes
   */
  private static Resolution resolve(Deque<Scope> scopes, Column column) {
    String qualifier = writtenQualifier(column);
    if (qualifier != null) {
      for (Scope scope : scopes) {
        if (scope.qualifiers().contains(qualifier)) {
          return scope.outermost() ? Resolution.CORRELATED : Resolution.LOCAL;
        }
      }
      return Resolution.UNRESOLVED;
    }
    String name = Identifier.lookupKey(column.getColumnName());
    for (Scope scope : scopes) {
      if (scope.columns() == null) {
        // An inner scope with unknown columns may declare the name; its
        // origin stays undetermined.
        return Resolution.UNRESOLVED;
      }
      if (scope.columns().contains(name)) {
        return scope.outermost() ? Resolution.CORRELATED : Resolution.LOCAL;
      }
    }
    return Resolution.UNRESOLVED;
  }

  /**
   * Returns the normalized qualifier written on a column reference, or null when
   * it is unqualified.
   *
   * @param column
   *          the referenced column
   * @return the normalized alias or table qualifier, or null when unqualified
   */
  private static String writtenQualifier(Column column) {
    String qualifier = SqlParser.extractQualifier(column);
    return qualifier == null ? null : SqlParser.orderingIdentifier(qualifier);
  }

  /**
   * Resolves the columns a nested query scope declares through its FROM inputs.
   *
   * @param scopeColumns
   *          the resolver, possibly null
   * @param target
   *          the scope's query
   * @return normalized names, or null when unknown
   */
  private static Set<String> declareColumns(Function<Select, Set<String>> scopeColumns, Select target) {
    return scopeColumns == null ? null : scopeColumns.apply(target);
  }

  /**
   * Collects the normalized qualifiers a query's FROM inputs declare. An aliased
   * table is referenced by its alias alone, an unaliased one by its name; a
   * derived table, VALUES list, or table function is referenced by its alias
   * alone, and an inner alias shadows an outer alias of the same name.
   *
   * @param target
   *          the scope's query
   * @return normalized qualifiers, never null
   */
  private static Set<String> fromQualifiers(Select target) {
    Set<String> qualifiers = new LinkedHashSet<>();
    if (target instanceof PlainSelect plain) {
      collectFromQualifiers(plain.getFromItem(), qualifiers);
      collectJoinQualifiers(plain.getJoins(), qualifiers);
    }
    return qualifiers;
  }

  /**
   * Collects the qualifiers a FROM input and its join operands declare.
   *
   * @param item
   *          the FROM input, possibly null
   * @param into
   *          receiver for the normalized qualifiers
   */
  private static void collectFromQualifiers(FromItem item, Set<String> into) {
    if (item instanceof Table table) {
      registerTableQualifier(into, table);
    } else if (item instanceof ParenthesedFromItem group) {
      registerAliasQualifier(into, group);
      collectFromQualifiers(group.getFromItem(), into);
      collectJoinQualifiers(group.getJoins(), into);
    } else if (item != null) {
      registerAliasQualifier(into, item);
    }
  }

  /**
   * Registers a non-table input's alias as a qualifier: a derived table, a
   * parenthesized VALUES list, or a table function is referenced by its alias
   * alone, and an inner alias shadows an enclosing alias of the same name.
   *
   * @param into
   *          receiver for the normalized qualifier
   * @param item
   *          the input whose alias is registered, not null
   */
  private static void registerAliasQualifier(Set<String> into, FromItem item) {
    Alias alias = item.getAlias();
    if (alias != null) {
      registerQualifier(into, alias.getName());
    }
  }

  /**
   * Collects the qualifiers a list of join operands declares.
   *
   * @param joins
   *          the joins, possibly null
   * @param into
   *          receiver for the normalized qualifiers
   */
  private static void collectJoinQualifiers(List<Join> joins, Set<String> into) {
    if (joins != null) {
      for (Join join : joins) {
        if (join != null) {
          collectFromQualifiers(join.getFromItem(), into);
        }
      }
    }
  }

  /**
   * Registers one table source's qualifier: an aliased table by its alias alone,
   * an unaliased one by its name.
   *
   * @param into
   *          receiver for the normalized qualifier
   * @param table
   *          the table source
   */
  private static void registerTableQualifier(Set<String> into, Table table) {
    Alias alias = table.getAlias();
    String name = alias != null && alias.getName() != null && !alias.getName().isBlank()
        ? alias.getName()
        : table.getName();
    registerQualifier(into, name);
  }

  /**
   * Registers one qualifier name, ignoring blank names.
   *
   * @param into
   *          receiver for the normalized qualifier
   * @param name
   *          the raw qualifier name, possibly null
   */
  private static void registerQualifier(Set<String> into, String name) {
    if (name == null || name.isBlank()) {
      return;
    }
    String normalized = SqlParser.orderingIdentifier(name);
    if (normalized != null && !normalized.isEmpty()) {
      into.add(normalized);
    }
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
      public <S> Void visit(ParenthesedSelect select, S context) {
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
