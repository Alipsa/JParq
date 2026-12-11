package se.alipsa.jparq.engine.window;

import java.math.BigDecimal;
import java.math.MathContext;
import java.sql.JDBCType;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.AnalyticType;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.WindowElement;
import net.sf.jsqlparser.expression.WindowOffset;
import net.sf.jsqlparser.expression.WindowRange;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.AllColumns;
import net.sf.jsqlparser.statement.select.OrderByElement;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.PlainSelect;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.select.SelectItem;
import net.sf.jsqlparser.statement.select.SetOperationList;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.engine.CorrelationMappings;
import se.alipsa.jparq.engine.Identifier;
import se.alipsa.jparq.engine.JSqlParserSupport;
import se.alipsa.jparq.engine.OrderingUtil;
import se.alipsa.jparq.engine.RelationalKeys;
import se.alipsa.jparq.engine.SqlComparisons;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SqlParser;
import se.alipsa.jparq.engine.SubqueryExecutor;
import se.alipsa.jparq.engine.TemporalOperands.Operand;
import se.alipsa.jparq.engine.ValueExpressionEvaluator;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.IntervalType;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.LiteralConverter;

/**
 * Utility methods for planning and evaluating SQL window functions that appear
 * in SELECT lists.
 */
public final class WindowFunctions {

  /** Names that require OVER and cannot be used as scalar functions. */
  public static final Set<String> WINDOW_ONLY_FUNCTION_NAMES = Set.of("ROW_NUMBER", "RANK", "DENSE_RANK",
      "PERCENT_RANK", "CUME_DIST", "NTILE", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE");

  private static final Set<String> AGGREGATE_WINDOW_FUNCTION_NAMES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX");

  private static final Logger log = LoggerFactory.getLogger(WindowFunctions.class);

  private WindowFunctions() {
  }

  /**
   * Create a plan describing analytic window functions that require
   * pre-computation.
   *
   * @param expressions
   *          expressions present in the SELECT list
   * @return a window plan capturing supported analytic expressions or
   *         {@code null} when none are present
   * @throws IllegalArgumentException
   *           if an analytic function is unsupported or invalid; unsupported
   *           names and WITHIN GROUP clauses carry SQLState 42000 in the cause
   */
  public static WindowPlan plan(List<Expression> expressions) {
    if (expressions == null || expressions.isEmpty()) {
      return null;
    }
    WindowCollector collector = new WindowCollector();
    for (Expression expression : expressions) {
      if (expression == null) {
        continue;
      }
      expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
        @Override
        public <S> Void visit(AnalyticExpression analytic, S context) {
          registerAnalyticExpression(analytic, collector);
          return super.visit(analytic, context);
        }
      });
    }
    if (collector.isEmpty()) {
      return null;
    }
    return collector.toWindowPlan();
  }

  /**
   * Create a plan describing analytic window functions that require
   * pre-computation, scanning both the SELECT list and the ORDER BY expressions.
   * The standard permits window functions in ORDER BY, so they are planned
   * together with the SELECT list and evaluated before sorting.
   *
   * <p>
   * Window functions in clauses the standard does not permit, such as WHERE,
   * HAVING, GROUP BY, or a join ON condition, are rejected by
   * {@link #rejectDisallowedWindowClauses(Select)} during preparation, before
   * planning.
   * </p>
   *
   * <p>
   * A named window in an ORDER BY expression is rejected, because the planner
   * does not resolve WINDOW clause definitions and evaluating one would silently
   * return a wrong row order. {@link #rejectDisallowedWindowClauses(Select)}
   * rejects the direct form, and ORDER BY keys that name a SELECT-list named
   * window through a bare output alias or a positional reference, during
   * preparation; this method rejects the remaining keys whose binding to a named
   * window only becomes visible when the planner resolves ordering expressions,
   * such as an alias expanded inside an ordering expression. Named windows in the
   * SELECT list are otherwise planned as usual; their unresolved definitions are
   * tracked separately.
   * </p>
   *
   * @param select
   *          the parsed SELECT statement, or {@code null}
   * @return a window plan capturing supported analytic expressions or
   *         {@code null} when none are present
   * @throws IllegalArgumentException
   *           if an analytic function is unsupported or invalid, or an ORDER BY
   *           expression references a named window; unsupported names, WITHIN
   *           GROUP clauses, and named windows carry SQLState 42000 in the cause
   */
  public static WindowPlan planSelect(SqlParser.Select select) {
    if (select == null) {
      return null;
    }
    List<Expression> expressions = new ArrayList<>(select.expressions());
    for (SqlParser.OrderKey key : select.orderBy()) {
      if (key.expression() != null) {
        rejectNamedWindowIn(key.expression());
        expressions.add(key.expression());
      }
    }
    return plan(expressions);
  }

  /**
   * Rejects window functions in the clauses of a query that the SQL standard does
   * not permit, in every nested query scope the statement contains: WHERE,
   * HAVING, and GROUP BY expressions, the ON conditions of every join, including
   * nested join groups, VALUES rows and table-function arguments, which sit
   * outside any query specification's select list and ORDER BY, and the ORDER BY
   * of a set operation, including the parenthesized form, where the set result is
   * materialized before ordering and no scope can plan the window state. A plain
   * select's ORDER BY also rejects named windows, directly or through an ordering
   * key the planner binds to a SELECT-list named window. Subqueries in any clause
   * are visited as well, including ANY, ALL, and SOME operands whose subqueries
   * the default expression traversal does not descend into, so a disallowed
   * window in any subquery is rejected during preparation rather than only when
   * the subquery is executed. A nested query's own SELECT list and ORDER BY keep
   * their window functions, which that query plans. An aggregate with a WITHIN
   * GROUP or FILTER clause is not a window function and is left to the planner's
   * own diagnostics.
   *
   * @param query
   *          the parsed query whose clauses are inspected, or {@code null}
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a window function appears in a
   *           disallowed clause
   */
  public static void rejectDisallowedWindowClauses(Select query) {
    if (query == null) {
      return;
    }
    JSqlParserSupport.visitExpressions(query, new ClauseScopeVisitor());
  }

  /**
   * Rejects named-window references in an ORDER BY expression. A named window
   * references a WINDOW clause definition that the planner does not resolve, so
   * sorting by one would silently drop the definition's partition and ordering
   * and return a wrong row order. The walk stops at nested query scopes, whose
   * disallowed clauses the enclosing statement's clause-scope validation and the
   * scope's own planning handle.
   *
   * @param expression
   *          ORDER BY expression to inspect, or {@code null}
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a named window is referenced
   */
  private static void rejectNamedWindowIn(Expression expression) {
    String namedWindow = namedWindowIn(expression);
    if (namedWindow != null) {
      throw SqlExceptions.syntaxFailure("Named windows are not supported: " + namedWindow);
    }
  }

  /**
   * Rejects ORDER BY keys of a plain select that the planner binds to a
   * SELECT-list named window: a bare output name, which takes precedence over
   * input columns in the planner's ordering resolution, or a positional reference
   * that names the selected expression directly. A positional reference after a
   * wildcard select item is left to planning, because the wildcard's width is
   * only known once the input schema is bound and only planning can say whether
   * the position lands on the window. Both prepare-time forms are evaluated
   * against the unresolved named-window definition, so the rejection cannot wait
   * for the planning that a parameterized or time-dependent statement defers.
   * Output names declared twice with different expressions are skipped, because
   * the planner classifies those keys as ambiguous before binding them. Other
   * query shapes are outside this check: a parenthesized select's own ORDER BY is
   * accepted but not applied until #412 is fixed, and a set operation's ORDER BY
   * rejects window functions outright.
   *
   * @param query
   *          the query scope whose ORDER BY is visited, or null
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when an ordering key names a SELECT-list
   *           named window
   */
  private static void rejectNamedWindowOutputReferences(Select query) {
    if (!(query instanceof PlainSelect select) || select.getOrderByElements() == null) {
      return;
    }
    List<SelectItem<?>> items = select.getSelectItems();
    if (items == null || items.isEmpty()) {
      return;
    }
    Map<String, Expression> aliases = new HashMap<>();
    Set<String> contested = new HashSet<>();
    for (SelectItem<?> item : items) {
      if (item == null || item.getAlias() == null) {
        continue;
      }
      String key = Identifier.lookupKey(item.getAlias().getName());
      if (key == null) {
        continue;
      }
      Expression expression = item.getExpression();
      Expression previous = aliases.putIfAbsent(key, expression);
      if (previous != null && !String.valueOf(previous).equals(String.valueOf(expression))) {
        contested.add(key);
      }
    }
    for (OrderByElement element : select.getOrderByElements()) {
      Expression expression = element == null ? null : element.getExpression();
      String namedWindow = null;
      if (expression instanceof Column column && column.getTable() == null) {
        String key = Identifier.lookupKey(column.getColumnName());
        if (key != null && !contested.contains(key)) {
          namedWindow = namedWindowIn(aliases.get(key));
        }
      } else if (expression instanceof LongValue) {
        namedWindow = namedWindowAtPosition(expression.toString(), items);
      }
      if (namedWindow != null) {
        throw SqlExceptions.syntaxFailure("Named windows are not supported: " + namedWindow);
      }
    }
  }

  /**
   * Finds a named-window SELECT item by a positional ORDER BY reference. The
   * literal is parsed from its text, because the parsed value is only looked up
   * when it can name one of the query's own select items; literals beyond the
   * select list are left to the planner's ordering resolution, which classifies
   * them without a raw numeric parse leaking out of preparation. The planner
   * counts positions after expanding wildcard select items, whose width is only
   * known once the input schema is bound, so a wildcard before the referenced
   * position defers to planning the same way.
   *
   * @param literal
   *          the positional reference as written, or null
   * @param items
   *          the query's select items
   * @return the named window referenced by the item at that position, or null
   *         when the position names no such item
   */
  private static String namedWindowAtPosition(String literal, List<SelectItem<?>> items) {
    if (!OrderingUtil.isPosition(literal)) {
      return null;
    }
    long position;
    try {
      position = Long.parseLong(literal);
    } catch (NumberFormatException overflow) {
      return null;
    }
    if (position < 1 || position > items.size()) {
      return null;
    }
    for (int index = 0; index < position - 1; index++) {
      if (items.get(index).getExpression() instanceof AllColumns) {
        return null;
      }
    }
    SelectItem<?> selected = items.get((int) position - 1);
    return selected == null ? null : namedWindowIn(selected.getExpression());
  }

  /**
   * Finds the first named window referenced by an expression, stopping at nested
   * query scopes, whose own clauses and planning handle their windows.
   *
   * @param expression
   *          expression to inspect, or null
   * @return the referenced named window's name, or null when the expression
   *         references no named window
   */
  private static String namedWindowIn(Expression expression) {
    if (expression == null) {
      return null;
    }
    final String[] namedWindow = new String[1];
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        if (namedWindow[0] == null) {
          String name = analytic.getWindowName();
          if (name != null && !name.isBlank()) {
            namedWindow[0] = name;
          }
        }
        return namedWindow[0] != null ? null : super.visit(analytic, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Select select, S context) {
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        return null;
      }
    }, null);
    return namedWindow[0];
  }

  /**
   * Clause-scope rejector driven by the shared statement expression walker. The
   * walker visits a nested query's clauses in turn rather than skipping it, so a
   * window in a subquery's WHERE, HAVING, GROUP BY, or ON is rejected wherever
   * the subquery appears, while the nested query's own SELECT list and ORDER BY
   * keep their window functions for that query to plan. A plain select's ORDER BY
   * additionally rejects named windows, directly or through an ordering key the
   * planner binds to a SELECT-list named window, so the rejection no longer
   * depends on when that select's planning runs.
   */
  private static final class ClauseScopeVisitor extends JSqlParserSupport.StatementExpressionVisitor {
    private Select currentQuery;
    private JSqlParserSupport.StatementExpressionVisitor.Clause currentClause;

    /** {@inheritDoc} */
    @Override
    protected void visitQuery(Select select, Runnable traversal) {
      Select previous = currentQuery;
      JSqlParserSupport.StatementExpressionVisitor.Clause previousClause = currentClause;
      // A nested query's clauses are named by its own traversal; without
      // clearing the clause, its SELECT list, LIMIT, QUALIFY and WINDOW
      // definitions would inherit the enclosing clause, for example a window in
      // a WHERE subquery's SELECT list would be rejected as if it were in the
      // outer WHERE.
      currentQuery = select;
      currentClause = null;
      try {
        traversal.run();
      } finally {
        currentQuery = previous;
        currentClause = previousClause;
      }
    }

    /** {@inheritDoc} */
    @Override
    protected void visitClause(JSqlParserSupport.StatementExpressionVisitor.Clause clause, Runnable traversal) {
      if (clause == JSqlParserSupport.StatementExpressionVisitor.Clause.ORDER_BY) {
        rejectNamedWindowOutputReferences(currentQuery);
      }
      JSqlParserSupport.StatementExpressionVisitor.Clause previous = currentClause;
      currentClause = clause;
      try {
        traversal.run();
      } finally {
        currentClause = previous;
      }
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(AnalyticExpression analytic, S context) {
      if (analytic != null) {
        if (isWindowFunction(analytic) && clauseRejectsWindows(currentClause, currentQuery)) {
          throw SqlExceptions.syntaxFailure(clauseMessage(currentClause) + SqlExceptions.describe(analytic));
        }
        if (currentClause == JSqlParserSupport.StatementExpressionVisitor.Clause.ORDER_BY
            && currentQuery instanceof PlainSelect) {
          rejectNamedWindow(analytic);
        }
      }
      return super.visit(analytic, context);
    }
  }

  /**
   * Reports whether the analytic expression is a window function, as opposed to
   * an aggregate with a WITHIN GROUP or FILTER clause, which the planner
   * classifies with its own diagnostics.
   *
   * @param analytic
   *          analytic expression to inspect, never null
   * @return true when the expression carries an OVER clause
   */
  private static boolean isWindowFunction(AnalyticExpression analytic) {
    AnalyticType type = analytic.getType();
    return type == AnalyticType.OVER || type == AnalyticType.WITHIN_GROUP_OVER;
  }

  /**
   * Reports whether a window function is disallowed in the clause of the query.
   *
   * @param clause
   *          the clause the window function was found in, or null outside a named
   *          clause
   * @param query
   *          the query scope the clause belongs to, or null at the statement
   *          boundary
   * @return true when the clause does not permit window functions
   */
  private static boolean clauseRejectsWindows(JSqlParserSupport.StatementExpressionVisitor.Clause clause,
      Select query) {
    if (clause == null) {
      return false;
    }
    return switch (clause) {
      case PREWHERE, WHERE, GROUP_BY, HAVING, JOIN_ON, VALUES_ROWS, TABLE_FUNCTION -> true;
      case ORDER_BY -> isSetOperationOrder(query);
    };
  }

  /**
   * Reports whether an ORDER BY clause orders a set operation, whose result is
   * materialized before ordering so no query scope can plan a window. A
   * ParenthesedSelect wrapping a set operation carries that ORDER BY on itself,
   * so the wrapped query decides; a parenthesized plain select's ORDER BY is
   * accepted but not applied until #412 is fixed, so its window functions are
   * kept rather than rejected.
   *
   * @param query
   *          the query scope owning the ORDER BY, or null at the statement
   *          boundary
   * @return true when the ORDER BY sorts a set operation result
   */
  private static boolean isSetOperationOrder(Select query) {
    Select current = query;
    while (current instanceof ParenthesedSelect parenthesed) {
      current = parenthesed.getSelect();
    }
    return current instanceof SetOperationList;
  }

  /**
   * Builds the diagnostic prefix for a window function in a disallowed clause.
   *
   * @param clause
   *          the disallowed clause the window function was found in
   * @return the diagnostic prefix ending in a separator
   */
  private static String clauseMessage(JSqlParserSupport.StatementExpressionVisitor.Clause clause) {
    return switch (clause) {
      case ORDER_BY -> "Window functions are not allowed in the ORDER BY clause of a set operation: ";
      case VALUES_ROWS -> "Window functions are not allowed in the VALUES clause: ";
      case TABLE_FUNCTION -> "Window functions are not allowed in a table function argument: ";
      case GROUP_BY -> "Window functions are not allowed in the GROUP BY clause: ";
      case JOIN_ON -> "Window functions are not allowed in the ON clause: ";
      default -> "Window functions are not allowed in the " + clause.name() + " clause: ";
    };
  }

  /**
   * Checks navigation default assignment types without evaluating any rows.
   *
   * @param analytic
   *          window expression
   * @param schemas
   *          scoped expression declaration resolver
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for incompatible types
   */
  public static void validateNavigationDefault(AnalyticExpression analytic, Function<Expression, Schema> schemas) {
    if ((!"LAG".equalsIgnoreCase(analytic.getName()) && !"LEAD".equalsIgnoreCase(analytic.getName()))
        || analytic.getDefaultValue() == null) {
      return;
    }
    Schema target = schemas.apply(analytic.getExpression());
    Schema source = schemas.apply(analytic.getDefaultValue());
    if (!assignableDefault(target, source)) {
      throw SqlExceptions.syntaxFailure(analytic.getName() + " default type " + navigationTypeName(source)
          + " is not assignable to " + navigationTypeName(target));
    }
  }

  /**
   * Describes complete navigation types, including nested ARRAY leaves and
   * interval fields.
   *
   * @param schema
   *          known source or destination declaration
   * @return SQL type description for assignment diagnostics
   */
  private static String navigationTypeName(Schema schema) {
    Schema value = JdbcTypeMapper.nonNullSchema(schema);
    if (value.getType() == Schema.Type.ARRAY) {
      return "ARRAY(" + navigationTypeName(value.getElementType()) + ")";
    }
    if (IntervalType.matches(value)) {
      return "INTERVAL " + IntervalType.qualifier(value).name().replace('_', ' ');
    }
    return JDBCType.valueOf(JdbcTypeMapper.mapSchemaToJdbcType(value)).getName();
  }

  /**
   * Tests SQL assignment families, including nested ARRAY element types.
   *
   * @param target
   *          destination declaration, possibly unknown
   * @param source
   *          default declaration, possibly unknown or NULL
   * @return whether known declarations allow assignment
   */
  private static boolean assignableDefault(Schema target, Schema source) {
    Schema destination = JdbcTypeMapper.nonNullSchema(target);
    Schema value = JdbcTypeMapper.nonNullSchema(source);
    if (destination == null || value == null || destination.getType() == Schema.Type.NULL
        || value.getType() == Schema.Type.NULL) {
      return true;
    }
    if (destination.getType() == Schema.Type.ARRAY || value.getType() == Schema.Type.ARRAY) {
      return destination.getType() == Schema.Type.ARRAY && value.getType() == Schema.Type.ARRAY
          && assignableDefault(destination.getElementType(), value.getElementType());
    }
    if (IntervalType.matches(destination) || IntervalType.matches(value)) {
      if (!IntervalType.matches(destination) || !IntervalType.matches(value)) {
        return false;
      }
      IntervalQualifier targetFields = IntervalType.qualifier(destination);
      IntervalQualifier sourceFields = IntervalType.qualifier(value);
      return targetFields == sourceFields || targetFields.common(sourceFields) != IntervalQualifier.MIXED;
    }
    int targetType = JdbcTypeMapper.mapSchemaToJdbcType(destination);
    int sourceType = JdbcTypeMapper.mapSchemaToJdbcType(value);
    if (NumericType.of(targetType, destination) != null) {
      return NumericType.of(sourceType, value) != null;
    }
    if (JdbcTypeMapper.isCharacterType(targetType)) {
      return JdbcTypeMapper.isCharacterType(sourceType);
    }
    if (JdbcTypeMapper.isBinaryType(targetType)) {
      return JdbcTypeMapper.isBinaryType(sourceType);
    }
    int targetFields = withoutZone(targetType);
    int sourceFields = withoutZone(sourceType);
    return targetFields == sourceFields;
  }

  /**
   * Maps a zoned temporal JDBC type to its assignment family fields.
   *
   * @param type
   *          JDBC type, possibly WITH TIME ZONE
   * @return the plain TIMESTAMP or TIME type for zoned types, otherwise the type
   *         itself
   */
  private static int withoutZone(int type) {
    return type == Types.TIMESTAMP_WITH_TIMEZONE
        ? Types.TIMESTAMP
        : type == Types.TIME_WITH_TIMEZONE ? Types.TIME : type;
  }

  /**
   * Rejects WITHIN GROUP clauses, which are not supported.
   *
   * @param analytic
   *          analytic expression to inspect
   * @throws IllegalArgumentException
   *           if the expression uses WITHIN GROUP; the cause carries SQLState
   *           42000
   */
  public static void rejectWithinGroup(AnalyticExpression analytic) {
    AnalyticType type = analytic.getType();
    if (type == AnalyticType.WITHIN_GROUP || type == AnalyticType.WITHIN_GROUP_OVER) {
      throw SqlExceptions.syntaxFailure("WITHIN GROUP is not supported: " + analytic.getName());
    }
  }

  /**
   * Rejects references to named windows. A named window is a reference to a
   * WINDOW clause definition, which the planner does not resolve; evaluating it
   * would silently drop the definition's partition and ordering. Until that
   * resolution is implemented, such references are rejected rather than allowed
   * to produce a silently wrong result.
   *
   * @param analytic
   *          analytic expression to inspect
   * @throws IllegalArgumentException
   *           if the expression references a named window; the cause carries
   *           SQLState 42000
   */
  private static void rejectNamedWindow(AnalyticExpression analytic) {
    String windowName = analytic.getWindowName();
    if (windowName != null && !windowName.isBlank()) {
      throw SqlExceptions.syntaxFailure("Named windows are not supported: " + windowName);
    }
  }

  /**
   * Register analytic expressions discovered during planning into the provided
   * collector.
   *
   * @param analytic
   *          the analytic expression encountered
   * @param collector
   *          accumulator for supported analytic window definitions
   */
  private static void registerAnalyticExpression(AnalyticExpression analytic, WindowCollector collector) {
    if (analytic == null) {
      return;
    }
    String name = analytic.getName();
    if (name == null) {
      return;
    }
    if (!collector.claim(analytic)) {
      return;
    }
    String upper = name.toUpperCase(Locale.ROOT);
    rejectWithinGroup(analytic);
    if (!WINDOW_ONLY_FUNCTION_NAMES.contains(upper) && !AGGREGATE_WINDOW_FUNCTION_NAMES.contains(upper)) {
      throw SqlExceptions.syntaxFailure("Unsupported window function: " + name);
    }
    if (AGGREGATE_WINDOW_FUNCTION_NAMES.contains(upper) && !"COUNT".equals(upper)
        && analytic.getExpression() instanceof AllColumns) {
      throw SqlExceptions
          .syntaxFailure("Star is only valid as the sole argument of COUNT: " + SqlExceptions.describe(analytic));
    }
    if ((analytic.isDistinct() || analytic.isUnique()) && !"COUNT".equalsIgnoreCase(name)) {
      throw new IllegalArgumentException(
          name + " does not support DISTINCT or UNIQUE modifiers: " + SqlExceptions.describe(analytic));
    }
    if (analytic.getKeep() != null) {
      throw new IllegalArgumentException(name + " does not support KEEP clause: " + SqlExceptions.describe(analytic));
    }
    ExpressionList<?> partitionList = analytic.getPartitionExpressionList();
    List<Expression> partitions = new ArrayList<>();
    if (partitionList != null) {
      for (Expression partitionExpr : partitionList) {
        partitions.add(partitionExpr);
      }
    }
    List<OrderByElement> orderBy = analytic.getOrderByElements();
    List<OrderByElement> orderElements = orderBy == null ? List.of() : List.copyOf(orderBy);
    if ("ROW_NUMBER".equalsIgnoreCase(name)) {
      if (analytic.getExpression() != null) {
        throw new IllegalArgumentException(
            "ROW_NUMBER must not include an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addRowNumberWindow(new RowNumberWindow(analytic, List.copyOf(partitions), orderElements));
      return;
    }
    if ("RANK".equalsIgnoreCase(name)) {
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException("RANK requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      if (analytic.getExpression() != null) {
        throw new IllegalArgumentException(
            "RANK must not include an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addRankWindow(new RankWindow(analytic, List.copyOf(partitions), orderElements));
      return;
    }
    if ("DENSE_RANK".equalsIgnoreCase(name)) {
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException(
            "DENSE_RANK requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      if (analytic.getExpression() != null) {
        throw new IllegalArgumentException(
            "DENSE_RANK must not include an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addDenseRankWindow(new DenseRankWindow(analytic, List.copyOf(partitions), orderElements));
      return;
    }
    if ("PERCENT_RANK".equalsIgnoreCase(name)) {
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException(
            "PERCENT_RANK requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      if (analytic.getExpression() != null) {
        throw new IllegalArgumentException(
            "PERCENT_RANK must not include an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addPercentRankWindow(new PercentRankWindow(analytic, List.copyOf(partitions), orderElements));
      return;
    }
    if ("CUME_DIST".equalsIgnoreCase(name)) {
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException(
            "CUME_DIST requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      if (analytic.getExpression() != null) {
        throw new IllegalArgumentException(
            "CUME_DIST must not include an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addCumeDistWindow(new CumeDistWindow(analytic, List.copyOf(partitions), orderElements));
      return;
    }
    if ("NTILE".equalsIgnoreCase(name)) {
      Expression bucketExpression = analytic.getExpression();
      if (bucketExpression == null) {
        throw new IllegalArgumentException(
            "NTILE requires exactly one argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addNtileWindow(new NtileWindow(analytic, List.copyOf(partitions), orderElements, bucketExpression));
      return;
    }
    if ("COUNT".equalsIgnoreCase(name)) {
      Expression argument = analytic.getExpression();
      boolean countStar = argument == null && analytic.isAllColumns() || argument instanceof AllColumns;
      if (!countStar && argument == null) {
        throw new IllegalArgumentException(
            "COUNT requires an argument expression unless COUNT(*) is specified: " + SqlExceptions.describe(analytic));
      }
      if (analytic.isDistinct() || analytic.isUnique()) {
        throw new IllegalArgumentException(
            "COUNT does not support DISTINCT or UNIQUE modifiers: " + SqlExceptions.describe(analytic));
      }
      collector.addCountWindow(new CountWindow(analytic, List.copyOf(partitions), orderElements, argument, countStar,
          analytic.getWindowElement()));
      return;
    }
    if ("SUM".equalsIgnoreCase(name)) {
      Expression argument = analytic.getExpression();
      if (argument == null) {
        throw new IllegalArgumentException("SUM requires an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addSumWindow(new SumWindow(analytic, List.copyOf(partitions), orderElements, argument,
          analytic.isDistinct() || analytic.isUnique(), analytic.getWindowElement()));
      return;
    }
    if ("AVG".equalsIgnoreCase(name)) {
      Expression argument = analytic.getExpression();
      if (argument == null) {
        throw new IllegalArgumentException("AVG requires an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addAvgWindow(new AvgWindow(analytic, List.copyOf(partitions), orderElements, argument,
          analytic.isDistinct() || analytic.isUnique(), analytic.getWindowElement()));
      return;
    }
    if ("MIN".equalsIgnoreCase(name)) {
      Expression argument = analytic.getExpression();
      if (argument == null) {
        throw new IllegalArgumentException("MIN requires an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addMinWindow(new MinWindow(analytic, List.copyOf(partitions), orderElements, argument,
          analytic.isDistinct() || analytic.isUnique(), analytic.getWindowElement()));
      return;
    }
    if ("MAX".equalsIgnoreCase(name)) {
      Expression argument = analytic.getExpression();
      if (argument == null) {
        throw new IllegalArgumentException("MAX requires an argument expression: " + SqlExceptions.describe(analytic));
      }
      collector.addMaxWindow(new MaxWindow(analytic, List.copyOf(partitions), orderElements, argument,
          analytic.isDistinct() || analytic.isUnique(), analytic.getWindowElement()));
      return;
    }
    if ("LAG".equalsIgnoreCase(name)) {
      Expression valueExpression = analytic.getExpression();
      if (valueExpression == null) {
        throw new IllegalArgumentException(
            "LAG requires at least one argument expression: " + SqlExceptions.describe(analytic));
      }
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException("LAG requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      Expression offsetExpression = analytic.getOffset();
      Expression defaultExpression = analytic.getDefaultValue();
      collector.addLagWindow(new LagWindow(analytic, List.copyOf(partitions), orderElements, valueExpression,
          offsetExpression, defaultExpression));
      return;
    }
    if ("LEAD".equalsIgnoreCase(name)) {
      Expression valueExpression = analytic.getExpression();
      if (valueExpression == null) {
        throw new IllegalArgumentException(
            "LEAD requires at least one argument expression: " + SqlExceptions.describe(analytic));
      }
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException("LEAD requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      Expression offsetExpression = analytic.getOffset();
      Expression defaultExpression = analytic.getDefaultValue();
      collector.addLeadWindow(new LeadWindow(analytic, List.copyOf(partitions), orderElements, valueExpression,
          offsetExpression, defaultExpression));
      return;
    }
    if ("NTH_VALUE".equalsIgnoreCase(name)) {
      Expression valueExpression = analytic.getExpression();
      if (valueExpression == null) {
        throw new IllegalArgumentException(
            "NTH_VALUE requires an argument expression: " + SqlExceptions.describe(analytic));
      }
      Expression nthExpression = analytic.getOffset();
      if (nthExpression == null) {
        throw new IllegalArgumentException(
            "NTH_VALUE requires a position argument: " + SqlExceptions.describe(analytic));
      }
      if (analytic.getDefaultValue() != null) {
        throw new IllegalArgumentException(
            "NTH_VALUE does not support a default argument: " + SqlExceptions.describe(analytic));
      }
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException(
            "NTH_VALUE requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      collector.addNthValueWindow(new NthValueWindow(analytic, List.copyOf(partitions), orderElements, valueExpression,
          nthExpression, analytic.getWindowElement()));
      return;
    }
    if ("FIRST_VALUE".equalsIgnoreCase(name)) {
      Expression valueExpression = analytic.getExpression();
      if (valueExpression == null) {
        throw new IllegalArgumentException(
            "FIRST_VALUE requires an argument expression: " + SqlExceptions.describe(analytic));
      }
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException(
            "FIRST_VALUE requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      collector.addFirstValueWindow(new FirstValueWindow(analytic, List.copyOf(partitions), orderElements,
          valueExpression, analytic.getWindowElement()));
      return;
    }
    if ("LAST_VALUE".equalsIgnoreCase(name)) {
      Expression valueExpression = analytic.getExpression();
      if (valueExpression == null) {
        throw new IllegalArgumentException(
            "LAST_VALUE requires an argument expression: " + SqlExceptions.describe(analytic));
      }
      if (orderElements.isEmpty()) {
        throw new IllegalArgumentException(
            "LAST_VALUE requires an ORDER BY clause: " + SqlExceptions.describe(analytic));
      }
      collector.addLastValueWindow(new LastValueWindow(analytic, List.copyOf(partitions), orderElements,
          valueExpression, analytic.getWindowElement()));
      return;
    }
    log.debug("Unsupported analytic expression encountered: {}", analytic);
  }

  /**
   * Compute window function values for the supplied records.
   *
   * @param plan
   *          the window plan describing required computations
   * @param records
   *          filtered records participating in the query
   * @param schema
   *          schema describing the records
   * @param subqueryExecutor
   *          executor used for correlated subqueries
   * @param outerQualifiers
   *          qualifiers belonging to the outer query scope
   * @param qualifierColumnMapping
   *          mapping of table aliases to canonical column names
   * @param unqualifiedColumnMapping
   *          mapping for unqualified column references
   * @return window state containing the computed values
   */
  public static WindowState compute(WindowPlan plan, List<GenericRecord> records, Schema schema,
      SubqueryExecutor subqueryExecutor, List<String> outerQualifiers,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping) {
    if (plan == null || plan.isEmpty() || records == null || records.isEmpty() || schema == null) {
      return WindowState.empty();
    }
    CorrelationMappings mappings = new CorrelationMappings(outerQualifiers, qualifierColumnMapping,
        unqualifiedColumnMapping, qualifierColumnMapping);
    ValueExpressionEvaluator evaluator = new ValueExpressionEvaluator(schema, subqueryExecutor, mappings,
        WindowState.empty());

    final IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Long>> rowNumberValues;
    rowNumberValues = new IdentityHashMap<>();
    for (RowNumberWindow window : plan.rowNumberWindows()) {
      IdentityHashMap<GenericRecord, Long> values = computeRowNumbers(window, records, evaluator);
      rowNumberValues.put(window.expression(), values);
    }
    final IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Long>> rankValues;
    rankValues = new IdentityHashMap<>();
    for (RankWindow window : plan.rankWindows()) {
      IdentityHashMap<GenericRecord, Long> values = computeRank(window, records, evaluator);
      rankValues.put(window.expression(), values);
    }
    final IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Long>> denseRankValues;
    denseRankValues = new IdentityHashMap<>();
    for (DenseRankWindow window : plan.denseRankWindows()) {
      IdentityHashMap<GenericRecord, Long> values = computeDenseRank(window, records, evaluator);
      denseRankValues.put(window.expression(), values);
    }
    final IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, BigDecimal>> percentRankValues;
    percentRankValues = new IdentityHashMap<>();
    for (PercentRankWindow window : plan.percentRankWindows()) {
      IdentityHashMap<GenericRecord, BigDecimal> values = computePercentRank(window, records, evaluator);
      percentRankValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, BigDecimal>> cumeDistValues;
    cumeDistValues = new IdentityHashMap<>();
    for (CumeDistWindow window : plan.cumeDistWindows()) {
      IdentityHashMap<GenericRecord, BigDecimal> values = computeCumeDist(window, records, evaluator);
      cumeDistValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Long>> ntileValues;
    ntileValues = new IdentityHashMap<>();
    for (NtileWindow window : plan.ntileWindows()) {
      IdentityHashMap<GenericRecord, Long> values = computeNtile(window, records, evaluator);
      ntileValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Long>> countValues;
    countValues = new IdentityHashMap<>();
    for (CountWindow window : plan.countWindows()) {
      IdentityHashMap<GenericRecord, Long> values = computeCount(window, records, evaluator);
      countValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> sumValues;
    sumValues = new IdentityHashMap<>();
    for (SumWindow window : plan.sumWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeSum(window, records, evaluator);
      sumValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> avgValues;
    avgValues = new IdentityHashMap<>();
    for (AvgWindow window : plan.avgWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeAvg(window, records, evaluator);
      avgValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> minValues;
    minValues = new IdentityHashMap<>();
    for (MinWindow window : plan.minWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeMin(window, records, evaluator);
      minValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> maxValues;
    maxValues = new IdentityHashMap<>();
    for (MaxWindow window : plan.maxWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeMax(window, records, evaluator);
      maxValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> lagValues;
    lagValues = new IdentityHashMap<>();
    for (LagWindow window : plan.lagWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeLag(window, records, evaluator);
      lagValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> leadValues;
    leadValues = new IdentityHashMap<>();
    for (LeadWindow window : plan.leadWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeLead(window, records, evaluator);
      leadValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> nthValueValues;
    nthValueValues = new IdentityHashMap<>();
    for (NthValueWindow window : plan.nthValueWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeNthValue(window, records, evaluator);
      nthValueValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> firstValueValues;
    firstValueValues = new IdentityHashMap<>();
    for (FirstValueWindow window : plan.firstValueWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeFirstValue(window, records, evaluator);
      firstValueValues.put(window.expression(), values);
    }
    IdentityHashMap<AnalyticExpression, IdentityHashMap<GenericRecord, Object>> lastValueValues;
    lastValueValues = new IdentityHashMap<>();
    for (LastValueWindow window : plan.lastValueWindows()) {
      IdentityHashMap<GenericRecord, Object> values = computeLastValue(window, records, evaluator);
      lastValueValues.put(window.expression(), values);
    }
    return WindowState.builder().rowNumberValues(rowNumberValues).rankValues(rankValues)
        .denseRankValues(denseRankValues).percentRankValues(percentRankValues).cumeDistValues(cumeDistValues)
        .ntileValues(ntileValues).countValues(countValues).sumValues(sumValues).avgValues(avgValues)
        .minValues(minValues).maxValues(maxValues).lagValues(lagValues).leadValues(leadValues)
        .nthValueValues(nthValueValues).firstValueValues(firstValueValues).lastValueValues(lastValueValues).build();
  }

  private static IdentityHashMap<GenericRecord, Long> computeRowNumbers(RowNumberWindow window,
      List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Long> values = new IdentityHashMap<>();
    int previousPartition = -1;
    long rowNumber = 0L;
    for (RowContext context : contexts) {
      if (previousPartition != context.partitionIndex()) {
        previousPartition = context.partitionIndex();
        rowNumber = 1L;
      } else {
        rowNumber++;
      }
      values.put(context.record(), rowNumber);
    }
    return values;
  }

  private static IdentityHashMap<GenericRecord, Long> computeRank(RankWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Long> values = new IdentityHashMap<>();
    int previousPartition = -1;
    List<OrderComponent> previousOrder = null;
    long processedInPartition = 0L;
    long currentRank = 0L;
    for (RowContext context : contexts) {
      if (previousPartition != context.partitionIndex()) {
        previousPartition = context.partitionIndex();
        previousOrder = null;
        processedInPartition = 0L;
        currentRank = 0L;
      }
      processedInPartition++;
      if (previousOrder == null) {
        currentRank = 1L;
      } else if (!orderComponentsEqual(previousOrder, context.orderComponents())) {
        currentRank = processedInPartition;
      }
      values.put(context.record(), currentRank);
      previousOrder = context.orderComponents();
    }
    return values;
  }

  private static IdentityHashMap<GenericRecord, Long> computeDenseRank(DenseRankWindow window,
      List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Long> values = new IdentityHashMap<>();
    int previousPartition = -1;
    List<OrderComponent> previousOrder = null;
    long currentRank = 0L;
    for (RowContext context : contexts) {
      if (previousPartition != context.partitionIndex()) {
        previousPartition = context.partitionIndex();
        previousOrder = null;
        currentRank = 0L;
      }
      if (previousOrder == null) {
        currentRank = 1L;
      } else if (!orderComponentsEqual(previousOrder, context.orderComponents())) {
        currentRank++;
      }
      values.put(context.record(), currentRank);
      previousOrder = context.orderComponents();
    }
    return values;
  }

  /**
   * Compute the SQL standard {@code PERCENT_RANK} values for the supplied window
   * definition.
   *
   * @param window
   *          analytic window specification
   * @param records
   *          records participating in the computation
   * @param evaluator
   *          evaluator for partition and ordering expressions
   * @return mapping from {@link GenericRecord} to the computed percent rank value
   */
  private static IdentityHashMap<GenericRecord, BigDecimal> computePercentRank(PercentRankWindow window,
      List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, BigDecimal> values = new IdentityHashMap<>();

    int i = 0;
    final int n = contexts.size();
    while (i < n) {
      // Identify the partition starting at i
      int partitionIndex = contexts.get(i).partitionIndex();
      int partitionStart = i;
      int partitionEnd = i;
      while (partitionEnd < n && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }
      long totalRows = partitionEnd - partitionStart;

      List<OrderComponent> previousOrder = null;
      long processedInPartition = 0L;
      long currentRank = 0L;
      for (int j = partitionStart; j < partitionEnd; j++) {
        RowContext context = contexts.get(j);
        processedInPartition++;
        if (previousOrder == null) {
          currentRank = 1L;
        } else if (!orderComponentsEqual(previousOrder, context.orderComponents())) {
          currentRank = processedInPartition;
        }
        BigDecimal percentRank;
        if (totalRows <= 1L) {
          percentRank = BigDecimal.ZERO;
        } else {
          BigDecimal numerator = BigDecimal.valueOf(currentRank - 1L);
          BigDecimal denominator = BigDecimal.valueOf(totalRows - 1L);
          percentRank = numerator.divide(denominator, MathContext.DECIMAL128);
        }
        values.put(context.record(), percentRank);
        previousOrder = context.orderComponents();
      }
      i = partitionEnd;
    }
    return values;
  }

  /**
   * Compute the SQL standard {@code CUME_DIST} values for the supplied window
   * definition.
   *
   * @param window
   *          analytic window specification
   * @param records
   *          records participating in the computation
   * @param evaluator
   *          evaluator for partition and ordering expressions
   * @return mapping from {@link GenericRecord} to the computed cumulative
   *         distribution value
   */
  private static IdentityHashMap<GenericRecord, BigDecimal> computeCumeDist(CumeDistWindow window,
      List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, BigDecimal> values = new IdentityHashMap<>();

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }

      long totalRows = partitionEnd - partitionStart;
      if (totalRows == 0L) {
        index = partitionEnd;
        continue;
      }

      BigDecimal denominator = BigDecimal.valueOf(totalRows);
      long processed = 0L;
      int groupStart = partitionStart;
      while (groupStart < partitionEnd) {
        List<OrderComponent> orderComponents = contexts.get(groupStart).orderComponents();
        int groupEnd = groupStart;
        while (groupEnd < partitionEnd
            && orderComponentsEqual(orderComponents, contexts.get(groupEnd).orderComponents())) {
          groupEnd++;
        }
        processed += groupEnd - groupStart;
        BigDecimal cumeDist = BigDecimal.valueOf(processed).divide(denominator, MathContext.DECIMAL128);
        for (int i = groupStart; i < groupEnd; i++) {
          RowContext context = contexts.get(i);
          values.put(context.record(), cumeDist);
        }
        groupStart = groupEnd;
      }
      index = partitionEnd;
    }
    return values;
  }

  /**
   * Compute the SQL standard {@code NTILE} values for the supplied window
   * definition.
   *
   * @param window
   *          analytic window specification
   * @param records
   *          records participating in the computation
   * @param evaluator
   *          evaluator for partition, ordering and bucket expressions
   * @return mapping from {@link GenericRecord} to the computed tile index
   */
  private static IdentityHashMap<GenericRecord, Long> computeNtile(NtileWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Long> values = new IdentityHashMap<>();

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }

      long totalRows = partitionEnd - partitionStart;
      if (totalRows == 0L) {
        index = partitionEnd;
        continue;
      }

      RowContext firstContext = contexts.get(partitionStart);
      Object bucketValue = evaluator.eval(window.bucketExpression(), firstContext.record());
      long bucketCount = resolvePositiveBucketCount(bucketValue, window.expression());

      long baseSize = totalRows / bucketCount;
      long remainder = totalRows % bucketCount;
      long threshold = remainder * (baseSize + 1L);

      long processed = 0L;
      for (int j = partitionStart; j < partitionEnd; j++) {
        processed++;
        long tile;
        if (processed <= threshold) {
          long groupSize = baseSize + 1L;
          tile = (processed - 1L) / groupSize + 1L;
        } else {
          if (baseSize == 0L) {
            tile = remainder + 1L;
          } else {
            long indexAfterThreshold = processed - threshold;
            tile = remainder + (indexAfterThreshold - 1L) / baseSize + 1L;
          }
        }
        if (tile < 1L || tile > bucketCount) {
          throw new IllegalStateException("Computed NTILE value out of bounds: " + tile + " for expression "
              + SqlExceptions.describe(window.expression()));
        }
        values.put(contexts.get(j).record(), tile);
      }

      index = partitionEnd;
    }

    return values;
  }

  private static IdentityHashMap<GenericRecord, Long> computeCount(CountWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {

    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);
    IdentityHashMap<GenericRecord, Long> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    if (window.countStar()) {
      for (int i = 0; i < contexts.size(); i++) {
        argumentValues.add(Boolean.TRUE);
      }
    } else {
      for (RowContext context : contexts) {
        Object value = evaluator.eval(window.argument(), context.record());
        argumentValues.add(value);
      }
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }
      applyCountForPartition(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static void applyCountForPartition(CountWindow window, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Long> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    boolean hasOrder = window.orderByElements() != null && !window.orderByElements().isEmpty();
    WindowElement element = window.windowElement();

    if (!hasOrder) {
      long total;
      if (window.countStar()) {
        total = partitionEnd - partitionStart;
      } else {
        CountComputationState state = new CountComputationState(false);
        for (int i = partitionStart; i < partitionEnd; i++) {
          state.add(argumentValues.get(i));
        }
        total = state.result();
      }
      long result = total;
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      return;
    }

    if (element == null) {
      computeDefaultRangeCount(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeCount(window, element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsCount(window, element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    throw new IllegalArgumentException("Unsupported window frame type for COUNT: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeCount(CountWindow window, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Long> values) {
    CountComputationState state = new CountComputationState(window.countStar());
    int groupStart = partitionStart;
    while (groupStart < partitionEnd) {
      List<OrderComponent> order = contexts.get(groupStart).orderComponents();
      int groupEnd = groupStart;
      while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
        state.add(argumentValues.get(groupEnd));
        groupEnd++;
      }
      long result = state.result();
      for (int i = groupStart; i < groupEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      groupStart = groupEnd;
    }
  }

  private static void computeRangeCount(CountWindow window, WindowElement element, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Long> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeCount(window, contexts, argumentValues, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        long total = countValues(window, argumentValues, partitionStart, partitionEnd);
        for (int i = partitionStart; i < partitionEnd; i++) {
          values.put(contexts.get(i).record(), total);
        }
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for COUNT: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeCount(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeCount(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      long total = countValues(window, argumentValues, partitionStart, partitionEnd);
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), total);
      }
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      int groupStart = partitionStart;
      while (groupStart < partitionEnd) {
        List<OrderComponent> order = contexts.get(groupStart).orderComponents();
        CountComputationState state = new CountComputationState(window.countStar());
        int groupEnd = groupStart;
        while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
          state.add(argumentValues.get(groupEnd));
          groupEnd++;
        }
        long result = state.result();
        for (int i = groupStart; i < groupEnd; i++) {
          values.put(contexts.get(i).record(), result);
        }
        groupStart = groupEnd;
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for COUNT: " + SqlExceptions.describe(element));
  }

  private static void computeRowsCount(CountWindow window, WindowElement element, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Long> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), 0L);
        continue;
      }
      int boundedStart = Math.max(0, startIndex);
      int boundedEnd = Math.min(partitionSize - 1, endIndex);
      CountComputationState state = new CountComputationState(window.countStar());
      for (int j = boundedStart; j <= boundedEnd; j++) {
        state.add(argumentValues.get(partitionStart + j));
      }
      values.put(contexts.get(absoluteIndex).record(), state.result());
    }
  }

  private static long countValues(CountWindow window, List<Object> argumentValues, int startInclusive,
      int endExclusive) {
    CountComputationState state = new CountComputationState(window.countStar());
    for (int i = startInclusive; i < endExclusive; i++) {
      state.add(argumentValues.get(i));
    }
    return state.result();
  }

  private static IdentityHashMap<GenericRecord, Object> computeSum(SumWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {

    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);
    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    for (RowContext context : contexts) {
      Object value = evaluator.eval(window.argument(), context.record());
      argumentValues.add(value);
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }
      applySumForPartition(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static IdentityHashMap<GenericRecord, Object> computeAvg(AvgWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {

    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);
    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    for (RowContext context : contexts) {
      Object value = evaluator.eval(window.argument(), context.record());
      argumentValues.add(value);
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }
      applyAvgForPartition(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static void applySumForPartition(SumWindow window, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    boolean hasOrder = window.orderByElements() != null && !window.orderByElements().isEmpty();
    WindowElement element = window.windowElement();

    if (!hasOrder) {
      SumComputationState state = new SumComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object result = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      return;
    }

    if (element == null) {
      computeDefaultRangeSum(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeSum(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsSum(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    throw new IllegalArgumentException("Unsupported window frame type for SUM: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeSum(List<RowContext> contexts, List<Object> argumentValues, int partitionStart,
      int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    SumComputationState running = new SumComputationState();
    int groupStart = partitionStart;
    while (groupStart < partitionEnd) {
      List<OrderComponent> order = contexts.get(groupStart).orderComponents();
      int groupEnd = groupStart;
      while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
        Object value = argumentValues.get(groupEnd);
        running.add(value);
        groupEnd++;
      }
      Object result = running.result();
      for (int i = groupStart; i < groupEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      groupStart = groupEnd;
    }
  }

  private static void applyAvgForPartition(AvgWindow window, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    boolean hasOrder = window.orderByElements() != null && !window.orderByElements().isEmpty();
    WindowElement element = window.windowElement();

    if (!hasOrder) {
      AvgComputationState state = new AvgComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object result = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      return;
    }

    if (element == null) {
      computeDefaultRangeAvg(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeAvg(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsAvg(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    throw new IllegalArgumentException("Unsupported window frame type for AVG: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeAvg(List<RowContext> contexts, List<Object> argumentValues, int partitionStart,
      int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    AvgComputationState running = new AvgComputationState();
    int groupStart = partitionStart;
    while (groupStart < partitionEnd) {
      List<OrderComponent> order = contexts.get(groupStart).orderComponents();
      int groupEnd = groupStart;
      while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
        Object value = argumentValues.get(groupEnd);
        running.add(value);
        groupEnd++;
      }
      Object result = running.result();
      for (int i = groupStart; i < groupEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      groupStart = groupEnd;
    }
  }

  private static void computeRangeAvg(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeAvg(contexts, argumentValues, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        AvgComputationState state = new AvgComputationState();
        for (int i = partitionStart; i < partitionEnd; i++) {
          state.add(argumentValues.get(i));
        }
        Object total = state.result();
        for (int i = partitionStart; i < partitionEnd; i++) {
          values.put(contexts.get(i).record(), total);
        }
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for AVG: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeAvg(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeAvg(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      AvgComputationState state = new AvgComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object total = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), total);
      }
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      int groupStart = partitionStart;
      while (groupStart < partitionEnd) {
        List<OrderComponent> order = contexts.get(groupStart).orderComponents();
        AvgComputationState state = new AvgComputationState();
        int groupEnd = groupStart;
        while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
          state.add(argumentValues.get(groupEnd));
          groupEnd++;
        }
        Object total = state.result();
        for (int i = groupStart; i < groupEnd; i++) {
          values.put(contexts.get(i).record(), total);
        }
        groupStart = groupEnd;
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for AVG: " + SqlExceptions.describe(element));
  }

  private static void computeRowsAvg(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      int boundedStart = Math.max(0, startIndex);
      int boundedEnd = Math.min(partitionSize - 1, endIndex);
      AvgComputationState state = new AvgComputationState();
      for (int j = boundedStart; j <= boundedEnd; j++) {
        state.add(argumentValues.get(partitionStart + j));
      }
      values.put(contexts.get(absoluteIndex).record(), state.result());
    }
  }

  private static IdentityHashMap<GenericRecord, Object> computeMin(MinWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {

    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);
    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    for (RowContext context : contexts) {
      Object value = evaluator.eval(window.argument(), context.record());
      argumentValues.add(value);
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }
      applyMinForPartition(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static void applyMinForPartition(MinWindow window, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    boolean hasOrder = window.orderByElements() != null && !window.orderByElements().isEmpty();
    WindowElement element = window.windowElement();

    if (!hasOrder) {
      MinComputationState state = new MinComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object result = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      return;
    }

    if (element == null) {
      computeDefaultRangeMin(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeMin(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsMin(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    throw new IllegalArgumentException("Unsupported window frame type for MIN: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeMin(List<RowContext> contexts, List<Object> argumentValues, int partitionStart,
      int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    MinComputationState running = new MinComputationState();
    int groupStart = partitionStart;
    while (groupStart < partitionEnd) {
      List<OrderComponent> order = contexts.get(groupStart).orderComponents();
      int groupEnd = groupStart;
      while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
        Object value = argumentValues.get(groupEnd);
        running.add(value);
        groupEnd++;
      }
      Object result = running.result();
      for (int i = groupStart; i < groupEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      groupStart = groupEnd;
    }
  }

  private static void computeRangeMin(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeMin(contexts, argumentValues, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        MinComputationState state = new MinComputationState();
        for (int i = partitionStart; i < partitionEnd; i++) {
          state.add(argumentValues.get(i));
        }
        Object result = state.result();
        for (int i = partitionStart; i < partitionEnd; i++) {
          values.put(contexts.get(i).record(), result);
        }
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for MIN: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeMin(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeMin(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      MinComputationState state = new MinComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object result = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      int groupStart = partitionStart;
      while (groupStart < partitionEnd) {
        List<OrderComponent> order = contexts.get(groupStart).orderComponents();
        MinComputationState state = new MinComputationState();
        int groupEnd = groupStart;
        while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
          state.add(argumentValues.get(groupEnd));
          groupEnd++;
        }
        Object result = state.result();
        for (int i = groupStart; i < groupEnd; i++) {
          values.put(contexts.get(i).record(), result);
        }
        groupStart = groupEnd;
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for MIN: " + SqlExceptions.describe(element));
  }

  private static void computeRowsMin(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      int boundedStart = Math.max(0, startIndex);
      int boundedEnd = Math.min(partitionSize - 1, endIndex);
      MinComputationState state = new MinComputationState();
      for (int j = boundedStart; j <= boundedEnd; j++) {
        state.add(argumentValues.get(partitionStart + j));
      }
      values.put(contexts.get(absoluteIndex).record(), state.result());
    }
  }

  private static IdentityHashMap<GenericRecord, Object> computeMax(MaxWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {

    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);
    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    for (RowContext context : contexts) {
      Object value = evaluator.eval(window.argument(), context.record());
      argumentValues.add(value);
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }
      applyMaxForPartition(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static void applyMaxForPartition(MaxWindow window, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    boolean hasOrder = window.orderByElements() != null && !window.orderByElements().isEmpty();
    WindowElement element = window.windowElement();

    if (!hasOrder) {
      MaxComputationState state = new MaxComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object result = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      return;
    }

    if (element == null) {
      computeDefaultRangeMax(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeMax(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsMax(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }

    throw new IllegalArgumentException("Unsupported window frame type for MAX: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeMax(List<RowContext> contexts, List<Object> argumentValues, int partitionStart,
      int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    MaxComputationState running = new MaxComputationState();
    int groupStart = partitionStart;
    while (groupStart < partitionEnd) {
      List<OrderComponent> order = contexts.get(groupStart).orderComponents();
      int groupEnd = groupStart;
      while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
        Object value = argumentValues.get(groupEnd);
        running.add(value);
        groupEnd++;
      }
      Object result = running.result();
      for (int i = groupStart; i < groupEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      groupStart = groupEnd;
    }
  }

  private static void computeRangeMax(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeMax(contexts, argumentValues, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        MaxComputationState state = new MaxComputationState();
        for (int i = partitionStart; i < partitionEnd; i++) {
          state.add(argumentValues.get(i));
        }
        Object result = state.result();
        for (int i = partitionStart; i < partitionEnd; i++) {
          values.put(contexts.get(i).record(), result);
        }
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for MAX: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeMax(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeMax(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      MaxComputationState state = new MaxComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object result = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), result);
      }
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      int groupStart = partitionStart;
      while (groupStart < partitionEnd) {
        List<OrderComponent> order = contexts.get(groupStart).orderComponents();
        MaxComputationState state = new MaxComputationState();
        int groupEnd = groupStart;
        while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
          state.add(argumentValues.get(groupEnd));
          groupEnd++;
        }
        Object result = state.result();
        for (int i = groupStart; i < groupEnd; i++) {
          values.put(contexts.get(i).record(), result);
        }
        groupStart = groupEnd;
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for MAX: " + SqlExceptions.describe(element));
  }

  private static void computeRowsMax(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      int boundedStart = Math.max(0, startIndex);
      int boundedEnd = Math.min(partitionSize - 1, endIndex);
      MaxComputationState state = new MaxComputationState();
      for (int j = boundedStart; j <= boundedEnd; j++) {
        state.add(argumentValues.get(partitionStart + j));
      }
      values.put(contexts.get(absoluteIndex).record(), state.result());
    }
  }

  private static IdentityHashMap<GenericRecord, Object> computeLag(LagWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Operand> argumentValues = new ArrayList<>(contexts.size());
    List<Long> offsets = new ArrayList<>(contexts.size());
    boolean hasOffset = window.offsetExpression() != null;

    for (RowContext context : contexts) {
      GenericRecord record = context.record();
      argumentValues.add(evaluator.sourceOperand(window.valueExpression(), record));
      Object offsetValue = hasOffset ? evaluator.eval(window.offsetExpression(), record) : null;
      offsets.add(resolvePositiveOffset(offsetValue, window.expression(), "LAG"));
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }

      for (int i = partitionStart; i < partitionEnd; i++) {
        long offset = offsets.get(i);
        Object result;
        if (offset == 0L) {
          result = argumentValues.get(i);
        } else {
          long candidateIndex = i - offset;
          if (candidateIndex < partitionStart) {
            result = evaluator.navigationDefault(window.valueExpression(), window.defaultExpression(),
                contexts.get(i).record());
          } else {
            result = argumentValues.get((int) candidateIndex);
          }
        }
        values.put(contexts.get(i).record(), result);
      }

      index = partitionEnd;
    }

    return values;
  }

  private static IdentityHashMap<GenericRecord, Object> computeLead(LeadWindow window, List<GenericRecord> records,
      ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Operand> argumentValues = new ArrayList<>(contexts.size());
    List<Long> offsets = new ArrayList<>(contexts.size());
    boolean hasOffset = window.offsetExpression() != null;

    for (RowContext context : contexts) {
      GenericRecord record = context.record();
      argumentValues.add(evaluator.sourceOperand(window.valueExpression(), record));
      Object offsetValue = hasOffset ? evaluator.eval(window.offsetExpression(), record) : null;
      offsets.add(resolvePositiveOffset(offsetValue, window.expression(), "LEAD"));
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }

      for (int i = partitionStart; i < partitionEnd; i++) {
        long offset = offsets.get(i);
        Object result;
        if (offset == 0L) {
          result = argumentValues.get(i);
        } else {
          long candidateIndex = i + offset;
          if (candidateIndex >= partitionEnd) {
            result = evaluator.navigationDefault(window.valueExpression(), window.defaultExpression(),
                contexts.get(i).record());
          } else {
            result = argumentValues.get((int) candidateIndex);
          }
        }
        values.put(contexts.get(i).record(), result);
      }

      index = partitionEnd;
    }

    return values;
  }

  private static IdentityHashMap<GenericRecord, Object> computeNthValue(NthValueWindow window,
      List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    List<Long> nthPositions = new ArrayList<>(contexts.size());
    for (RowContext context : contexts) {
      GenericRecord record = context.record();
      argumentValues.add(evaluator.eval(window.valueExpression(), record));
      Object rawNth = evaluator.eval(window.nthExpression(), record);
      nthPositions.add(resolveNthPosition(rawNth, window.expression()));
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }

      applyNthValueForPartition(window, contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static void applyNthValueForPartition(NthValueWindow window, List<RowContext> contexts,
      List<Object> argumentValues, List<Long> nthPositions, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    WindowElement element = window.windowElement();
    if (element == null) {
      computeDefaultRangeNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeNthValue(element, contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsNthValue(element, contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported window frame type for NTH_VALUE: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeNthValue(List<RowContext> contexts, List<Object> argumentValues,
      List<Long> nthPositions, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    OrderGroupBoundaries boundaries = computeOrderGroupBoundaries(contexts, partitionStart, partitionEnd);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      Object result = nthValueFromRelativeFrame(argumentValues, nthPositions.get(absoluteIndex), partitionStart, 0,
          boundaries.groupEndExclusive()[i]);
      values.put(contexts.get(absoluteIndex).record(), result);
    }
  }

  private static void computePartitionWideNthValue(List<RowContext> contexts, List<Object> argumentValues,
      List<Long> nthPositions, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    int partitionSize = partitionEnd - partitionStart;
    for (int i = partitionStart; i < partitionEnd; i++) {
      Object result = nthValueFromRelativeFrame(argumentValues, nthPositions.get(i), partitionStart, 0, partitionSize);
      values.put(contexts.get(i).record(), result);
    }
  }

  private static void computeCurrentRowRangeNthValue(List<RowContext> contexts, List<Object> argumentValues,
      List<Long> nthPositions, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    OrderGroupBoundaries boundaries = computeOrderGroupBoundaries(contexts, partitionStart, partitionEnd);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int groupStart = boundaries.groupStarts()[i];
      int groupEndExclusive = boundaries.groupEndExclusive()[i];
      Object result = nthValueFromRelativeFrame(argumentValues, nthPositions.get(absoluteIndex), partitionStart,
          groupStart, groupEndExclusive);
      values.put(contexts.get(absoluteIndex).record(), result);
    }
  }

  private static void computeCurrentRowFollowingNthValue(List<RowContext> contexts, List<Object> argumentValues,
      List<Long> nthPositions, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    OrderGroupBoundaries boundaries = computeOrderGroupBoundaries(contexts, partitionStart, partitionEnd);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int groupStart = boundaries.groupStarts()[i];
      Object result = nthValueFromRelativeFrame(argumentValues, nthPositions.get(absoluteIndex), partitionStart,
          groupStart, partitionSize);
      values.put(contexts.get(absoluteIndex).record(), result);
    }
  }

  private static void computeRangeNthValue(WindowElement element, List<RowContext> contexts,
      List<Object> argumentValues, List<Long> nthPositions, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      if (offset.getExpression() != null) {
        throw new IllegalArgumentException(
            "Unsupported RANGE frame specification for NTH_VALUE: " + SqlExceptions.describe(element));
      }
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        computePartitionWideNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for NTH_VALUE: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      computePartitionWideNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      computeCurrentRowRangeNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      computeCurrentRowFollowingNthValue(contexts, argumentValues, nthPositions, partitionStart, partitionEnd, values);
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for NTH_VALUE: " + SqlExceptions.describe(element));
  }

  private static void computeRowsNthValue(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      List<Long> nthPositions, int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      int boundedStart = Math.max(0, startIndex);
      int boundedEnd = Math.min(partitionSize - 1, endIndex);
      Object result = nthValueFromRelativeFrame(argumentValues, nthPositions.get(absoluteIndex), partitionStart,
          boundedStart, boundedEnd + 1);
      values.put(contexts.get(absoluteIndex).record(), result);
    }
  }

  /**
   * Retrieves the NTH_VALUE from a frame defined by relative start and end
   * positions.
   *
   * @param argumentValues
   *          the list of argument values for the entire partition
   * @param nth
   *          the resolved NTH_VALUE position
   * @param partitionStart
   *          the start index of the partition within argumentValues
   * @param frameStartRelative
   *          the relative start index of the frame within the partition
   * @param frameEndExclusiveRelative
   *          the relative exclusive end index of the frame within the partition
   * @return the NTH_VALUE from the specified frame, or null if not found
   */
  public static Object nthValueFromRelativeFrame(List<Object> argumentValues, Long nth, int partitionStart,
      int frameStartRelative, int frameEndExclusiveRelative) {
    if (nth == null) {
      return null;
    }
    if (nth <= 0L) {
      return null;
    }
    if (nth > Integer.MAX_VALUE) {
      return null;
    }
    int frameLength = frameEndExclusiveRelative - frameStartRelative;
    if (frameLength <= 0) {
      return null;
    }
    long zeroBased = nth - 1L;
    if (zeroBased >= frameLength) {
      return null;
    }
    int candidateRelative;
    try {
      candidateRelative = Math.addExact(frameStartRelative, safeLongToInt(zeroBased));
    } catch (ArithmeticException e) {
      return null;
    }
    if (candidateRelative < frameStartRelative || candidateRelative >= frameEndExclusiveRelative) {
      return null;
    }
    return argumentValues.get(partitionStart + candidateRelative);
  }

  /**
   * Resolves and validates the NTH_VALUE position expression.
   *
   * @param nthValue
   *          the evaluated NTH_VALUE position expression value
   * @param expression
   *          the NTH_VALUE analytic expression
   * @return the resolved NTH_VALUE position as a Long
   */
  public static Long resolveNthPosition(Object nthValue, AnalyticExpression expression) {
    if (nthValue == null) {
      return null;
    }
    BigDecimal decimalValue;
    try {
      decimalValue = nthValue instanceof BigDecimal bd ? bd : new BigDecimal(nthValue.toString());
    } catch (NumberFormatException e) {
      String message = String.format("NTH_VALUE position expression produced a non-numeric value for expression %s: %s",
          SqlExceptions.describe(expression), nthValue);
      throw new IllegalArgumentException(message, e);
    }
    long position;
    try {
      position = decimalValue.longValueExact();
    } catch (ArithmeticException e) {
      String message = String.format(
          "NTH_VALUE position expression must resolve to an integer value for expression %s: %s",
          SqlExceptions.describe(expression), nthValue);
      throw new IllegalArgumentException(message, e);
    }
    if (position <= 0L) {
      String message = String.format(
          "NTH_VALUE position expression must evaluate to a strictly positive integer for expression %s: %s",
          SqlExceptions.describe(expression), nthValue);
      throw new IllegalArgumentException(message);
    }
    return position;
  }

  private static IdentityHashMap<GenericRecord, Object> computeFirstValue(FirstValueWindow window,
      List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    for (RowContext context : contexts) {
      argumentValues.add(evaluator.eval(window.valueExpression(), context.record()));
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }

      applyFirstValueForPartition(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static void applyFirstValueForPartition(FirstValueWindow window, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    WindowElement element = window.windowElement();
    if (element == null) {
      computeDefaultRangeFirstValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeFirstValue(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsFirstValue(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported window frame type for FIRST_VALUE: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeFirstValue(List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    Object first = argumentValues.get(partitionStart);
    for (int i = partitionStart; i < partitionEnd; i++) {
      values.put(contexts.get(i).record(), first);
    }
  }

  private static void computeRangeFirstValue(WindowElement element, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      if (offset.getExpression() != null) {
        throw new IllegalArgumentException(
            "Unsupported RANGE frame specification for FIRST_VALUE: " + SqlExceptions.describe(element));
      }
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeFirstValue(contexts, argumentValues, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        Object first = argumentValues.get(partitionStart);
        for (int i = partitionStart; i < partitionEnd; i++) {
          values.put(contexts.get(i).record(), first);
        }
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for FIRST_VALUE: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeFirstValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeFirstValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      computeDefaultRangeFirstValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      computeCurrentRowRangeFirstValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      computeCurrentRowRangeFirstValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for FIRST_VALUE: " + SqlExceptions.describe(element));
  }

  private static void computeCurrentRowRangeFirstValue(List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    OrderGroupBoundaries boundaries = computeOrderGroupBoundaries(contexts, partitionStart, partitionEnd);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int groupStart = boundaries.groupStarts()[i];
      int groupEndExclusive = boundaries.groupEndExclusive()[i];
      if (groupStart >= groupEndExclusive) {
        values.put(contexts.get(absoluteIndex).record(), null);
      } else {
        Object result = argumentValues.get(partitionStart + groupStart);
        values.put(contexts.get(absoluteIndex).record(), result);
      }
    }
  }

  private static void computeRowsFirstValue(WindowElement element, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      int boundedStart = Math.max(0, startIndex);
      Object result = argumentValues.get(partitionStart + boundedStart);
      values.put(contexts.get(absoluteIndex).record(), result);
    }
  }

  private static IdentityHashMap<GenericRecord, Object> computeLastValue(LastValueWindow window,
      List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = buildSortedContexts(window.partitionExpressions(), window.orderByElements(), records,
        evaluator);

    IdentityHashMap<GenericRecord, Object> values = new IdentityHashMap<>();
    if (contexts.isEmpty()) {
      return values;
    }

    List<Object> argumentValues = new ArrayList<>(contexts.size());
    for (RowContext context : contexts) {
      argumentValues.add(evaluator.eval(window.valueExpression(), context.record()));
    }

    int index = 0;
    final int totalContexts = contexts.size();
    while (index < totalContexts) {
      int partitionIndex = contexts.get(index).partitionIndex();
      int partitionStart = index;
      int partitionEnd = index;
      while (partitionEnd < totalContexts && contexts.get(partitionEnd).partitionIndex() == partitionIndex) {
        partitionEnd++;
      }

      applyLastValueForPartition(window, contexts, argumentValues, partitionStart, partitionEnd, values);
      index = partitionEnd;
    }

    return values;
  }

  private static void applyLastValueForPartition(LastValueWindow window, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    if (partitionStart >= partitionEnd) {
      return;
    }
    WindowElement element = window.windowElement();
    if (element == null) {
      computeDefaultRangeLastValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (element.getType() == WindowElement.Type.RANGE) {
      computeRangeLastValue(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (element.getType() == WindowElement.Type.ROWS) {
      computeRowsLastValue(element, contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported window frame type for LAST_VALUE: " + SqlExceptions.describe(element));
  }

  private static void computeDefaultRangeLastValue(List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    computeCurrentRowRangeLastValue(contexts, argumentValues, partitionStart, partitionEnd, values);
  }

  private static void computeRangeLastValue(WindowElement element, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      if (offset.getExpression() != null) {
        throw new IllegalArgumentException(
            "Unsupported RANGE frame specification for LAST_VALUE: " + SqlExceptions.describe(element));
      }
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeLastValue(contexts, argumentValues, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        Object last = argumentValues.get(partitionEnd - 1);
        for (int i = partitionStart; i < partitionEnd; i++) {
          values.put(contexts.get(i).record(), last);
        }
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for LAST_VALUE: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeLastValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeLastValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      Object last = argumentValues.get(partitionEnd - 1);
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), last);
      }
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      computeCurrentRowRangeLastValue(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      Object last = argumentValues.get(partitionEnd - 1);
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), last);
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for LAST_VALUE: " + SqlExceptions.describe(element));
  }

  private static void computeCurrentRowRangeLastValue(List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    OrderGroupBoundaries boundaries = computeOrderGroupBoundaries(contexts, partitionStart, partitionEnd);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int groupStart = boundaries.groupStarts()[i];
      int groupEndExclusive = boundaries.groupEndExclusive()[i];
      if (groupStart >= groupEndExclusive) {
        values.put(contexts.get(absoluteIndex).record(), null);
      } else {
        Object result = argumentValues.get(partitionStart + groupEndExclusive - 1);
        values.put(contexts.get(absoluteIndex).record(), result);
      }
    }
  }

  private static void computeRowsLastValue(WindowElement element, List<RowContext> contexts,
      List<Object> argumentValues, int partitionStart, int partitionEnd,
      IdentityHashMap<GenericRecord, Object> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      int boundedEnd = Math.min(partitionSize - 1, endIndex);
      if (boundedEnd < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      Object result = argumentValues.get(partitionStart + boundedEnd);
      values.put(contexts.get(absoluteIndex).record(), result);
    }
  }

  private static void computeRangeSum(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      WindowOffset.Type type = offset.getType();
      if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.CURRENT) {
        computeDefaultRangeSum(contexts, argumentValues, partitionStart, partitionEnd, values);
        return;
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        // UNBOUNDED FOLLOWING results in full partition sum
        SumComputationState state = new SumComputationState();
        for (int i = partitionStart; i < partitionEnd; i++) {
          state.add(argumentValues.get(i));
        }
        Object total = state.result();
        for (int i = partitionStart; i < partitionEnd; i++) {
          values.put(contexts.get(i).record(), total);
        }
        return;
      }
      throw new IllegalArgumentException(
          "Unsupported RANGE frame specification for SUM: " + SqlExceptions.describe(element));
    }
    if (range == null) {
      computeDefaultRangeSum(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    FrameBoundary start = rangeBoundary(range.getStart(), true);
    FrameBoundary end = rangeBoundary(range.getEnd(), false);
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.CURRENT_ROW) {
      computeDefaultRangeSum(contexts, argumentValues, partitionStart, partitionEnd, values);
      return;
    }
    if (start.type() == FrameBoundType.UNBOUNDED_PRECEDING && end.type() == FrameBoundType.UNBOUNDED_FOLLOWING) {
      SumComputationState state = new SumComputationState();
      for (int i = partitionStart; i < partitionEnd; i++) {
        state.add(argumentValues.get(i));
      }
      Object total = state.result();
      for (int i = partitionStart; i < partitionEnd; i++) {
        values.put(contexts.get(i).record(), total);
      }
      return;
    }
    if (start.type() == FrameBoundType.CURRENT_ROW && end.type() == FrameBoundType.CURRENT_ROW) {
      int groupStart = partitionStart;
      while (groupStart < partitionEnd) {
        List<OrderComponent> order = contexts.get(groupStart).orderComponents();
        SumComputationState state = new SumComputationState();
        int groupEnd = groupStart;
        while (groupEnd < partitionEnd && orderComponentsEqual(order, contexts.get(groupEnd).orderComponents())) {
          state.add(argumentValues.get(groupEnd));
          groupEnd++;
        }
        Object total = state.result();
        for (int i = groupStart; i < groupEnd; i++) {
          values.put(contexts.get(i).record(), total);
        }
        groupStart = groupEnd;
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported RANGE frame boundaries for SUM: " + SqlExceptions.describe(element));
  }

  private static FrameBoundary rangeBoundary(WindowOffset offset, boolean start) {
    if (offset == null) {
      return start ? FrameBoundary.unboundedPreceding() : FrameBoundary.currentRow();
    }
    if (offset.getExpression() != null) {
      throw new IllegalArgumentException(
          "Only UNBOUNDED or CURRENT range offsets are supported: " + SqlExceptions.describe(offset));
    }
    WindowOffset.Type type = offset.getType();
    if (type == WindowOffset.Type.PRECEDING) {
      return FrameBoundary.unboundedPreceding();
    }
    if (type == WindowOffset.Type.FOLLOWING) {
      return FrameBoundary.unboundedFollowing();
    }
    if (type == WindowOffset.Type.CURRENT) {
      return FrameBoundary.currentRow();
    }
    throw new IllegalArgumentException("Unsupported RANGE frame offset: " + SqlExceptions.describe(offset));
  }

  private static void computeRowsSum(WindowElement element, List<RowContext> contexts, List<Object> argumentValues,
      int partitionStart, int partitionEnd, IdentityHashMap<GenericRecord, Object> values) {
    FrameSpecification spec = rowsFrameSpecification(element);
    int partitionSize = partitionEnd - partitionStart;
    for (int i = 0; i < partitionSize; i++) {
      int absoluteIndex = partitionStart + i;
      int startIndex = resolveRowsStartIndex(spec.start(), i, partitionSize);
      int endIndex = resolveRowsEndIndex(spec.end(), i, partitionSize);
      if (startIndex > endIndex || startIndex >= partitionSize || endIndex < 0) {
        values.put(contexts.get(absoluteIndex).record(), null);
        continue;
      }
      int boundedStart = Math.max(0, startIndex);
      int boundedEnd = Math.min(partitionSize - 1, endIndex);
      SumComputationState state = new SumComputationState();
      for (int j = boundedStart; j <= boundedEnd; j++) {
        state.add(argumentValues.get(partitionStart + j));
      }
      values.put(contexts.get(absoluteIndex).record(), state.result());
    }
  }

  private static OrderGroupBoundaries computeOrderGroupBoundaries(List<RowContext> contexts, int partitionStart,
      int partitionEnd) {
    int partitionSize = partitionEnd - partitionStart;
    int[] groupStarts = new int[partitionSize];
    int[] groupEndExclusive = new int[partitionSize];
    int relativeIndex = 0;
    while (relativeIndex < partitionSize) {
      int absoluteIndex = partitionStart + relativeIndex;
      List<OrderComponent> order = contexts.get(absoluteIndex).orderComponents();
      int groupEnd = relativeIndex;
      while (groupEnd < partitionSize
          && orderComponentsEqual(order, contexts.get(partitionStart + groupEnd).orderComponents())) {
        groupEnd++;
      }
      for (int i = relativeIndex; i < groupEnd; i++) {
        groupStarts[i] = relativeIndex;
        groupEndExclusive[i] = groupEnd;
      }
      relativeIndex = groupEnd;
    }
    return new OrderGroupBoundaries(groupStarts, groupEndExclusive);
  }

  private static FrameSpecification rowsFrameSpecification(WindowElement element) {
    WindowOffset offset = element.getOffset();
    WindowRange range = element.getRange();
    if (offset != null) {
      WindowOffset.Type type = offset.getType();
      FrameBoundary start;
      FrameBoundary end;
      if (type == WindowOffset.Type.FOLLOWING) {
        start = FrameBoundary.currentRow();
        end = rowsBoundary(offset, false);
      } else {
        start = rowsBoundary(offset, true);
        end = FrameBoundary.currentRow();
      }
      return new FrameSpecification(start, end);
    }
    if (range != null) {
      FrameBoundary start = rowsBoundary(range.getStart(), true);
      FrameBoundary end = rowsBoundary(range.getEnd(), false);
      return new FrameSpecification(start, end);
    }
    return new FrameSpecification(FrameBoundary.unboundedPreceding(), FrameBoundary.currentRow());
  }

  private static FrameBoundary rowsBoundary(WindowOffset offset, boolean start) {
    if (offset == null) {
      return start ? FrameBoundary.unboundedPreceding() : FrameBoundary.currentRow();
    }
    WindowOffset.Type type = offset.getType();
    if (offset.getExpression() == null) {
      if (type == WindowOffset.Type.PRECEDING) {
        return FrameBoundary.unboundedPreceding();
      }
      if (type == WindowOffset.Type.FOLLOWING) {
        return FrameBoundary.unboundedFollowing();
      }
      if (type == WindowOffset.Type.CURRENT) {
        return FrameBoundary.currentRow();
      }
      throw new IllegalArgumentException("Unsupported ROWS frame offset: " + SqlExceptions.describe(offset));
    }
    Object literal = LiteralConverter.toLiteral(offset.getExpression());
    if (!(literal instanceof Number number)) {
      throw new IllegalArgumentException(
          "ROWS frame offset must evaluate to a numeric literal: " + SqlExceptions.describe(offset));
    }
    long value = number.longValue();
    if (value < 0L) {
      throw new IllegalArgumentException("ROWS frame offset must be non-negative: " + SqlExceptions.describe(offset));
    }
    if (type == WindowOffset.Type.PRECEDING || type == WindowOffset.Type.EXPR) {
      return FrameBoundary.offsetPreceding(value);
    }
    if (type == WindowOffset.Type.FOLLOWING) {
      return FrameBoundary.offsetFollowing(value);
    }
    if (type == WindowOffset.Type.CURRENT) {
      return FrameBoundary.currentRow();
    }
    throw new IllegalArgumentException("Unsupported ROWS frame offset: " + SqlExceptions.describe(offset));
  }

  private static int resolveRowsStartIndex(FrameBoundary boundary, int position, int partitionSize) {
    return switch (boundary.type()) {
      case UNBOUNDED_PRECEDING -> 0;
      case UNBOUNDED_FOLLOWING -> partitionSize;
      case CURRENT_ROW -> position;
      case OFFSET_PRECEDING -> position - safeLongToInt(boundary.offset());
      case OFFSET_FOLLOWING -> position + safeLongToInt(boundary.offset());
    };
  }

  private static int resolveRowsEndIndex(FrameBoundary boundary, int position, int partitionSize) {
    return switch (boundary.type()) {
      case UNBOUNDED_PRECEDING -> -1;
      case UNBOUNDED_FOLLOWING -> partitionSize - 1;
      case CURRENT_ROW -> position;
      case OFFSET_PRECEDING -> position - safeLongToInt(boundary.offset());
      case OFFSET_FOLLOWING -> position + safeLongToInt(boundary.offset());
    };
  }

  /**
   * Safely converts a long value to an int, throwing an exception if the long
   * value exceeds the maximum int value.
   *
   * @param value
   *          the long value to convert
   * @return the converted int value
   * @throws IllegalArgumentException
   *           if the long value exceeds {@link Integer#MAX_VALUE}
   */
  public static int safeLongToInt(long value) {
    if (value > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("Window frame offset exceeds supported range: " + value);
    }
    return (int) value;
  }

  /**
   * Groups content-equal partition keys before applying window ordering.
   * Partition indexes keep distinct structured keys separate even when their text
   * representations compare equally.
   *
   * @param partitionExpressions
   *          partition key expressions
   * @param orderByElements
   *          ordering within each partition
   * @param records
   *          input rows in encounter order
   * @param evaluator
   *          expression evaluator for the input schema
   * @return contexts grouped by partition and sorted within each partition
   */
  private static List<RowContext> buildSortedContexts(List<Expression> partitionExpressions,
      List<OrderByElement> orderByElements, List<GenericRecord> records, ValueExpressionEvaluator evaluator) {
    List<RowContext> contexts = new ArrayList<>(records.size());
    Map<List<Object>, Integer> partitionIndexes = new HashMap<>();
    int index = 0;
    for (GenericRecord record : records) {
      List<Object> partitionValues = RelationalKeys.row(evaluateAll(partitionExpressions, evaluator, record));
      List<OrderComponent> orderValues = buildOrderComponents(orderByElements, evaluator, record);
      int partitionIndex = partitionIndexes.computeIfAbsent(partitionValues, key -> partitionIndexes.size());
      contexts.add(new RowContext(record, orderValues, index++, partitionIndex));
    }
    contexts.sort((left, right) -> compareContexts(left, right, orderByElements));
    return contexts;
  }

  private static List<Object> evaluateAll(List<Expression> expressions, ValueExpressionEvaluator evaluator,
      GenericRecord record) {
    if (expressions == null || expressions.isEmpty()) {
      return List.of();
    }
    List<Object> values = new ArrayList<>(expressions.size());
    boolean containsNull = false;
    for (Expression expression : expressions) {
      Object value = evaluator.eval(expression, record);
      values.add(value);
      if (value == null) {
        containsNull = true;
      }
    }
    if (containsNull) {
      return Collections.unmodifiableList(values);
    }
    return List.copyOf(values);
  }

  private static List<OrderComponent> buildOrderComponents(List<OrderByElement> elements,
      ValueExpressionEvaluator evaluator, GenericRecord record) {
    if (elements == null || elements.isEmpty()) {
      return List.of();
    }
    List<OrderComponent> components = new ArrayList<>(elements.size());
    for (OrderByElement element : elements) {
      boolean asc = element.isAsc();
      OrderByElement.NullOrdering nullOrdering = element.getNullOrdering();
      Object value = evaluator.eval(element.getExpression(), record);
      components.add(new OrderComponent(value, asc, nullOrdering));
    }
    return List.copyOf(components);
  }

  private static boolean orderComponentsEqual(List<OrderComponent> left, List<OrderComponent> right) {
    if (left == right) {
      return true;
    }
    if (left == null || right == null) {
      return (left == null || left.isEmpty()) && (right == null || right.isEmpty());
    }
    if (left.size() != right.size()) {
      return false;
    }
    for (int i = 0; i < left.size(); i++) {
      OrderComponent lc = left.get(i);
      OrderComponent rc = right.get(i);
      if (compareOrderValues(lc, rc) != 0) {
        return false;
      }
    }
    return true;
  }

  /**
   * Orders partition groups by their assigned indexes and rows by window order.
   *
   * @param left
   *          first row context
   * @param right
   *          second row context
   * @param orderElements
   *          window ORDER BY elements
   * @return partition order, then window order, with input position breaking ties
   */
  private static int compareContexts(RowContext left, RowContext right, List<OrderByElement> orderElements) {
    int partitionCompare = Integer.compare(left.partitionIndex(), right.partitionIndex());
    if (partitionCompare != 0) {
      return partitionCompare;
    }
    if (orderElements == null || orderElements.isEmpty()) {
      return Integer.compare(left.originalIndex(), right.originalIndex());
    }
    for (int i = 0; i < orderElements.size(); i++) {
      OrderComponent leftComponent = left.orderComponents().get(i);
      OrderComponent rightComponent = right.orderComponents().get(i);
      int cmp = compareOrderValues(leftComponent, rightComponent);
      if (cmp != 0) {
        return cmp;
      }
    }
    return Integer.compare(left.originalIndex(), right.originalIndex());
  }

  private static int compareOrderValues(OrderComponent left, OrderComponent right) {
    Object lv = left.value();
    Object rv = right.value();
    if (lv == rv) {
      return 0;
    }
    if (lv == null || rv == null) {
      return OrderingUtil.compareNulls(lv, rv, left.ascending(), left.nullOrdering());
    }
    int cmp = compareValues(lv, rv);
    return left.ascending() ? cmp : -cmp;
  }

  /**
   * Compares window values using the ordinary SQL comparison rules, including UTC
   * semantics for offset datetime values.
   *
   * @param left
   *          non-null left-hand value
   * @param right
   *          non-null right-hand value
   * @return negative when {@code left < right}, zero when equal, otherwise
   *         positive
   * @throws IllegalArgumentException
   *           if operand types are incompatible, carrying SQLState 42000
   */
  public static int compareValues(Object left, Object right) {
    return SqlComparisons.typedCompare(left, right);
  }

  /**
   * Resolve and validate a positive offset value for window functions.
   *
   * @param offsetValue
   *          the offset value to resolve
   * @param expression
   *          the analytic expression being evaluated
   * @param functionName
   *          the name of the window function (for error messages)
   * @return the resolved positive offset value
   * @throws IllegalArgumentException
   *           if the offset value is not a strictly positive integer
   */
  public static long resolvePositiveOffset(Object offsetValue, AnalyticExpression expression, String functionName) {
    if (offsetValue == null) {
      return 1L;
    }
    BigDecimal decimalValue;
    try {
      decimalValue = offsetValue instanceof BigDecimal bd ? bd : new BigDecimal(offsetValue.toString());
    } catch (NumberFormatException e) {
      String message = String.format("%s offset expression produced a non-numeric value for expression %s: %s",
          functionName, SqlExceptions.describe(expression), offsetValue);
      throw new IllegalArgumentException(message, e);
    }
    long offset;
    try {
      offset = decimalValue.longValueExact();
    } catch (ArithmeticException e) {
      String message = String.format("%s offset expression must resolve to an integer value for expression %s: %s",
          functionName, SqlExceptions.describe(expression), offsetValue);
      throw new IllegalArgumentException(message, e);
    }
    if (offset <= 0L) {
      String message = String.format(
          "%s offset expression must evaluate to a strictly positive integer for expression %s: %s", functionName,
          SqlExceptions.describe(expression), offsetValue);
      throw new IllegalArgumentException(message);
    }
    return offset;
  }

  /**
   * Resolve and validate a positive bucket count for the NTILE window function.
   *
   * @param bucketValue
   *          the bucket count value to resolve
   * @param expression
   *          the analytic expression being evaluated
   * @return the resolved positive bucket count
   * @throws IllegalArgumentException
   *           if the bucket count is not a strictly positive integer
   */
  public static long resolvePositiveBucketCount(Object bucketValue, AnalyticExpression expression) {
    if (bucketValue == null) {
      throw new IllegalArgumentException(
          "NTILE bucket expression must evaluate to a positive integer: " + SqlExceptions.describe(expression));
    }
    BigDecimal decimalValue;
    try {
      decimalValue = bucketValue instanceof BigDecimal bd ? bd : new BigDecimal(bucketValue.toString());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("NTILE bucket expression produced a non-numeric value for expression "
          + SqlExceptions.describe(expression) + ": " + bucketValue, e);
    }
    long count;
    try {
      count = decimalValue.longValueExact();
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException("NTILE bucket expression must resolve to an integer value for expression "
          + SqlExceptions.describe(expression) + ": " + bucketValue, e);
    }
    if (count <= 0L) {
      throw new IllegalArgumentException(
          "NTILE bucket expression must evaluate to a strictly positive integer for expression "
              + SqlExceptions.describe(expression) + ": " + bucketValue);
    }
    return count;
  }

  /**
   * Compare two byte sequences using lexicographic ordering.
   *
   * @param left
   *          left-hand binary value (may be {@code null})
   * @param right
   *          right-hand binary value (may be {@code null})
   * @return negative when {@code left < right}, zero when equal, otherwise
   *         positive
   */
  public static int compareBinary(byte[] left, byte[] right) {
    if (left == right) {
      return 0;
    }
    if (left == null) {
      return -1;
    }
    if (right == null) {
      return 1;
    }
    return Arrays.compare(left, right);
  }

  private enum FrameBoundType {
    UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, CURRENT_ROW, OFFSET_PRECEDING, OFFSET_FOLLOWING
  }

  private record OrderGroupBoundaries(int[] groupStarts, int[] groupEndExclusive) {
  }

  private record FrameBoundary(FrameBoundType type, long offset) {
    static FrameBoundary unboundedPreceding() {
      return new FrameBoundary(FrameBoundType.UNBOUNDED_PRECEDING, 0L);
    }

    static FrameBoundary unboundedFollowing() {
      return new FrameBoundary(FrameBoundType.UNBOUNDED_FOLLOWING, 0L);
    }

    static FrameBoundary currentRow() {
      return new FrameBoundary(FrameBoundType.CURRENT_ROW, 0L);
    }

    static FrameBoundary offsetPreceding(long offset) {
      return new FrameBoundary(FrameBoundType.OFFSET_PRECEDING, offset);
    }

    static FrameBoundary offsetFollowing(long offset) {
      return new FrameBoundary(FrameBoundType.OFFSET_FOLLOWING, offset);
    }
  }

  private record FrameSpecification(FrameBoundary start, FrameBoundary end) {
  }

  /**
   * Retains input values and the assigned window partition index.
   *
   * @param record
   *          original input row
   * @param orderComponents
   *          values used for window ordering
   * @param originalIndex
   *          position in the input rows
   * @param partitionIndex
   *          encounter-order index of the partition key
   */
  private record RowContext(GenericRecord record, List<OrderComponent> orderComponents, int originalIndex,
      int partitionIndex) {
  }

  private record OrderComponent(Object value, boolean ascending, OrderByElement.NullOrdering nullOrdering) {
  }
}
