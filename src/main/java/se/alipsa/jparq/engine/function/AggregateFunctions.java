package se.alipsa.jparq.engine.function;

import static se.alipsa.jparq.engine.SqlExceptions.groupingFailure;
import static se.alipsa.jparq.engine.SqlExceptions.syntaxFailure;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.sql.Date;
import java.sql.SQLDataException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.AnyComparisonExpression;
import net.sf.jsqlparser.expression.ArrayConstructor;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.JdbcNamedParameter;
import net.sf.jsqlparser.expression.JdbcParameter;
import net.sf.jsqlparser.expression.NotExpression;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.expression.WhenClause;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.arithmetic.Modulo;
import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.conditional.OrExpression;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.ExistsExpression;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsBooleanExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.IsUnknownExpression;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.expression.operators.relational.SimilarToExpression;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.AllColumns;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.engine.BooleanExpressions;
import se.alipsa.jparq.engine.ColumnMappingUtil;
import se.alipsa.jparq.engine.CorrelatedBindings;
import se.alipsa.jparq.engine.CorrelationMappings;
import se.alipsa.jparq.engine.ExpressionEvaluator;
import se.alipsa.jparq.engine.Identifier;
import se.alipsa.jparq.engine.JSqlParserSupport;
import se.alipsa.jparq.engine.LegacyParenthesisSupport;
import se.alipsa.jparq.engine.MaterializedNames;
import se.alipsa.jparq.engine.NumericCastTarget;
import se.alipsa.jparq.engine.NumericCasts;
import se.alipsa.jparq.engine.NumericExpressionTypes;
import se.alipsa.jparq.engine.Operation;
import se.alipsa.jparq.engine.OrderingUtil;
import se.alipsa.jparq.engine.QuantifiedComparisons;
import se.alipsa.jparq.engine.RecordReader;
import se.alipsa.jparq.engine.RelationalKeys;
import se.alipsa.jparq.engine.RowPredicates;
import se.alipsa.jparq.engine.SqlComparisons;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SqlParser;
import se.alipsa.jparq.engine.SqlParser.OrderKey;
import se.alipsa.jparq.engine.SqlText;
import se.alipsa.jparq.engine.SqlTruth;
import se.alipsa.jparq.engine.SubqueryExecutor;
import se.alipsa.jparq.engine.TemporalOperands.Operand;
import se.alipsa.jparq.engine.ValueExpressionEvaluator;
import se.alipsa.jparq.engine.window.WindowFunctions;
import se.alipsa.jparq.engine.window.WindowState;
import se.alipsa.jparq.helper.JParqUtil;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.LiteralConverter;
import se.alipsa.jparq.helper.TemporalInterval;

/**
 * Utilities for detecting and evaluating aggregate functions in SELECT lists.
 */
public final class AggregateFunctions {

  private AggregateFunctions() {
  }

  /** Supported aggregate function names. */
  private enum AggregateType {
    COUNT, SUM, AVG, MAX, MIN, STRING_AGG;

    static AggregateType from(String name) {
      if (name == null) {
        return null;
      }
      return switch (name.toUpperCase(Locale.ROOT)) {
        case "COUNT" -> COUNT;
        case "SUM" -> SUM;
        case "AVG", "AVERAGE" -> AVG;
        case "MAX" -> MAX;
        case "MIN" -> MIN;
        case "STRING_AGG" -> STRING_AGG;
        default -> null;
      };
    }
  }

  /**
   * Resolution context for GROUP BY references to select-list aliases.
   *
   * <p>
   * An unqualified GROUP BY or GROUPING() name resolves to a select-list alias
   * only when the input schema is known, the name matches no input column, and it
   * names exactly one select expression. Names matching an input column keep
   * their standard meaning, and names shared by several select expressions with
   * different content are rejected as ambiguous.
   * </p>
   *
   * @param targets
   *          lookup from normalized alias to the underlying select expression;
   *          only aliases of expressions usable as grouping expressions
   * @param ambiguous
   *          normalized aliases shared by more than one structurally distinct
   *          select expression
   * @param availableColumns
   *          SQL lookup keys of the columns provided by the input schema
   * @param schemaKnown
   *          {@code false} when the input schema was unavailable; alias
   *          resolution is disabled in that case
   */
  public record AliasContext(Map<String, Expression> targets, Set<String> ambiguous, Set<String> availableColumns,
      boolean schemaKnown) {
    /**
     * Canonical constructor normalising the provided collections.
     *
     * @param targets
     *          lookup from normalized alias to the underlying select expression
     * @param ambiguous
     *          normalized aliases shared by more than one structurally distinct
     *          select expression
     * @param availableColumns
     *          SQL lookup keys of the columns provided by the input schema
     * @param schemaKnown
     *          {@code false} when the input schema was unavailable
     */
    public AliasContext {
      targets = targets == null ? Map.of() : Map.copyOf(targets);
      ambiguous = ambiguous == null ? Set.of() : Set.copyOf(ambiguous);
      availableColumns = availableColumns == null ? Set.of() : Set.copyOf(availableColumns);
    }
  }

  /** Resolves SQL columns to fields in the aggregate input. */
  @FunctionalInterface
  public interface ColumnBinding {
    /**
     * Resolves an input column without interpreting SELECT aliases as inputs.
     *
     * @param column
     *          SQL column reference
     * @return canonical input field, or null for an absent input
     * @throws IllegalArgumentException
     *           if the reference is ambiguous
     */
    String resolve(Column column);
  }

  /**
   * Plan describing aggregate and grouping behaviour for a SELECT statement.
   *
   * @param specs
   *          aggregate specifications in the order aggregates appear in the
   *          SELECT list
   * @param resultColumns
   *          result column definitions in SELECT order describing whether each
   *          column is a grouping expression or aggregate function
   * @param groupExpressions
   *          expressions that participate in the GROUP BY clause
   * @param groupingSets
   *          grouping sets derived from the GROUP BY clause
   * @param groupByAliases
   *          resolution context for GROUP BY and GROUPING() references to
   *          select-list aliases
   * @param columnBinding
   *          resolver shared by all grouping expressions, or null when
   *          unavailable
   */
  public record AggregatePlan(List<AggregateSpec> specs, List<ResultColumn> resultColumns,
      List<GroupExpression> groupExpressions, List<GroupingSet> groupingSets, AliasContext groupByAliases,
      ColumnBinding columnBinding) {
    /**
     * Creates a plan without input bindings.
     *
     * @param specs
     *          aggregate specifications
     * @param resultColumns
     *          output columns
     * @param groupExpressions
     *          grouping expressions
     * @param groupingSets
     *          grouping sets
     * @param groupByAliases
     *          SELECT alias context
     */
    public AggregatePlan(List<AggregateSpec> specs, List<ResultColumn> resultColumns,
        List<GroupExpression> groupExpressions, List<GroupingSet> groupingSets, AliasContext groupByAliases) {
      this(specs, resultColumns, groupExpressions, groupingSets, groupByAliases, null);
    }

    /**
     * Canonical constructor validating the provided collections.
     *
     * @param specs
     *          aggregate specifications in the order aggregates appear in the
     *          SELECT list
     * @param resultColumns
     *          result column definitions in SELECT order describing whether each
     *          column is a grouping expression or aggregate function
     * @param groupExpressions
     *          expressions that participate in the GROUP BY clause
     * @param groupingSets
     *          grouping sets derived from the GROUP BY clause
     * @param groupByAliases
     *          resolution context for GROUP BY and GROUPING() references to
     *          select-list aliases
     * @param columnBinding
     *          resolver shared by all grouping expressions, or null when
     *          unavailable
     */
    public AggregatePlan {
      Objects.requireNonNull(specs, "specs");
      Objects.requireNonNull(resultColumns, "resultColumns");
      Objects.requireNonNull(groupExpressions, "groupExpressions");
      Objects.requireNonNull(groupingSets, "groupingSets");
      specs = List.copyOf(specs);
      resultColumns = List.copyOf(resultColumns);
      groupExpressions = List.copyOf(groupExpressions);
      groupingSets = List.copyOf(groupingSets);
      groupByAliases = groupByAliases == null ? new AliasContext(null, null, null, false) : groupByAliases;
    }

    /**
     * Projection labels in the same order as the SELECT list.
     *
     * @return immutable list of labels
     */
    public List<String> labels() {
      List<String> labels = new ArrayList<>(resultColumns.size());
      for (ResultColumn column : resultColumns) {
        labels.add(column.label());
      }
      return List.copyOf(labels);
    }
  }

  /**
   * Metadata describing a column emitted by an aggregate query.
   *
   * @param label
   *          column label exposed to JDBC clients
   * @param aggregateIndex
   *          index of the aggregate specification backing the column, or
   *          {@code -1} for other column kinds
   * @param groupIndex
   *          index into the {@link GroupExpression} list describing the grouping
   *          value used for this column, or {@code -1} when the column is not a
   *          grouping expression
   * @param kind
   *          origin of the column within the aggregate plan
   * @param groupingIndexes
   *          grouping expression indexes referenced by a GROUPING() invocation
   * @param expressionText
   *          textual representation of a GROUPING() or scalar expression
   * @param subquery
   *          scalar subquery evaluated after grouping, or null
   */
  public record ResultColumn(String label, ColumnKind kind, int aggregateIndex, int groupIndex,
      List<Integer> groupingIndexes, String expressionText, Select subquery) {
    /**
     * Canonical constructor normalising the provided column metadata.
     *
     * @param label
     *          column label exposed to JDBC clients
     * @param aggregateIndex
     *          index of the aggregate specification backing the column, or
     *          {@code -1} for other column kinds
     * @param groupIndex
     *          index into the {@link GroupExpression} list describing the grouping
     *          value used for this column, or {@code -1} when the column is not a
     *          grouping expression
     * @param kind
     *          origin of the column within the aggregate plan
     * @param groupingIndexes
     *          grouping expression indexes referenced by a GROUPING() invocation
     * @param expressionText
     *          textual representation of a GROUPING() or scalar expression
     * @param subquery
     *          scalar subquery evaluated after grouping, or null
     */
    public ResultColumn {
      Objects.requireNonNull(label, "label");
      Objects.requireNonNull(kind, "kind");
      groupingIndexes = groupingIndexes == null ? List.of() : List.copyOf(groupingIndexes);
      expressionText = expressionText == null ? "" : expressionText;
      switch (kind) {
        case AGGREGATE -> {
          if (aggregateIndex < 0) {
            throw new IllegalArgumentException("Aggregate result column requires a valid aggregate index");
          }
        }
        case GROUP -> {
          if (groupIndex < 0) {
            throw new IllegalArgumentException("Group expression column requires a valid group index");
          }
        }
        case GROUPING -> {
          if (groupingIndexes.isEmpty()) {
            throw new IllegalArgumentException("GROUPING function requires at least one argument");
          }
        }
        case SCALAR_SUBQUERY -> Objects.requireNonNull(subquery, "subquery");
        case EXPRESSION -> Objects.requireNonNull(expressionText, "expressionText");
        default -> throw new IllegalArgumentException("Unsupported result column kind: " + kind);
      }
    }

    /**
     * Creates a result column without a scalar subquery.
     *
     * @param label
     *          JDBC column label
     * @param kind
     *          origin of the column
     * @param aggregateIndex
     *          aggregate specification index, or -1
     * @param groupIndex
     *          grouping expression index, or -1
     * @param groupingIndexes
     *          indexes used by GROUPING()
     * @param expressionText
     *          GROUPING() or scalar expression text
     */
    public ResultColumn(String label, ColumnKind kind, int aggregateIndex, int groupIndex,
        List<Integer> groupingIndexes, String expressionText) {
      this(label, kind, aggregateIndex, groupIndex, groupingIndexes, expressionText, null);
    }

    /**
     * Determine if the column represents an aggregate function.
     *
     * @return {@code true} when the column is sourced from an aggregate
     */
    public boolean isAggregate() {
      return kind == ColumnKind.AGGREGATE;
    }

    /**
     * Determine if the column represents a grouping function.
     *
     * @return {@code true} when the column originates from GROUPING()
     */
    public boolean isGrouping() {
      return kind == ColumnKind.GROUPING;
    }

    /**
     * Determine if the column represents a grouping expression value.
     *
     * @return {@code true} when the column provides a grouping expression value
     */
    public boolean isGroup() {
      return kind == ColumnKind.GROUP;
    }
  }

  /**
   * Enumeration describing the origin of a result column in an aggregate query.
   */
  public enum ColumnKind {
    /** Column originates from an aggregate function. */
    AGGREGATE,
    /** Column represents a grouping expression value. */
    GROUP,
    /** Column returns the output of a GROUPING() function. */
    GROUPING,
    /** Column returns a scalar subquery evaluated against the current group. */
    SCALAR_SUBQUERY,
    /** Column evaluates a scalar expression over completed group values. */
    EXPRESSION
  }

  /**
   * Definition of a grouping set.
   */
  public static final class GroupingSet {

    private final List<Integer> indexes;
    private final Set<Integer> indexSet;

    /**
     * Create a grouping set based on the supplied grouping expression indexes.
     *
     * @param indexes
     *          grouping expression indexes that participate in the set
     */
    public GroupingSet(List<Integer> indexes) {
      Objects.requireNonNull(indexes, "indexes");
      this.indexes = List.copyOf(indexes);
      indexSet = Set.copyOf(this.indexes);
    }

    /**
     * Retrieve the grouping expression indexes included in this grouping set.
     *
     * @return immutable list of grouping expression indexes
     */
    public List<Integer> indexes() {
      return indexes;
    }

    /**
     * Determine whether the grouping set includes the specified grouping
     * expression.
     *
     * @param index
     *          grouping expression index to check
     * @return {@code true} if the expression participates in the grouping set
     */
    public boolean contains(int index) {
      return indexSet.contains(index);
    }
  }

  /**
   * Representation of a grouping expression in the GROUP BY clause.
   *
   * @param expression
   *          expression used to compute the grouping key
   * @param label
   *          human readable label for the expression
   */
  public record GroupExpression(Expression expression, String label) {
    /**
     * Stores the grouping expression metadata.
     *
     * @param expression
     *          expression used to compute the grouping key
     * @param label
     *          human readable label for the expression
     */
    public GroupExpression {
      Objects.requireNonNull(expression, "expression");
      label = (label == null || label.isBlank()) ? expression.toString() : label;
    }
  }

  /**
   * Description of a single aggregate invocation.
   *
   * @param type
   *          aggregate function type
   * @param arguments
   *          function argument expressions (empty for COUNT(*))
   * @param label
   *          projection label exposed to JDBC
   * @param countStar
   *          true when representing COUNT(*)
   * @param distinct
   *          whether duplicate non-NULL operands are eliminated
   */
  public record AggregateSpec(AggregateType type, List<Expression> arguments, String label, boolean countStar,
      boolean distinct) {
    /**
     * Canonical constructor enforcing invariant constraints for an aggregate
     * specification.
     *
     * @param type
     *          aggregate function type
     * @param arguments
     *          function argument expressions (empty for COUNT(*))
     * @param label
     *          projection label exposed to JDBC
     * @param countStar
     *          true when representing COUNT(*)
     * @param distinct
     *          whether duplicate non-NULL operands are eliminated
     * @throws IllegalArgumentException
     *           if the arguments are missing or COUNT(DISTINCT *) is requested
     */
    public AggregateSpec {
      Objects.requireNonNull(type, "type");
      Objects.requireNonNull(label, "label");
      arguments = arguments == null ? List.of() : List.copyOf(arguments);
      if (countStar && distinct) {
        throw syntaxFailure("COUNT(DISTINCT *) is invalid; DISTINCT requires an expression");
      }
      if (type == AggregateType.COUNT && countStar) {
        if (!arguments.isEmpty()) {
          throw new IllegalArgumentException("COUNT(*) cannot have arguments");
        }
      } else {
        if (arguments.isEmpty()) {
          throw new IllegalArgumentException("Aggregate function " + type + " requires arguments");
        }
      }
    }

    /**
     * Creates an aggregate specification with the default ALL behavior, retaining
     * compatibility with callers of the original public constructor.
     *
     * @param type
     *          aggregate function type
     * @param arguments
     *          function argument expressions (empty for COUNT(*))
     * @param label
     *          projection label exposed to JDBC
     * @param countStar
     *          true when representing COUNT(*)
     */
    public AggregateSpec(AggregateType type, List<Expression> arguments, String label, boolean countStar) {
      this(type, arguments, label, countStar, false);
    }

    /**
     * Convenience accessor for the first argument.
     *
     * @return first argument expression or {@code null}
     */
    public Expression argument() {
      return arguments.isEmpty() ? null : arguments.getFirst();
    }
  }

  /**
   * Result of evaluating aggregates and grouping.
   *
   * @param rows
   *          computed rows in SELECT order
   * @param sqlTypes
   *          SQL types associated with each result column
   * @param sortKeys
   *          the precomputed ORDER BY key values of each row, aligned with
   *          {@code rows}; empty when the query has no ORDER BY
   */
  public record AggregateResult(List<List<Object>> rows, List<Integer> sqlTypes, List<List<Object>> sortKeys) {
    /**
     * Canonical constructor ensuring result collections are present.
     *
     * @param rows
     *          computed rows in SELECT order
     * @param sqlTypes
     *          SQL types associated with each result column
     * @param sortKeys
     *          the precomputed ORDER BY key values of each row, aligned with
     *          {@code rows}
     */
    public AggregateResult {
      Objects.requireNonNull(rows, "rows");
      Objects.requireNonNull(sqlTypes, "sqlTypes");
      sortKeys = sortKeys == null ? List.of() : List.copyOf(sortKeys);
    }
  }

  /**
   * Identifies supported aggregate names, including aliases, without planning an
   * aggregate expression.
   *
   * @param name
   *          function name, possibly null
   * @return whether the name identifies a supported aggregate
   */
  public static boolean isAggregateName(String name) {
    return AggregateType.from(name) != null;
  }

  /**
   * Attempt to build an {@link AggregatePlan} for the provided SELECT. Returns
   * {@code null} if the statement contains no aggregates and no GROUP BY clause.
   * Aggregate discovery includes scalar operands in SELECT, HAVING, and ORDER BY.
   *
   * @param select
   *          parsed SELECT statement
   * @param inputSchema
   *          schema of the records the query reads, used to give input columns
   *          precedence over select-list aliases in GROUP BY; {@code null} when
   *          the schema is unknown, in which case aliases do not resolve
   * @return aggregate plan for the SELECT list, or {@code null} when the query
   *         should be handled by the non-aggregate execution path. The planner
   *         validates SELECT expressions against the GROUP BY clause using
   *         structural expression comparison so that functionally equivalent
   *         constructs (for example {@code COALESCE} invocations) are accepted
   *         even when they are formatted differently. A GROUP BY item that is an
   *         unqualified column name resolves to a select-list alias only when the
   *         name matches no input column, mirroring the alias handling provided
   *         for ORDER BY while keeping the standard column meaning when both
   *         exist. Scalar subqueries are evaluated after grouping; their outer
   *         references are validated against grouping columns before reading the
   *         aggregate input.
   */
  public static AggregatePlan plan(SqlParser.Select select, Schema inputSchema) {
    return plan(select, inputSchema, CorrelationMappings.of(List.of(), Map.of(), Map.of()));
  }

  /**
   * Plans aggregates using bound input fields to distinguish grouping columns.
   *
   * @param select
   *          parsed SELECT statement
   * @param inputSchema
   *          input schema, or null when unknown
   * @param mappings
   *          input qualifier and column mappings shared with execution
   * @return aggregate plan, or null for a nonaggregate query
   * @throws IllegalArgumentException
   *           if a SELECT, HAVING, or ORDER BY column is not grouped or cannot be
   *           resolved; the cause carries SQLState 42803 for a column outside the
   *           grouped scope and SQLState 42000 for an unknown column or a
   *           reference that cannot be validated without an input schema
   */
  public static AggregatePlan plan(SqlParser.Select select, Schema inputSchema, CorrelationMappings mappings) {
    List<Expression> expressions = select.expressions();
    if (expressions.isEmpty()) {
      return null;
    }

    boolean containsAggregate = expressions.stream().anyMatch(expr -> !aggregateFunctions(expr).isEmpty())
        || !aggregateFunctions(select.having()).isEmpty()
        || select.orderBy().stream().anyMatch(key -> !aggregateFunctions(key.expression()).isEmpty());
    if (!containsAggregate && select.groupByExpressions().isEmpty() && select.groupingSets().isEmpty()) {
      return null;
    }
    AliasContext groupByAliases = aliasContext(select, inputSchema);
    ValueExpressionEvaluator bindingEvaluator = inputSchema == null
        ? null
        : new ValueExpressionEvaluator(inputSchema, null, mappings, WindowState.empty());
    final ColumnBinding inputBinding = bindingEvaluator == null ? null : column -> {
      String key = Identifier.lookupKey(column.getColumnName());
      if (!isQualified(column) && !ColumnMappingUtil.containsEquivalentKey(groupByAliases.availableColumns(), key)) {
        return null;
      }
      try {
        String field = bindingEvaluator.resolveColumnName(column);
        return field != null && inputSchema.getField(field) != null ? field : null;
      } catch (IllegalArgumentException failure) {
        if (!isQualified(column) || SqlExceptions.findSqlStateFailure(failure) != null) {
          throw failure;
        }
        // Qualified lookups can throw instead of returning an unresolved name.
        // Let existence validation supply the clause-level diagnostic.
        return null;
      }
    };
    List<GroupExpression> groupExpressions = buildGroupExpressions(resolveGroupByAliases(select, groupByAliases));
    final Map<String, Integer> groupIndexByText = groupIndexLookup(groupExpressions);
    List<GroupingSet> groupingSets = buildGroupingSets(select.groupingSets(), groupExpressions.size(),
        containsAggregate);

    boolean hasGroupBy = !groupExpressions.isEmpty() || !groupingSets.isEmpty();
    if (!hasGroupBy && !containsAggregate) {
      return null;
    }

    List<Expression> aggregateSources = new ArrayList<>(expressions);
    aggregateSources.add(select.having());
    select.orderBy().forEach(key -> aggregateSources.add(key.expression()));
    aggregateSources.forEach(AggregateFunctions::rejectGroupedWindows);

    List<String> labels = select.labels();
    // Existence checks enter aggregate arguments and grouping expressions;
    // grouping validation below stops at those operands instead.
    Set<String> outputNames = new HashSet<>();
    for (int i = 0; i < expressions.size(); i++) {
      outputNames.add(Identifier.lookupKey(labelFor(labels, i, expressions.get(i))));
      validateInputReferences(expressions.get(i), "SELECT", Set.of(), inputBinding, groupByAliases);
    }
    validateInputReferences(select.having(), "HAVING", outputNames, inputBinding, groupByAliases);
    List<Expression> orderExpressions = new ArrayList<>();
    for (OrderKey key : select.orderBy()) {
      Expression ordering = key.expression();
      if (ordering == null && key.projectionIndex() < 0 && inputBinding != null) {
        ordering = new Column(key.qualifier() == null ? null : new Table(key.qualifier()), key.column());
      }
      orderExpressions.add(ordering);
      validateInputReferences(ordering, "ORDER BY", outputNames, inputBinding, groupByAliases);
    }

    List<AggregateSpec> specs = new ArrayList<>();
    List<ResultColumn> resultColumns = new ArrayList<>(expressions.size());

    for (int i = 0; i < expressions.size(); i++) {
      Expression expr = expressions.get(i);
      String label = labelFor(labels, i, expr);

      if (expr instanceof Function func) {
        AggregateSpec spec = aggregateSpec(func, label);
        if (spec != null) {
          int aggIndex = specs.size();
          specs.add(spec);
          resultColumns.add(new ResultColumn(label, ColumnKind.AGGREGATE, aggIndex, -1, List.of(), null, null));
          continue;
        }
        if (isGroupingFunction(func)) {
          List<Integer> groupingIndexes = groupingArgumentIndexes(func, groupIndexByText, groupExpressions,
              groupByAliases, inputBinding);
          resultColumns
              .add(new ResultColumn(label, ColumnKind.GROUPING, -1, -1, groupingIndexes, func.toString(), null));
          continue;
        }
      }

      if (unwrap(expr) instanceof Select subquery) {
        resultColumns.add(new ResultColumn(label, ColumnKind.SCALAR_SUBQUERY, -1, -1, List.of(), null, subquery));
        continue;
      }

      Integer groupIndex = findGroupIndex(expr, groupIndexByText, groupExpressions, inputBinding);
      if (groupIndex == null) {
        GroupedExpression.validate(expr, operand -> {
          if (operand instanceof Column column
              && findGroupIndex(operand, groupIndexByText, groupExpressions, inputBinding) == null) {
            throw groupingFailure("SELECT expression '" + SqlExceptions.describe(expr)
                + "' must appear in the GROUP BY clause, be built from grouping expressions, "
                + "or be used in an aggregate function");
          }
          return isGroupOperand(operand, groupIndexByText, groupExpressions, inputBinding);
        });
        resultColumns.add(new ResultColumn(label, ColumnKind.EXPRESSION, -1, -1, List.of(), expr.toString()));
        continue;
      }
      resultColumns.add(new ResultColumn(label, ColumnKind.GROUP, -1, groupIndex, List.of(), null, null));
    }

    validateGroupReferences(select.having(), "HAVING", groupIndexByText, groupExpressions, outputNames, inputBinding,
        false);
    for (Expression ordering : orderExpressions) {
      validateGroupReferences(ordering, "ORDER BY", groupIndexByText, groupExpressions, outputNames, inputBinding,
          true);
    }

    for (Expression source : aggregateSources) {
      for (Function func : aggregateFunctions(source)) {
        AggregateSpec spec = aggregateSpec(func, func.toString());
        if (spec != null && !containsEquivalentAggregate(specs, spec)) {
          specs.add(spec);
        }
      }
    }

    return new AggregatePlan(specs, resultColumns, groupExpressions, groupingSets, groupByAliases, inputBinding);
  }

  /**
   * Checks input names across a clause before any grouping errors are reported.
   * Aggregate arguments use input names, while subqueries and reserved bindings
   * retain their own scopes.
   *
   * @param expression
   *          expression to inspect, or null
   * @param clause
   *          clause name for diagnostics
   * @param aliases
   *          visible output names outside aggregate arguments
   * @param columnBinding
   *          input resolver, or null when the schema is unknown
   * @param groupByAliases
   *          aliases available to GROUPING arguments
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an unknown column
   */
  private static void validateInputReferences(Expression expression, String clause, Set<String> aliases,
      ColumnBinding columnBinding, AliasContext groupByAliases) {
    validateInputReferences(expression, clause, aliases, columnBinding, groupByAliases, expression);
  }

  /**
   * Checks a nested scope while retaining the complete diagnostic expression.
   *
   * @param expression
   *          expression to inspect, or null
   * @param clause
   *          clause name for diagnostics
   * @param aliases
   *          visible output names outside aggregate arguments
   * @param columnBinding
   *          input resolver, or null when the schema is unknown
   * @param groupByAliases
   *          aliases available to GROUPING arguments
   * @param diagnosticExpression
   *          complete clause expression to describe in errors
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an unknown column
   */
  private static void validateInputReferences(Expression expression, String clause, Set<String> aliases,
      ColumnBinding columnBinding, AliasContext groupByAliases, Expression diagnosticExpression) {
    if (expression == null || columnBinding == null) {
      return;
    }
    Set<String> visibleAliases = expression instanceof Function function && isAggregateName(function.getName())
        ? Set.of()
        : aliases;
    GroupedExpression.validate(expression, operand -> {
      if (operand instanceof Column column && columnBinding.resolve(column) == null
          && !isOutputAlias(column, visibleAliases)) {
        throw unknownColumn(column, clause, diagnosticExpression);
      }
      if (operand instanceof Function function && isGroupingFunction(function)) {
        for (Expression argument : parameters(function)) {
          validateInputReferences(resolveAliasReference(argument, groupByAliases), clause, Set.of(), columnBinding,
              groupByAliases, diagnosticExpression);
        }
        return true;
      }
      // A root aggregate already uses input scope; recurse only for nested
      // aggregates.
      if (operand != expression && operand instanceof Function function && isAggregateName(function.getName())) {
        validateInputReferences(operand, clause, Set.of(), columnBinding, groupByAliases, diagnosticExpression);
        return true;
      }
      return operand instanceof Select
          || operand instanceof Function function && CorrelatedBindings.isReserved(function);
    });
  }

  /**
   * Checks whether an unqualified reference matches a visible output name.
   *
   * @param column
   *          reference to inspect
   * @param aliases
   *          visible output names
   * @return whether the reference is an output alias
   */
  private static boolean isOutputAlias(Column column, Set<String> aliases) {
    return column.getTable() == null
        && ColumnMappingUtil.containsEquivalentKey(aliases, Identifier.lookupKey(column.getColumnName()));
  }

  /**
   * Creates the shared unknown-column diagnostic.
   *
   * @param column
   *          unresolved reference
   * @param clause
   *          clause containing the reference
   * @param expression
   *          complete clause expression
   * @return failure carrying SQLState 42000
   */
  private static IllegalArgumentException unknownColumn(Column column, String clause, Expression expression) {
    return syntaxFailure(
        "Unknown column '" + column + "' in " + clause + " expression '" + SqlExceptions.describe(expression) + "'");
  }

  /**
   * Validates grouped scalar references without entering aggregate or subquery
   * scopes.
   *
   * @param expression
   *          scalar expression, or null
   * @param clause
   *          clause name for diagnostics
   * @param groupIndexByText
   *          grouping expression lookup
   * @param groups
   *          grouping expressions
   * @param aliases
   *          visible SELECT aliases
   * @throws IllegalArgumentException
   *           carrying SQLState 42803 for a known ungrouped input column or 42000
   *           for an unknown column or a reference that cannot be validated
   *           without an input schema; schema-less validation retains the general
   *           syntax/access-rule classification because column existence cannot
   *           be determined
   * @param columnBinding
   *          resolver for bound input fields, or null when unavailable
   * @param inputPrecedence
   *          whether input columns must be grouped even when an output alias
   *          matches
   */
  private static void validateGroupReferences(Expression expression, String clause,
      Map<String, Integer> groupIndexByText, List<GroupExpression> groups, Set<String> aliases,
      ColumnBinding columnBinding, boolean inputPrecedence) {
    if (expression == null) {
      return;
    }
    GroupedExpression.validate(expression, operand -> {
      if (operand instanceof Column column && findGroupIndex(column, groupIndexByText, groups, columnBinding) == null) {
        boolean outputAlias = isOutputAlias(column, aliases);
        if ((inputPrecedence || !outputAlias) && columnBinding != null && columnBinding.resolve(column) != null) {
          throw groupingFailure("Ungrouped input column in " + clause + ": " + column
              + "; columns must appear in the GROUP BY clause or be used in an aggregate");
        }
        if (!outputAlias) {
          if (columnBinding == null) {
            throw syntaxFailure("Cannot validate column '" + column + "' in " + clause + " expression '"
                + SqlExceptions.describe(expression) + "' without an input schema");
          }
          throw unknownColumn(column, clause, expression);
        }
      }
      return isGroupOperand(operand, groupIndexByText, groups, columnBinding);
    });
  }

  /**
   * Rejects windows and WITHIN GROUP clauses in the current aggregate query while
   * preserving nested query scopes.
   *
   * @param expression
   *          expression to inspect, or null
   * @throws IllegalArgumentException
   *           if a window expression or WITHIN GROUP clause is present; the cause
   *           carries SQLState 42000
   */
  private static void rejectGroupedWindows(Expression expression) {
    if (expression == null) {
      return;
    }
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        WindowFunctions.rejectWithinGroup(analytic);
        throw syntaxFailure(
            "Window functions are not supported in grouped queries: " + SqlExceptions.describe(analytic));
      }

      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        return null;
      }

      @Override
      public <S> Void visit(Select select, S context) {
        return null;
      }
    }, null);
  }

  /**
   * Identifies operands supplied by the group rather than the scalar evaluator.
   *
   * @param operand
   *          candidate operand
   * @param groupIndexByText
   *          grouping expression lookup
   * @param groups
   *          grouping expressions
   * @return whether the operand needs a typed group binding
   * @param columnBinding
   *          resolver for bound input fields, or null when unavailable
   */
  private static boolean isGroupOperand(Expression operand, Map<String, Integer> groupIndexByText,
      List<GroupExpression> groups, ColumnBinding columnBinding) {
    return operand instanceof Column || operand instanceof Select
        || operand instanceof Function function && (isAggregateName(function.getName()) || isGroupingFunction(function)
            || CorrelatedBindings.isReserved(function))
        || findGroupIndex(operand, groupIndexByText, groups, columnBinding) != null;
  }

  /**
   * Identifies predicates whose subquery or quantified operands require grouped
   * evaluation.
   *
   * @param expression
   *          candidate predicate
   * @return whether the whole predicate must use the grouped evaluator
   */
  private static boolean isGroupedPredicate(Expression expression) {
    return expression instanceof InExpression in && in.getRightExpression() instanceof Select
        || expression instanceof ExistsExpression
        || expression instanceof BinaryExpression binary
            && (JSqlParserSupport.isQuantifiedOperand(binary.getLeftExpression())
                || JSqlParserSupport.isQuantifiedOperand(binary.getRightExpression()));
  }

  /**
   * Removes surrounding single-expression parentheses without crossing query
   * scopes.
   *
   * @param expression
   *          expression to inspect
   * @return expression inside the parentheses
   */
  static Expression unwrap(Expression expression) {
    Expression result = ExpressionEvaluator.unwrapParenthesis(expression);
    while (result instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      result = ExpressionEvaluator.unwrapParenthesis(list.getFirst());
    }
    return result;
  }

  /**
   * Produce normalized lookup keys for the provided expression.
   *
   * <p>
   * The returned list contains the rendered expression text and, when the
   * expression represents a column reference, additional entries for any table
   * aliases or names that qualify the column. These keys allow quick matching
   * against GROUP BY expressions regardless of how they were written in the
   * query.
   * </p>
   *
   * @param expression
   *          the expression to analyze, may be {@code null}
   * @return immutable list of normalized expression keys
   */
  private static List<String> expressionKeys(Expression expression) {
    if (expression == null) {
      return List.of();
    }
    Set<String> keys = new LinkedHashSet<>();
    String rendered = expression.toString();
    addIfNotBlank(keys, rendered);
    if (expression instanceof Column column) {
      Identifier identifier = Identifier.of(column.getColumnName());
      if (identifier != null) {
        addIfNotBlank(keys, identifier.text());
      }
      String columnName = JParqUtil.normalizeQualifier(column.getColumnName());
      if (columnName != null) {
        keys.add(columnName);
        addTableQualifiers(keys, columnName, column.getTable());
      }
    }
    return List.copyOf(keys);
  }

  /**
   * Recognizes both parser representations of COUNT(*).
   *
   * @param function
   *          aggregate function to inspect
   * @return whether the call uses a star argument
   */
  private static boolean isCountStar(Function function) {
    List<Expression> args = parameters(function);
    return args.isEmpty() && function.isAllColumns() || args.size() == 1 && args.getFirst() instanceof AllColumns;
  }

  /**
   * Builds an aggregate specification, retaining the DISTINCT operand modifier.
   *
   * @param func
   *          function expression to analyze
   * @param label
   *          projection label for the aggregate
   * @return aggregate specification or {@code null} when the function is not a
   *         supported aggregate
   * @throws IllegalArgumentException
   *           if the function has invalid arguments or contains a nested
   *           aggregate
   */
  public static AggregateSpec aggregateSpec(Function func, String label) {
    AggregateType type = AggregateType.from(func.getName());
    if (type == null) {
      return null;
    }
    if (func.getOrderByElements() != null && !func.getOrderByElements().isEmpty()) {
      throw syntaxFailure("ORDER BY inside aggregate calls is not supported: " + SqlExceptions.describe(func));
    }
    if (func.isUnique()) {
      throw syntaxFailure(
          "UNIQUE aggregate modifiers are not supported; use DISTINCT: " + SqlExceptions.describe(func));
    }
    boolean countStar = false;
    List<Expression> args = List.of();

    if (type == AggregateType.COUNT && isCountStar(func)) {
      countStar = true;
    } else {
      args = parameters(func);
      if (args.stream().anyMatch(AllColumns.class::isInstance)) {
        throw syntaxFailure("Star is only valid as the sole argument of COUNT: " + SqlExceptions.describe(func));
      }
      if (args.isEmpty()) {
        throw new IllegalArgumentException(
            "Aggregate function " + SqlExceptions.describe(func) + " requires an argument");
      }
      if (type == AggregateType.STRING_AGG) {
        if (args.size() != 2) {
          throw new IllegalArgumentException("STRING_AGG requires two arguments (value, separator)");
        }
        Expression separator = unwrap(args.get(1));
        if (!(separator instanceof StringValue) && !(separator instanceof NullValue)
            && !(separator instanceof JdbcParameter) && !(separator instanceof JdbcNamedParameter)) {
          throw syntaxFailure("STRING_AGG separator must be a character string literal, NULL, "
              + "or a parameter bound to a character string or NULL: " + SqlExceptions.describe(func));
        }
      } else if (args.size() != 1) {
        throw new IllegalArgumentException("Only single-argument aggregate functions are supported");
      }
    }

    if (args.stream().anyMatch(argument -> !aggregateFunctions(argument).isEmpty())) {
      throw syntaxFailure("Nested aggregate functions are not supported: " + SqlExceptions.describe(func));
    }
    return new AggregateSpec(type, args, label, countStar, func.isDistinct());
  }

  /**
   * Build a lookup map associating normalized group expression text with the
   * index of the expression in the GROUP BY clause.
   *
   * @param groupExpressions
   *          grouping expressions defined for the SELECT
   * @return immutable lookup map from expression text to index
   */
  private static Map<String, Integer> groupIndexLookup(List<GroupExpression> groupExpressions) {
    Map<String, Integer> lookup = new HashMap<>();
    for (int i = 0; i < groupExpressions.size(); i++) {
      Expression expression = groupExpressions.get(i).expression();
      for (String key : expressionKeys(expression)) {
        if (key != null) {
          lookup.putIfAbsent(key, i);
        }
      }
    }
    return lookup;
  }

  /**
   * Create {@link GroupingSet} instances from the parsed grouping set definition.
   *
   * @param rawGroupingSets
   *          grouping set definitions expressed as expression indexes
   * @param expressionCount
   *          number of grouping expressions available in the SELECT
   * @param containsAggregate
   *          {@code true} when the SELECT list contains aggregate expressions
   * @return immutable list of grouping sets
   */
  private static List<GroupingSet> buildGroupingSets(List<List<Integer>> rawGroupingSets, int expressionCount,
      boolean containsAggregate) {
    List<List<Integer>> groupingSets = rawGroupingSets == null ? List.of() : rawGroupingSets;
    if (groupingSets.isEmpty()) {
      if (expressionCount == 0) {
        return containsAggregate ? List.of(new GroupingSet(List.of())) : List.of();
      }
      List<Integer> indexes = new ArrayList<>(expressionCount);
      for (int i = 0; i < expressionCount; i++) {
        indexes.add(i);
      }
      return List.of(new GroupingSet(indexes));
    }
    List<GroupingSet> result = new ArrayList<>(groupingSets.size());
    for (List<Integer> groupingSet : groupingSets) {
      List<Integer> indexes = new ArrayList<>();
      if (groupingSet != null) {
        for (Integer idx : groupingSet) {
          if (idx == null) {
            throw new IllegalArgumentException("Grouping set index cannot be null");
          }
          if (idx < 0 || idx >= expressionCount) {
            throw new IllegalArgumentException("Grouping set index " + idx + " is out of bounds");
          }
          indexes.add(idx);
        }
      }
      result.add(new GroupingSet(indexes));
    }
    return List.copyOf(result);
  }

  /**
   * Determine whether a function represents the SQL GROUPING function.
   *
   * @param func
   *          function expression to test
   * @return {@code true} if the function is GROUPING, otherwise {@code false}
   */
  private static boolean isGroupingFunction(Function func) {
    return func != null && "GROUPING".equalsIgnoreCase(func.getName());
  }

  /**
   * Resolve the grouping expression indexes referenced by a GROUPING function
   * invocation.
   *
   * @param func
   *          GROUPING function expression
   * @param groupIndexByText
   *          lookup of grouping expression indexes by normalized text
   * @param groupExpressions
   *          expressions present in the GROUP BY clause used for structural
   *          matching
   * @param groupByAliases
   *          resolution context for select-list alias references
   * @return immutable list of grouping expression indexes
   * @throws IllegalArgumentException
   *           carrying SQLState 42803 for an ungrouped input column or 42000 for
   *           an unknown argument
   * @param columnBinding
   *          resolver for bound input fields, or null when unavailable
   */
  private static List<Integer> groupingArgumentIndexes(Function func, Map<String, Integer> groupIndexByText,
      List<GroupExpression> groupExpressions, AliasContext groupByAliases, ColumnBinding columnBinding) {
    ExpressionList<?> parameters = func.getParameters();
    if (parameters == null || parameters.isEmpty()) {
      throw new IllegalArgumentException("GROUPING function requires at least one argument");
    }
    List<Integer> indexes = new ArrayList<>(parameters.size());
    for (Expression argument : parameters) {
      Integer match = findGroupIndex(argument, groupIndexByText, groupExpressions, columnBinding);
      if (match == null) {
        Expression resolved = resolveAliasReference(argument, groupByAliases);
        if (resolved != argument) {
          match = findGroupIndex(resolved, groupIndexByText, groupExpressions, columnBinding);
        }
      }
      if (match == null) {
        String message = "GROUPING argument '" + SqlExceptions.describe(argument)
            + "' must appear in the GROUP BY clause";
        if (unwrap(argument) instanceof Column column && columnBinding != null
            && columnBinding.resolve(column) != null) {
          throw groupingFailure(message);
        }
        throw syntaxFailure(message);
      }
      indexes.add(match);
    }
    return List.copyOf(indexes);
  }

  /**
   * Locate the index of an expression within the GROUP BY clause.
   *
   * @param expression
   *          expression to match
   * @param groupIndexByText
   *          lookup keyed by normalized expression text
   * @param groupExpressions
   *          expressions defined in the GROUP BY clause
   * @return matching index or {@code null} when no match exists
   * @param columnBinding
   *          resolver for bound input fields, or null when unavailable
   */
  private static Integer findGroupIndex(Expression expression, Map<String, Integer> groupIndexByText,
      List<GroupExpression> groupExpressions, ColumnBinding columnBinding) {
    if (expression == null) {
      return null;
    }
    if (expression instanceof Column column && columnBinding != null) {
      String canonical = columnBinding.resolve(column);
      for (int i = 0; i < groupExpressions.size(); i++) {
        if (groupExpressions.get(i).expression() instanceof Column groupColumn && canonical != null
            && canonical.equals(columnBinding.resolve(groupColumn))) {
          return i;
        }
      }
      return null;
    }
    for (String key : expressionKeys(expression)) {
      if (key == null) {
        continue;
      }
      Integer index = groupIndexByText.get(key);
      if (index != null) {
        return index;
      }
    }
    for (int i = 0; i < groupExpressions.size(); i++) {
      if (expressionsEquivalent(expression, groupExpressions.get(i).expression())) {
        return i;
      }
    }
    return null;
  }

  private static String labelFor(List<String> labels, int index, Expression expr) {
    if (labels != null && index < labels.size()) {
      String label = labels.get(index);
      if (label != null && !label.isBlank()) {
        return label;
      }
    }
    return expr == null ? "" : expr.toString();
  }

  private static List<Function> aggregateFunctions(Expression expression) {
    return functionsMatching(expression, function -> AggregateType.from(function.getName()) != null);
  }

  /**
   * Reports whether an expression contains a set function specification outside
   * window functions and nested queries. Per 7.13 SR 28 b a sort key shall not
   * contain a set function specification; under DISTINCT the 7.13 SR 28 d)
   * transformation only replaces a sort key that matches a derived column as a
   * whole, so an aggregate the select list does not expose depends on the
   * grouping DISTINCT collapses. A windowed aggregate such as
   * {@code SUM(x) OVER ()} is a window function rather than a set function
   * specification, and functions inside subqueries belong to the subquery's own
   * scope, so both are outside this check.
   *
   * @param expression
   *          expression to inspect, may be {@code null}
   * @return true when a COUNT, SUM, AVG, MAX, MIN, or STRING_AGG call appears
   *         outside a window function or nested query
   */
  public static boolean containsSetFunctionSpecification(Expression expression) {
    if (expression == null) {
      return false;
    }
    boolean[] found = new boolean[1];
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Function function, S context) {
        if (AggregateType.from(function.getName()) != null) {
          found[0] = true;
        }
        return super.visit(function, context);
      }

      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        // A windowed aggregate is a window function, not a set function
        // specification; its column references are checked separately.
        return null;
      }

      @Override
      public <S> Void visit(Select select, S context) {
        // Functions inside subqueries are evaluated in the subquery's scope.
        return null;
      }

      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        return null;
      }
    });
    return found[0];
  }

  /**
   * Reports whether an expression contains a window specification outside nested
   * queries. A window function such as {@code SUM(x) OVER ()} computes its values
   * across the rows a {@code DISTINCT} collapses, so per 7.13 SR 28 d) i) 7) the
   * references within it remain references to the enclosing input table.
   * Functions inside subqueries belong to the subquery's own scope and are
   * outside this check.
   *
   * @param expression
   *          expression to inspect, may be {@code null}
   * @return true when an {@code OVER} window specification appears outside a
   *         nested query
   */
  public static boolean containsWindowSpecification(Expression expression) {
    if (expression == null) {
      return false;
    }
    boolean[] found = new boolean[1];
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        found[0] = true;
        return null;
      }

      @Override
      public <S> Void visit(Select select, S context) {
        // Window functions inside subqueries are evaluated in the subquery's
        // scope.
        return null;
      }

      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        return null;
      }
    });
    return found[0];
  }

  /**
   * Collects the GROUPING() invocations within an expression without entering
   * nested query scopes.
   *
   * @param expression
   *          expression to inspect, may be {@code null}
   * @return immutable list of GROUPING() functions in visitation order
   */
  private static List<Function> groupingFunctions(Expression expression) {
    return functionsMatching(expression, AggregateFunctions::isGroupingFunction);
  }

  /**
   * Collects the function invocations matching the supplied predicate without
   * entering nested query scopes.
   *
   * @param expression
   *          expression to inspect, may be {@code null}
   * @param match
   *          predicate selecting the functions to collect
   * @return immutable list of matching functions in visitation order
   */
  private static List<Function> functionsMatching(Expression expression, Predicate<Function> match) {
    if (expression == null) {
      return List.of();
    }
    List<Function> functions = new ArrayList<>();
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Function function, S context) {
        if (match.test(function)) {
          functions.add(function);
        }
        return super.visit(function, context);
      }

      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        // Functions inside subqueries are evaluated independently and should
        // not be registered in the outer aggregate plan.
        return null;
      }

      @Override
      public <S> Void visit(Select select, S context) {
        // Functions inside subqueries are evaluated independently and should
        // not be registered in the outer aggregate plan.
        return null;
      }
    });
    return functions;
  }

  private static boolean containsEquivalentAggregate(List<AggregateSpec> specs, AggregateSpec candidate) {
    for (AggregateSpec spec : specs) {
      if (spec.type() != candidate.type() || spec.distinct() != candidate.distinct()) {
        continue;
      }
      if (spec.countStar() != candidate.countStar()) {
        continue;
      }
      List<Expression> args = spec.arguments();
      List<Expression> otherArgs = candidate.arguments();
      if (args.size() != otherArgs.size()) {
        continue;
      }
      boolean matches = true;
      for (int i = 0; i < args.size(); i++) {
        if (!Objects.equals(args.get(i).toString(), otherArgs.get(i).toString())) {
          matches = false;
          break;
        }
      }
      if (matches) {
        return true;
      }
    }
    return false;
  }

  /**
   * Compare two Expression to see if they are equivalent or not.
   *
   * @param first
   *          the left Expression to compare
   * @param second
   *          the right Expression to compare
   * @return true if they are equivalent, otherwise false
   */
  public static boolean expressionsEquivalent(Expression first, Expression second) {
    if (first == second) {
      return true;
    }
    if (first == null || second == null) {
      return false;
    }
    if (!first.getClass().equals(second.getClass())) {
      return false;
    }
    if (first instanceof Column leftColumn) {
      return columnsEquivalent(leftColumn, (Column) second);
    }
    if (first instanceof Function leftFunction) {
      return functionsEquivalent(leftFunction, (Function) second);
    }
    if (first instanceof BinaryExpression leftBinary) {
      return binaryExpressionsEquivalent(leftBinary, (BinaryExpression) second);
    }
    if (first instanceof Between leftBetween) {
      Between rightBetween = (Between) second;
      return leftBetween.isNot() == rightBetween.isNot()
          && expressionsEquivalent(leftBetween.getLeftExpression(), rightBetween.getLeftExpression())
          && expressionsEquivalent(leftBetween.getBetweenExpressionStart(), rightBetween.getBetweenExpressionStart())
          && expressionsEquivalent(leftBetween.getBetweenExpressionEnd(), rightBetween.getBetweenExpressionEnd());
    }
    if (first instanceof InExpression leftIn) {
      InExpression rightIn = (InExpression) second;
      if (leftIn.isNot() != rightIn.isNot()) {
        return false;
      }
      if (!expressionsEquivalent(leftIn.getLeftExpression(), rightIn.getLeftExpression())) {
        return false;
      }
      return expressionsEquivalent(leftIn.getRightExpression(), rightIn.getRightExpression());
    }
    if (first instanceof IsNullExpression leftIsNull) {
      IsNullExpression rightIsNull = (IsNullExpression) second;
      return leftIsNull.isNot() == rightIsNull.isNot()
          && expressionsEquivalent(leftIsNull.getLeftExpression(), rightIsNull.getLeftExpression());
    }
    if (first instanceof CaseExpression leftCase) {
      CaseExpression rightCase = (CaseExpression) second;
      if (!expressionsEquivalent(leftCase.getSwitchExpression(), rightCase.getSwitchExpression())) {
        return false;
      }
      Expression leftElse = leftCase.getElseExpression();
      Expression rightElse = rightCase.getElseExpression();
      if (!expressionsEquivalent(leftElse, rightElse)) {
        return false;
      }
      List<WhenClause> leftClauses = leftCase.getWhenClauses();
      List<WhenClause> rightClauses = rightCase.getWhenClauses();
      if (leftClauses == null || rightClauses == null) {
        return leftClauses == rightClauses;
      }
      if (leftClauses.size() != rightClauses.size()) {
        return false;
      }
      for (int i = 0; i < leftClauses.size(); i++) {
        if (!expressionsEquivalent(leftClauses.get(i), rightClauses.get(i))) {
          return false;
        }
      }
      return true;
    }
    if (first instanceof WhenClause leftWhen) {
      WhenClause rightWhen = (WhenClause) second;
      return expressionsEquivalent(leftWhen.getWhenExpression(), rightWhen.getWhenExpression())
          && expressionsEquivalent(leftWhen.getThenExpression(), rightWhen.getThenExpression());
    }
    if (first instanceof SignedExpression leftSigned) {
      SignedExpression rightSigned = (SignedExpression) second;
      return leftSigned.getSign() == rightSigned.getSign()
          && expressionsEquivalent(leftSigned.getExpression(), rightSigned.getExpression());
    }
    if (first instanceof NotExpression leftNot) {
      return expressionsEquivalent(leftNot.getExpression(), ((NotExpression) second).getExpression());
    }
    if (first instanceof ParenthesedExpressionList<?> leftParenthesizedExpressionList) {
      ParenthesedExpressionList<?> rightParenthesizedExpressionList = (ParenthesedExpressionList<?>) second;
      if (leftParenthesizedExpressionList.size() != rightParenthesizedExpressionList.size()) {
        return false;
      }
      for (int i = 0; i < leftParenthesizedExpressionList.size(); i++) {
        if (!expressionsEquivalent((Expression) leftParenthesizedExpressionList.get(i),
            (Expression) rightParenthesizedExpressionList.get(i))) {
          return false;
        }
      }
      return true;
    }
    if (LegacyParenthesisSupport.isLegacyParenthesis(first)) {
      return expressionsEquivalent(LegacyParenthesisSupport.extract(first), LegacyParenthesisSupport.extract(second));
    }
    if (first instanceof CastExpression leftCast) {
      CastExpression rightCast = (CastExpression) second;
      if (!Objects.equals(String.valueOf(leftCast.getColDataType()), String.valueOf(rightCast.getColDataType()))) {
        return false;
      }
      return expressionsEquivalent(leftCast.getLeftExpression(), rightCast.getLeftExpression());
    }
    if (first instanceof NullValue) {
      return true;
    }
    if (first instanceof StringValue leftString) {
      return Objects.equals(LiteralConverter.decodeStringLiteral(leftString),
          LiteralConverter.decodeStringLiteral((StringValue) second));
    }
    if (first instanceof DateValue leftDate) {
      return Objects.equals(leftDate.getValue(), ((DateValue) second).getValue());
    }
    if (first instanceof TimeValue leftTime) {
      return Objects.equals(leftTime.getValue(), ((TimeValue) second).getValue());
    }
    if (first instanceof TimestampValue leftTimestamp) {
      return Objects.equals(leftTimestamp.getValue(), ((TimestampValue) second).getValue());
    }
    if (first instanceof JdbcNamedParameter leftNamed) {
      return Objects.equals(leftNamed.getName(), ((JdbcNamedParameter) second).getName());
    }
    if (first instanceof JdbcParameter leftParam) {
      return Objects.equals(leftParam.getIndex(), ((JdbcParameter) second).getIndex());
    }
    return Objects.equals(first.toString(), second.toString());
  }

  private static boolean binaryExpressionsEquivalent(BinaryExpression left, BinaryExpression right) {
    if (left instanceof LikeExpression leftLike) {
      LikeExpression rightLike = (LikeExpression) right;
      if (leftLike.isNot() != rightLike.isNot()) {
        return false;
      }
      // Compare ESCAPE clauses
      if (!expressionsEquivalent(leftLike.getEscape(), rightLike.getEscape())) {
        return false;
      }
    }
    if (left instanceof SimilarToExpression leftSimilarTo) {
      SimilarToExpression rightSimilarTo = (SimilarToExpression) right;
      if (leftSimilarTo.isNot() != rightSimilarTo.isNot()) {
        return false;
      }
      // Compare ESCAPE strings
      if (!Objects.equals(leftSimilarTo.getEscape(), rightSimilarTo.getEscape())) {
        return false;
      }
    }
    return expressionsEquivalent(left.getLeftExpression(), right.getLeftExpression())
        && expressionsEquivalent(left.getRightExpression(), right.getRightExpression());
  }

  /**
   * Compare two columns to see if they are equivalent or not.
   *
   * @param left
   *          the left column to compare
   * @param right
   *          the right column to compare
   * @return true if they are equivalent, otherwise false
   */
  public static boolean columnsEquivalent(Column left, Column right) {
    if (left == null || right == null) {
      return left == right;
    }
    String leftName = JParqUtil.normalizeQualifier(left.getColumnName());
    String rightName = JParqUtil.normalizeQualifier(right.getColumnName());
    if (!Objects.equals(leftName, rightName)) {
      return false;
    }
    return tablesEquivalent(left.getTable(), right.getTable());
  }

  /**
   * Compare two Tables to see if they are equivalent or not.
   *
   * @param left
   *          the left Table to compare
   * @param right
   *          the right Table to compare
   * @return true if they are equivalent, otherwise false
   */
  public static boolean tablesEquivalent(Table left, Table right) {
    if (left == right) {
      return true;
    }
    if (left == null || right == null) {
      return false;
    }
    if (!Objects.equals(tableAlias(left), tableAlias(right))) {
      return false;
    }
    return Objects.equals(tableName(left), tableName(right));
  }

  /**
   * Compare two Function to see if they are equivalent or not.
   *
   * @param left
   *          the left Function to compare
   * @param right
   *          the right Function to compare
   * @return true if they are equivalent, otherwise false
   */
  public static boolean functionsEquivalent(Function left, Function right) {
    if (!Objects.equals(normalizeFunctionName(left.getName()), normalizeFunctionName(right.getName()))) {
      return false;
    }
    if (left.isAllColumns() != right.isAllColumns()) {
      return false;
    }
    if (left.isDistinct() != right.isDistinct()) {
      return false;
    }
    List<Expression> leftArgs = parameters(left);
    List<Expression> rightArgs = parameters(right);
    if (leftArgs.size() != rightArgs.size()) {
      return false;
    }
    for (int i = 0; i < leftArgs.size(); i++) {
      if (!expressionsEquivalent(leftArgs.get(i), rightArgs.get(i))) {
        return false;
      }
    }
    return true;
  }

  private static String normalizeFunctionName(String name) {
    return name == null ? null : name.toUpperCase(Locale.ROOT);
  }

  private static List<GroupExpression> buildGroupExpressions(List<Expression> groupByExpressions) {
    if (groupByExpressions == null || groupByExpressions.isEmpty()) {
      return List.of();
    }
    List<GroupExpression> groups = new ArrayList<>(groupByExpressions.size());
    for (Expression expr : groupByExpressions) {
      String label;
      if (expr instanceof Column column) {
        label = column.getColumnName();
      } else {
        label = expr.toString();
      }
      groups.add(new GroupExpression(expr, label));
    }
    return groups;
  }

  /**
   * Builds the resolution context for select-list aliases referenced from the
   * GROUP BY clause or GROUPING() arguments.
   *
   * <p>
   * Input column names are collected from the schema's SQL lookup keys so that
   * quoted and derived-table columns keep their SQL names even when the internal
   * field name differs. Ambiguity is tracked across all select-list labels: a
   * name labeling more than one structurally distinct expression is rejected even
   * when one of the expressions could not serve as a grouping target (for example
   * an aggregate alias), while identical expressions labeling the same name are
   * accepted.
   * </p>
   *
   * @param select
   *          parsed SELECT statement providing projection labels and expressions
   * @param inputSchema
   *          schema of the records the query reads, or {@code null} when unknown
   * @return immutable resolution context; empty when no resolvable aliases exist
   */
  private static AliasContext aliasContext(SqlParser.Select select, Schema inputSchema) {
    Set<String> availableColumns = new HashSet<>();
    if (inputSchema != null) {
      availableColumns.addAll(MaterializedNames.lookupIndex(inputSchema).keySet());
    }
    List<Expression> expressions = select.expressions();
    List<String> labels = select.labels();
    if (expressions.isEmpty() || labels == null || labels.isEmpty()) {
      return new AliasContext(null, null, availableColumns, inputSchema != null);
    }
    Map<String, Expression> labeled = new HashMap<>();
    Map<String, Expression> targets = new HashMap<>();
    Set<String> ambiguous = new LinkedHashSet<>();
    int size = Math.min(expressions.size(), labels.size());
    for (int i = 0; i < size; i++) {
      String label = labels.get(i);
      if (label == null || label.isBlank()) {
        continue;
      }
      String key = Identifier.lookupKey(label);
      if (key == null) {
        continue;
      }
      Expression expression = expressions.get(i);
      Expression existing = labeled.putIfAbsent(key, expression);
      if (existing != null && !expressionsEquivalent(unwrap(existing), unwrap(expression))) {
        ambiguous.add(key);
      }
      if (resolvableAliasTarget(expression)) {
        targets.putIfAbsent(key, expression);
      }
    }
    return new AliasContext(targets, ambiguous, availableColumns, inputSchema != null);
  }

  /**
   * Determines whether a select expression may serve as the target of a GROUP BY
   * alias reference.
   *
   * @param expression
   *          select expression to inspect
   * @return {@code true} when the expression contains no aggregate and no
   *         GROUPING() invocation
   */
  private static boolean resolvableAliasTarget(Expression expression) {
    return expression != null && aggregateFunctions(expression).isEmpty() && groupingFunctions(expression).isEmpty();
  }

  /**
   * Resolves GROUP BY items that reference a select-list alias to the aliased
   * expression.
   *
   * @param select
   *          parsed SELECT statement providing the GROUP BY expressions
   * @param aliasContext
   *          resolution context for select-list alias references
   * @return GROUP BY expressions with alias references replaced by their select
   *         expression; the original list when nothing resolves
   */
  private static List<Expression> resolveGroupByAliases(SqlParser.Select select, AliasContext aliasContext) {
    List<Expression> groupBy = select.groupByExpressions();
    if (groupBy == null || groupBy.isEmpty() || aliasContext.targets().isEmpty()) {
      return groupBy == null ? List.of() : groupBy;
    }
    List<Expression> resolved = new ArrayList<>(groupBy.size());
    for (Expression expression : groupBy) {
      resolved.add(resolveAliasReference(expression, aliasContext));
    }
    return resolved;
  }

  /**
   * Resolves an unqualified column reference to the select expression carrying
   * the matching alias.
   *
   * <p>
   * Input columns take precedence over select-list aliases, matching the SQL
   * standard and PostgreSQL: a name that matches a column of the input schema
   * keeps its column meaning, including the quoted-lowercase fallback the column
   * resolver already applies. A name shared by several aliases is rejected as an
   * ambiguous reference with SQLState 42702. When the input schema is unknown,
   * aliases do not resolve and the name keeps its ordinary column meaning.
   * </p>
   *
   * @param expression
   *          GROUP BY or GROUPING() argument to resolve
   * @param aliasContext
   *          resolution context for select-list alias references
   * @return the aliased select expression, or the original expression when it is
   *         qualified, names an input column, matches no alias, or the input
   *         schema is unknown
   * @throws IllegalArgumentException
   *           wrapping an ambiguous-column SQLException with SQLState 42702 when
   *           the name matches more than one select-list alias
   */
  private static Expression resolveAliasReference(Expression expression, AliasContext aliasContext) {
    if (!(expression instanceof Column column) || isQualified(column)) {
      return expression;
    }
    String key = Identifier.lookupKey(column.getColumnName());
    if (key == null || !aliasContext.schemaKnown()) {
      return expression;
    }
    if (ColumnMappingUtil.containsEquivalentKey(aliasContext.availableColumns(), key)) {
      return expression;
    }
    if (aliasContext.ambiguous().contains(key)) {
      throw SqlExceptions.ambiguousColumn(column.toString());
    }
    Expression target = aliasContext.targets().get(key);
    return target == null ? expression : target;
  }

  /**
   * Determines whether a column reference carries a table qualifier.
   *
   * @param column
   *          column to inspect
   * @return {@code true} when the column names a table or alias qualifier
   */
  private static boolean isQualified(Column column) {
    return column.getTable() != null && column.getTable().getName() != null && !column.getTable().getName().isBlank();
  }

  private static List<Expression> parameters(Function func) {
    ExpressionList<?> list = func.getParameters();
    if (list == null || list.isEmpty()) {
      return List.of();
    }
    List<Expression> params = new ArrayList<>(list.size());
    params.addAll(list);
    return params;
  }

  /**
   * Adds a rendered expression to the key set if it is not blank.
   *
   * @param keys
   *          the accumulator of keys, never {@code null}
   * @param rendered
   *          the expression rendered as text, may be {@code null}
   */
  private static void addIfNotBlank(Set<String> keys, String rendered) {
    if (rendered != null && !rendered.isBlank()) {
      keys.add(rendered);
    }
  }

  /**
   * Adds table-qualified column names to the key set when a table reference
   * exists.
   *
   * @param keys
   *          the accumulator of keys, never {@code null}
   * @param columnName
   *          the normalized column name, never {@code null}
   * @param table
   *          the table reference that may contribute qualifiers
   */
  private static void addTableQualifiers(Set<String> keys, String columnName, Table table) {
    if (table == null) {
      return;
    }
    String alias = tableAlias(table);
    addQualifiedIfPresent(keys, alias, columnName);
    String tableName = tableName(table);
    addQualifiedIfPresent(keys, tableName, columnName);
  }

  /**
   * Adds a qualified key to the set when the qualifier is present.
   *
   * @param keys
   *          the accumulator of keys, never {@code null}
   * @param qualifier
   *          the qualifier to prefix, may be {@code null}
   * @param columnName
   *          the normalized column name, never {@code null}
   */
  private static void addQualifiedIfPresent(Set<String> keys, String qualifier, String columnName) {
    if (qualifier != null) {
      keys.add(qualifier + "." + columnName);
    }
  }

  /**
   * Normalizes the alias of a table when available.
   *
   * @param table
   *          the table that may contain an alias
   * @return the normalized alias or {@code null}
   */
  private static String tableAlias(Table table) {
    if (table.getAlias() == null || table.getAlias().getName() == null) {
      return null;
    }
    return JParqUtil.normalizeQualifier(table.getAlias().getName());
  }

  /**
   * Normalizes the table name when available.
   *
   * @param table
   *          the table containing the name
   * @return the normalized table name or {@code null}
   */
  private static String tableName(Table table) {
    if (table.getName() == null) {
      return null;
    }
    return JParqUtil.normalizeQualifier(table.getName());
  }

  /**
   * Completes a plain-table correlation context with source columns. Source
   * columns take precedence over colliding projection aliases.
   *
   * <p>
   * The retained projection aliases are part of the qualified alias visibility
   * bug tracked in <a href="https://github.com/Alipsa/JParq/issues/507">issue
   * #507</a>, not intended SQL scoping behavior.
   *
   * @param schema
   *          schema of the current input row
   * @param projectionContext
   *          normalized qualifier mappings containing projection aliases
   * @return immutable qualifier mappings containing input columns and aliases
   */
  private static Map<String, Map<String, String>> inputRowCorrelationContext(Schema schema,
      Map<String, Map<String, String>> projectionContext) {
    Map<String, String> inputColumns = ColumnMappingUtil.unqualifiedColumnMapping(schema);
    Map<String, Map<String, String>> completed = new LinkedHashMap<>();
    projectionContext.forEach((qualifier, columns) -> {
      Map<String, String> input = new LinkedHashMap<>(columns);
      input.putAll(inputColumns);
      completed.put(qualifier, Map.copyOf(input));
    });
    return Map.copyOf(completed);
  }

  /**
   * Evaluate aggregates and grouping by streaming the Parquet reader.
   *
   * @param reader
   *          parquet reader
   * @param plan
   *          aggregate plan
   * @param residual
   *          residual WHERE expression (may be null)
   * @param having
   *          HAVING expression to evaluate after aggregation (may be null)
   * @param orderBy
   *          ORDER BY clauses to apply after aggregation (may be empty)
   * @param subqueryExecutor
   *          executor used to evaluate subqueries referenced by the aggregate
   *          expressions
   * @param outerQualifiers
   *          table names or aliases from the outer query scope used when
   *          resolving correlated subquery references
   * @param qualifierColumnMapping
   *          mapping from qualifier to canonical column names (may be empty)
   * @param unqualifiedColumnMapping
   *          mapping from unqualified column names to canonical field names
   * @return aggregate rows and associated column metadata
   * @throws IOException
   *           if reading the records fails
   */
  public static AggregateResult evaluate(RecordReader reader, AggregatePlan plan, Expression residual,
      Expression having, List<OrderKey> orderBy, SubqueryExecutor subqueryExecutor, List<String> outerQualifiers,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping)
      throws IOException {
    return evaluate(reader, plan, residual, having, orderBy, subqueryExecutor, outerQualifiers, qualifierColumnMapping,
        unqualifiedColumnMapping, qualifierColumnMapping);
  }

  /**
   * Evaluate the supplied aggregation plan using the provided records.
   *
   * @param reader
   *          source of {@link GenericRecord} rows
   * @param plan
   *          aggregate plan describing grouping, aggregates and projection labels
   * @param residual
   *          residual WHERE clause to apply before aggregation
   * @param having
   *          HAVING clause to apply after aggregation
   * @param orderBy
   *          ORDER BY keys used after aggregation
   * @param subqueryExecutor
   *          executor used for correlated subqueries
   * @param outerQualifiers
   *          qualifiers visible to correlated subqueries
   * @param qualifierColumnMapping
   *          mapping from qualifier to canonical column names used when resolving
   *          correlated subquery references
   * @param unqualifiedColumnMapping
   *          mapping from unqualified column names to canonical field names
   * @param correlationContext
   *          correlation context describing qualifier aware column aliases
   * @return aggregate rows and associated column metadata
   * @throws IOException
   *           if reading the records fails
   */
  public static AggregateResult evaluate(RecordReader reader, AggregatePlan plan, Expression residual,
      Expression having, List<OrderKey> orderBy, SubqueryExecutor subqueryExecutor, List<String> outerQualifiers,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping,
      Map<String, Map<String, String>> correlationContext) throws IOException {
    List<GroupExpression> groupExpressions = plan.groupExpressions();
    final List<GroupingSet> groupingSets = plan.groupingSets();
    List<GroupTypeTracker> groupTrackers = new ArrayList<>(groupExpressions.size());
    for (int i = 0; i < groupExpressions.size(); i++) {
      groupTrackers.add(new GroupTypeTracker());
    }

    final Map<String, Map<String, String>> normalizedCorrelationContext = ColumnMappingUtil
        .normaliseQualifierMapping(correlationContext);

    final Map<String, GroupedScalarSubquery> groupedSubqueries = new HashMap<>();
    Map<Integer, GroupedScalarSubquery> scalarSubqueries = new HashMap<>();
    Map<Integer, GroupTypeTracker> scalarTypes = new HashMap<>();
    for (int index = 0; index < plan.resultColumns().size(); index++) {
      ResultColumn resultColumn = plan.resultColumns().get(index);
      if (resultColumn.kind() == ColumnKind.EXPRESSION) {
        scalarTypes.put(index, new GroupTypeTracker());
      }
      Select subquery = resultColumn.subquery();
      if (subquery != null) {
        Objects.requireNonNull(subqueryExecutor, "Scalar subqueries require a subquery executor");
        scalarSubqueries.put(index,
            groupedSubqueries.computeIfAbsent(subquery.toString(),
                text -> new GroupedScalarSubquery(subquery, groupExpressions, subqueryExecutor,
                    CorrelationMappings.of(outerQualifiers, qualifierColumnMapping, unqualifiedColumnMapping))));
        scalarTypes.put(index, new GroupTypeTracker());
      }
    }

    Map<Integer, Expression> projectionExpressions = new HashMap<>();
    for (int index = 0; index < plan.resultColumns().size(); index++) {
      ResultColumn column = plan.resultColumns().get(index);
      if (column.kind() == ColumnKind.EXPRESSION) {
        projectionExpressions.put(index, parseGroupedExpression(column.expressionText()));
      }
    }
    List<Expression> groupedScalars = new ArrayList<>(projectionExpressions.values());
    groupedScalars.add(having);
    if (orderBy != null) {
      orderBy.forEach(key -> groupedScalars.add(key.expression()));
    }
    for (Expression expression : groupedScalars) {
      if (expression != null) {
        expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
          @Override
          public <S> Void visit(Function function, S context) {
            return isAggregateName(function.getName()) ? null : super.visit(function, context);
          }

          @Override
          public <S> Void visit(ParenthesedSelect select, S context) {
            return visit((Select) select, context);
          }

          @Override
          public <S> Void visit(AnyComparisonExpression comparison, S context) {
            return visit(comparison.getSelect(), context);
          }

          @Override
          public <S> Void visit(Select select, S context) {
            Objects.requireNonNull(subqueryExecutor, "Scalar subqueries require a subquery executor");
            if (expression == having) {
              Set<String> aliases = plan.resultColumns().stream().map(column -> Identifier.lookupKey(column.label()))
                  .collect(Collectors.toSet());
              GroupedScalarSubquery.validateCorrelations(select, groupExpressions, subqueryExecutor,
                  CorrelationMappings.of(outerQualifiers, qualifierColumnMapping, unqualifiedColumnMapping), aliases);
              return null;
            }
            groupedSubqueries.computeIfAbsent(select.toString(),
                text -> new GroupedScalarSubquery(select, groupExpressions, subqueryExecutor,
                    CorrelationMappings.of(outerQualifiers, qualifierColumnMapping, unqualifiedColumnMapping)));
            return null;
          }
        }, null);
      }
    }
    int aggregateCount = plan.specs().size();
    int[] aggregateSqlTypes = new int[aggregateCount];
    for (int i = 0; i < aggregateCount; i++) {
      aggregateSqlTypes[i] = AggregateAccumulator.create(plan.specs().get(i)).sqlType();
    }

    Map<GroupKey, GroupState> states = new LinkedHashMap<>();
    Predicate<Column> booleanColumn = column -> false;

    Schema inputSchema = null;
    try (RecordReader autoClose = reader) {
      GenericRecord rec = autoClose.read();
      ExpressionEvaluator whereEval = null;
      ValueExpressionEvaluator valueEval = null;

      while (rec != null) {
        if (inputSchema == null) {
          inputSchema = rec.getSchema();
          if (residual != null) {
            whereEval = new ExpressionEvaluator(inputSchema, subqueryExecutor, outerQualifiers, qualifierColumnMapping,
                unqualifiedColumnMapping);
          }
          if (having != null) {
            booleanColumn = booleanColumnPredicate(inputSchema, qualifierColumnMapping, unqualifiedColumnMapping);
          }
          Map<String, Map<String, String>> inputContext = qualifierColumnMapping == null
              || qualifierColumnMapping.isEmpty()
                  ? inputRowCorrelationContext(inputSchema, normalizedCorrelationContext)
                  : normalizedCorrelationContext;
          CorrelationMappings mappings = new CorrelationMappings(outerQualifiers, qualifierColumnMapping,
              unqualifiedColumnMapping, inputContext);
          valueEval = new ValueExpressionEvaluator(inputSchema, subqueryExecutor, mappings, WindowState.empty());
        }

        boolean matches = residual == null || whereEval.eval(residual, rec);
        if (matches) {
          List<Object> groupValues = evaluateGroupValues(groupExpressions, valueEval, rec, groupTrackers);
          for (int setIndex = 0; setIndex < groupingSets.size(); setIndex++) {
            GroupingSet groupingSet = groupingSets.get(setIndex);
            List<Object> keyValues = keyValuesForGroupingSet(groupValues, groupingSet);
            GroupKey key = new GroupKey(setIndex, keyValues);
            GroupState state = states.get(key);
            if (state == null) {
              List<Object> projected = projectGroupValuesForSet(groupValues, groupingSet, groupExpressions.size());
              List<Operand> sources = new ArrayList<>(groupExpressions.size());
              for (int index = 0; index < groupExpressions.size(); index++) {
                Operand source = valueEval.sourceOperand(groupExpressions.get(index).expression(),
                    groupValues.get(index), rec);
                sources.add(groupingSet.contains(index) ? source : new Operand(null, source.declaration()));
              }
              state = new GroupState(projected, sources, plan.specs(), setIndex);
              states.put(key, state);
            }
            state.add(valueEval, rec);
          }
        }

        rec = autoClose.read();
      }
    }

    if (states.isEmpty() && groupExpressions.isEmpty()) {
      for (int i = 0; i < groupingSets.size(); i++) {
        GroupState state = new GroupState(List.of(), List.of(), plan.specs(), i);
        states.put(new GroupKey(i, List.of()), state);
      }
    }

    boolean[] aggregateTypeObserved = new boolean[aggregateCount];
    for (GroupState state : states.values()) {
      for (int i = 0; i < aggregateCount; i++) {
        if (!aggregateTypeObserved[i]) {
          aggregateSqlTypes[i] = state.accumulator(i).sqlType();
          aggregateTypeObserved[i] = true;
        }
      }
    }

    List<Integer> groupSqlTypes = new ArrayList<>(groupTrackers.size());
    for (GroupTypeTracker tracker : groupTrackers) {
      groupSqlTypes.add(tracker.sqlType());
    }

    Map<String, GroupedExpression> scalarExpressions = new HashMap<>();
    List<AggregatedRow> rows = new ArrayList<>();
    Expression normalizedHaving = ExpressionEvaluator.unwrapParenthesis(having);
    ScalarExecution execution = new ScalarExecution(subqueryExecutor, outerQualifiers, normalizedCorrelationContext,
        scalarExpressions, groupedSubqueries);

    for (GroupState state : states.values()) {
      List<Operand> aggregateOperands = state.results();
      List<Object> row = buildRow(plan, state, aggregateOperands, scalarSubqueries, projectionExpressions, execution,
          inputSchema);
      boolean include = true;
      if (normalizedHaving != null) {
        HavingEvaluator evaluator = new HavingEvaluator(plan, aggregateOperands,
            buildLabelLookup(plan, row, state.groupValues()), subqueryExecutor, outerQualifiers,
            normalizedCorrelationContext, booleanColumn, inputSchema, new GroupEvaluation(state.groupValues(),
                state.groupOperands(), state.groupingSetIndex(), scalarExpressions, Map.of(), state.scalarResults()));
        include = evaluator.eval(normalizedHaving);
      }
      if (include) {
        for (var entry : scalarTypes.entrySet()) {
          int index = entry.getKey();
          Object value = resolveScalarValue(row.get(index));
          row.set(index, value);
          entry.getValue().track(value);
        }
        rows.add(new AggregatedRow(row, state.groupValues(), state.groupOperands(), aggregateOperands,
            state.scalarResults(), state.groupingSetIndex()));
      }
    }

    Map<AggregatedRow, List<Object>> sortKeyValues = Map.of();
    if (orderBy != null && !orderBy.isEmpty()) {
      sortKeyValues = sortAggregatedRows(rows, plan, orderBy, execution, inputSchema);
    }

    List<Integer> columnSqlTypes = new ArrayList<>(plan.resultColumns().size());
    for (int index = 0; index < plan.resultColumns().size(); index++) {
      ResultColumn column = plan.resultColumns().get(index);
      if (column.isAggregate()) {
        columnSqlTypes.add(aggregateSqlTypes[column.aggregateIndex()]);
      } else if (column.isGrouping()) {
        columnSqlTypes.add(Types.INTEGER);
      } else if (column.subquery() != null) {
        int observed = scalarTypes.get(index).sqlType();
        columnSqlTypes.add(observed == Types.OTHER ? scalarSubqueries.get(index).declaredSqlType() : observed);
      } else if (column.kind() == ColumnKind.EXPRESSION) {
        columnSqlTypes.add(scalarTypes.get(index).sqlType());
      } else {
        columnSqlTypes.add(groupSqlTypes.isEmpty() ? Types.OTHER : groupSqlTypes.get(column.groupIndex()));
      }
    }

    List<List<Object>> projectedRows = rows.stream().map(AggregatedRow::rowValues).toList();
    List<List<Object>> projectedSortKeys = sortKeyValues.isEmpty()
        ? List.of()
        : rows.stream().map(sortKeyValues::get).toList();

    return new AggregateResult(List.copyOf(projectedRows), List.copyOf(columnSqlTypes), List.copyOf(projectedSortKeys));
  }

  /**
   * Evaluates sort keys once per group, then sorts using the cached values.
   * Identifier accessors prefer exact names, with an unquoted fallback for quoted
   * lowercase names.
   *
   * @param rows
   *          completed groups to sort
   * @param plan
   *          aggregate plan
   * @param orderBy
   *          ordering expressions
   * @param execution
   *          scalar execution context
   * @param inputSchema
   *          aggregate input schema for quotient policy bounds, or null
   * @return the precomputed sort key values per group, keyed by the same row
   *         instances the caller holds
   */
  private static Map<AggregatedRow, List<Object>> sortAggregatedRows(List<AggregatedRow> rows, AggregatePlan plan,
      List<OrderKey> orderBy, ScalarExecution execution, Schema inputSchema) {
    Map<String, OrderValueAccessor> accessorByColumn = buildOrderAccessors(plan);
    List<OrderValueAccessor> accessors = new ArrayList<>(orderBy.size());
    Map<String, Integer> groupIndexes = groupIndexLookup(plan.groupExpressions());
    for (OrderKey key : orderBy) {
      OrderValueAccessor accessor = null;
      if (key.projectionIndex() >= 0) {
        accessor = OrderValueAccessor.projection(key.projectionIndex());
      } else {
        Expression expression = key.expression();
        if (expression == null) {
          Column reference = new Column(key.column());
          if (key.qualifier() != null) {
            reference.setTable(new Table(key.qualifier()));
          }
          expression = reference;
        }
        Integer groupIndex = findGroupIndex(expression, groupIndexes, plan.groupExpressions(), plan.columnBinding());
        if (groupIndex != null) {
          accessor = OrderValueAccessor.groupValue(groupIndex);
        } else if (!(expression instanceof Column) || plan.columnBinding() == null) {
          accessor = accessorByColumn.get(Identifier.lookupKey(expression.toString()));
        }
        if (accessor == null && key.expression() == null && key.qualifier() == null) {
          String columnKey = Identifier.lookupKey(key.column());
          accessor = accessorByColumn.get(columnKey);
          if (accessor == null) {
            String alternative = ColumnMappingUtil.alternativeColumnKey(columnKey);
            if (alternative != null) {
              accessor = accessorByColumn.get(alternative);
            }
          }
        }
      }
      if (accessor == null && key.expression() == null) {
        throw syntaxFailure(
            "ORDER BY column '" + key.column() + "' is not present in the SELECT list or grouping expressions");
      }
      accessors.add(accessor);
    }
    boolean needsEvaluator = accessors.contains(null);
    Map<AggregatedRow, List<Object>> sortKeys = new HashMap<>();
    for (AggregatedRow row : rows) {
      HavingEvaluator evaluator = needsEvaluator
          ? new HavingEvaluator(plan, row.aggregateOperands(),
              buildLabelLookup(plan, row.rowValues(), row.groupValues()), execution.subqueryExecutor(),
              execution.outerQualifiers(), execution.correlationContext(), column -> false, inputSchema,
              new GroupEvaluation(row.groupValues(), row.groupOperands(), row.groupingSetIndex(),
                  execution.scalarExpressions(), execution.subqueries(), row.scalarResults()))
          : null;
      List<Object> values = new ArrayList<>(orderBy.size());
      for (int index = 0; index < orderBy.size(); index++) {
        OrderValueAccessor accessor = accessors.get(index);
        values.add(accessor == null ? evaluator.value(orderBy.get(index).expression()) : accessor.value(row));
      }
      sortKeys.put(row, values);
    }
    Comparator<AggregatedRow> comparator = (left, right) -> {
      for (int index = 0; index < orderBy.size(); index++) {
        int cmp = compareOrderValues(sortKeys.get(left).get(index), sortKeys.get(right).get(index), orderBy.get(index));
        if (cmp != 0) {
          return cmp;
        }
      }
      return 0;
    };
    rows.sort(comparator);
    return sortKeys;
  }

  /**
   * Compares two precomputed ORDER BY key values under a single ordering key,
   * applying the key's direction and NULL placement. Two rows are peers when this
   * comparison is zero for every ordering key (10.10 GR 1 i).
   *
   * @param left
   *          the left key value
   * @param right
   *          the right key value
   * @param key
   *          the ordering key describing direction and NULL placement
   * @return negative when {@code left} sorts first, zero when the values are
   *         peers under the key, positive otherwise
   */
  static int compareOrderValues(Object left, Object right, OrderKey key) {
    boolean hasNull = left == null || right == null;
    int nullCmp = OrderingUtil.compareNulls(left, right, key.asc(), key.nullOrdering());
    if (nullCmp != 0) {
      return nullCmp;
    }
    if (hasNull) {
      return 0;
    }
    int cmp = SqlComparisons.typedCompare(left, right);
    if (cmp == 0) {
      return 0;
    }
    return key.asc() ? cmp : -cmp;
  }

  /**
   * Builds the peer relation for WITH TIES over precomputed ORDER BY key values:
   * two rows are peers when no ordering key distinguishes them, so the rows are
   * not distinct with respect to the sort specifications (10.10 GR 1 i).
   *
   * @param orderBy
   *          the ordering keys the key values were computed under
   * @return the peer predicate, or {@code null} when there are no ordering keys
   */
  public static BiPredicate<List<Object>, List<Object>> peersPredicate(List<OrderKey> orderBy) {
    if (orderBy == null || orderBy.isEmpty()) {
      return null;
    }
    List<OrderKey> keys = List.copyOf(orderBy);
    return (left, right) -> {
      for (int index = 0; index < keys.size(); index++) {
        if (compareOrderValues(left.get(index), right.get(index), keys.get(index)) != 0) {
          return false;
        }
      }
      return true;
    };
  }

  /**
   * Parses an expression stored in aggregate projection metadata.
   *
   * @param text
   *          SQL expression text
   * @return parsed expression
   * @throws IllegalArgumentException
   *           if parsing fails
   */
  private static Expression parseGroupedExpression(String text) {
    try {
      return JSqlParserSupport.parseExpression(text);
    } catch (net.sf.jsqlparser.JSQLParserException e) {
      throw new IllegalArgumentException("Invalid grouped expression: " + text, e);
    }
  }

  private static Map<String, OrderValueAccessor> buildOrderAccessors(AggregatePlan plan) {
    Map<String, OrderValueAccessor> mapping = new HashMap<>();
    List<ResultColumn> columns = plan.resultColumns();
    for (int i = 0; i < columns.size(); i++) {
      ResultColumn column = columns.get(i);
      registerOrderAccessor(mapping, column.label(), OrderValueAccessor.projection(i));
      if (column.isAggregate()) {
        AggregateSpec spec = plan.specs().get(column.aggregateIndex());
        OrderValueAccessor aggregateAccessor = OrderValueAccessor.aggregate(column.aggregateIndex());
        registerOrderAccessor(mapping, spec.label(), aggregateAccessor);
        registerOrderAccessor(mapping, aggregateExpressionText(spec), aggregateAccessor);
      } else if (column.isGrouping() || column.kind() == ColumnKind.EXPRESSION) {
        registerOrderAccessor(mapping, column.expressionText(), OrderValueAccessor.projection(i));
      } else if (column.subquery() != null) {
        registerOrderAccessor(mapping, column.subquery().toString(), OrderValueAccessor.projection(i));
        registerOrderAccessor(mapping, "(" + column.subquery() + ")", OrderValueAccessor.projection(i));
      } else if (column.isGroup()) {
        GroupExpression group = plan.groupExpressions().get(column.groupIndex());
        OrderValueAccessor groupAccessor = OrderValueAccessor.groupValue(column.groupIndex());
        registerOrderAccessor(mapping, group.label(), groupAccessor);
        registerOrderAccessor(mapping, group.expression().toString(), groupAccessor);
      }
    }
    List<GroupExpression> groups = plan.groupExpressions();
    for (int i = 0; i < groups.size(); i++) {
      GroupExpression group = groups.get(i);
      registerOrderAccessor(mapping, group.label(), OrderValueAccessor.groupValue(i));
      registerOrderAccessor(mapping, group.expression().toString(), OrderValueAccessor.groupValue(i));
    }
    registerGroupingFunctionAccessors(mapping, plan);
    return mapping;
  }

  private static void registerGroupingFunctionAccessors(Map<String, OrderValueAccessor> mapping, AggregatePlan plan) {
    List<GroupExpression> groups = plan.groupExpressions();
    for (int i = 0; i < groups.size(); i++) {
      GroupExpression group = groups.get(i);
      OrderValueAccessor accessor = OrderValueAccessor.groupingFunction(List.of(i), plan);
      registerOrderAccessor(mapping, "GROUPING(" + group.label() + ")", accessor);
      registerOrderAccessor(mapping, "GROUPING(" + group.expression() + ")", accessor);
    }
  }

  private static void registerOrderAccessor(Map<String, OrderValueAccessor> mapping, String key,
      OrderValueAccessor accessor) {
    if (key == null || key.isBlank() || accessor == null) {
      return;
    }
    String normalized = Identifier.lookupKey(key);
    if (normalized != null) {
      mapping.putIfAbsent(normalized, accessor);
    }
  }

  private enum OrderValueKind {
    PROJECTION, GROUP, AGGREGATE, GROUPING_FUNCTION
  }

  private static final class OrderValueAccessor {
    private final OrderValueKind kind;
    private final int index;
    private final List<Integer> groupingIndexes;
    private final AggregatePlan plan;

    private OrderValueAccessor(OrderValueKind kind, int index, List<Integer> groupingIndexes, AggregatePlan plan) {
      this.kind = kind;
      this.index = index;
      this.groupingIndexes = groupingIndexes == null ? List.of() : groupingIndexes;
      this.plan = plan;
    }

    static OrderValueAccessor projection(int index) {
      return new OrderValueAccessor(OrderValueKind.PROJECTION, index, List.of(), null);
    }

    static OrderValueAccessor groupValue(int index) {
      return new OrderValueAccessor(OrderValueKind.GROUP, index, List.of(), null);
    }

    static OrderValueAccessor aggregate(int index) {
      return new OrderValueAccessor(OrderValueKind.AGGREGATE, index, List.of(), null);
    }

    static OrderValueAccessor groupingFunction(List<Integer> indexes, AggregatePlan plan) {
      return new OrderValueAccessor(OrderValueKind.GROUPING_FUNCTION, -1, indexes, plan);
    }

    Object value(AggregatedRow row) {
      return switch (kind) {
        case PROJECTION -> row.rowValues().get(index);
        case GROUP -> row.groupValues().get(index);
        case AGGREGATE -> row.aggregateOperands().get(index).engineValue();
        case GROUPING_FUNCTION -> groupingValue(plan, row.groupingSetIndex(), groupingIndexes);
      };
    }
  }

  private static final class AggregatedRow {
    private final List<Object> rowValues;
    private final List<Object> groupValues;
    private final List<Operand> groupOperands;
    private final List<Operand> aggregateOperands;
    private final Map<String, SubqueryExecutor.SubqueryResult> scalarResults;
    private final int groupingSetIndex;

    AggregatedRow(List<Object> rowValues, List<Object> groupValues, List<Operand> groupOperands,
        List<Operand> aggregateOperands, Map<String, SubqueryExecutor.SubqueryResult> scalarResults,
        int groupingSetIndex) {
      this.rowValues = immutableListAllowingNulls(rowValues);
      this.groupValues = immutableListAllowingNulls(groupValues);
      this.groupOperands = groupOperands;
      this.aggregateOperands = immutableListAllowingNulls(aggregateOperands);
      // GroupState owns this cache; it lives exactly as long as the group.
      this.scalarResults = scalarResults;
      this.groupingSetIndex = groupingSetIndex;
    }

    List<Object> rowValues() {
      return rowValues;
    }

    List<Object> groupValues() {
      return groupValues;
    }

    /**
     * Returns grouping sources without JDBC wall-clock normalization.
     *
     * @return typed grouping operands
     */
    List<Operand> groupOperands() {
      return groupOperands;
    }

    /**
     * Returns the grouped scalar subquery results shared by this row's group.
     *
     * @return per-subquery result cache owned by the group
     */
    Map<String, SubqueryExecutor.SubqueryResult> scalarResults() {
      return scalarResults;
    }

    /**
     * Returns aggregate sources for grouped expressions and ordering.
     *
     * @return aggregate values and declarations
     */
    List<Operand> aggregateOperands() {
      return aggregateOperands;
    }

    int groupingSetIndex() {
      return groupingSetIndex;
    }
  }

  private static String aggregateExpressionText(AggregateSpec spec) {
    if (spec.countStar()) {
      return "COUNT(*)";
    }
    if (spec.arguments().isEmpty()) {
      return spec.type().name();
    }
    return spec.type().name() + "(" + spec.arguments().stream().map(Object::toString).collect(Collectors.joining(", "))
        + ")";
  }

  /**
   * Evaluates each grouping expression once using its ordinary engine
   * representation.
   *
   * @param groupExpressions
   *          grouping expressions
   * @param eval
   *          source evaluator
   * @param record
   *          current row
   * @param trackers
   *          observed result types
   * @return engine values
   */
  private static List<Object> evaluateGroupValues(List<GroupExpression> groupExpressions, ValueExpressionEvaluator eval,
      GenericRecord record, List<GroupTypeTracker> trackers) {
    List<Object> values = new ArrayList<>(groupExpressions.size());
    for (int i = 0; i < groupExpressions.size(); i++) {
      Expression expression = groupExpressions.get(i).expression();
      Object value = eval.eval(expression, record);
      values.add(value);
      trackers.get(i).track(value);
    }
    return values;
  }

  /**
   * Extract the subset of grouping values that participate in a grouping set to
   * form a key.
   *
   * @param groupValues
   *          evaluated grouping expression values for a record
   * @param groupingSet
   *          grouping set definition
   * @return values in key order for the grouping set
   */
  private static List<Object> keyValuesForGroupingSet(List<Object> groupValues, GroupingSet groupingSet) {
    if (groupingSet.indexes().isEmpty()) {
      return List.of();
    }
    List<Object> values = new ArrayList<>(groupingSet.indexes().size());
    for (Integer index : groupingSet.indexes()) {
      values.add(groupValues.get(index));
    }
    return values;
  }

  /**
   * Produce the grouping values that should appear in the result row for a
   * specific grouping set, inserting {@code null} for suppressed expressions.
   *
   * @param groupValues
   *          evaluated grouping expression values for the record
   * @param groupingSet
   *          grouping set definition being processed
   * @param expressionCount
   *          total number of grouping expressions in the SELECT
   * @return list of values aligned with the grouping expressions
   */
  private static List<Object> projectGroupValuesForSet(List<Object> groupValues, GroupingSet groupingSet,
      int expressionCount) {
    if (expressionCount == 0) {
      return List.of();
    }
    List<Object> projected = new ArrayList<>(expressionCount);
    for (int i = 0; i < expressionCount; i++) {
      projected.add(groupingSet.contains(i) ? groupValues.get(i) : null);
    }
    return projected;
  }

  /**
   * Compute the integer value produced by a GROUPING function for the specified
   * grouping set.
   *
   * @param plan
   *          aggregate plan describing grouping sets
   * @param groupingSetIndex
   *          index of the grouping set currently being processed
   * @param groupingIndexes
   *          grouping expression indexes referenced by the GROUPING function
   * @return integer bitmask describing which expressions are aggregated
   */
  private static int groupingValue(AggregatePlan plan, int groupingSetIndex, List<Integer> groupingIndexes) {
    if (groupingIndexes.isEmpty()) {
      return 0;
    }
    if (groupingSetIndex < 0 || groupingSetIndex >= plan.groupingSets().size()) {
      throw new IllegalArgumentException("Grouping set index out of bounds: " + groupingSetIndex);
    }
    GroupingSet groupingSet = plan.groupingSets().get(groupingSetIndex);
    int value = 0;
    for (Integer index : groupingIndexes) {
      value <<= 1;
      if (!groupingSet.contains(index)) {
        value |= 1;
      }
    }
    return value;
  }

  /**
   * Builds a row with scalar projections deferred until HAVING or output needs
   * them.
   *
   * @param plan
   *          aggregate projection plan
   * @param state
   *          current group's values and grouping set
   * @param aggregateOperands
   *          computed aggregate values with their source declarations
   * @param scalarSubqueries
   *          scalar evaluators indexed by projection position
   * @param projectionExpressions
   *          parsed scalar projections
   * @param execution
   *          shared scalar execution dependencies
   * @param inputSchema
   *          aggregate input schema for quotient policy bounds, or null
   * @return mutable row whose scalar placeholders share one cached value per
   *         group
   */
  private static List<Object> buildRow(AggregatePlan plan, GroupState state, List<Operand> aggregateOperands,
      Map<Integer, GroupedScalarSubquery> scalarSubqueries, Map<Integer, Expression> projectionExpressions,
      ScalarExecution execution, Schema inputSchema) {
    List<Object> row = new ArrayList<>(plan.resultColumns().size());
    for (int index = 0; index < plan.resultColumns().size(); index++) {
      ResultColumn column = plan.resultColumns().get(index);
      if (column.isAggregate()) {
        row.add(aggregateOperands.get(column.aggregateIndex()).engineValue());
      } else if (column.isGrouping()) {
        row.add(groupingValue(plan, state.groupingSetIndex(), column.groupingIndexes()));
      } else if (column.subquery() != null) {
        GroupedScalarSubquery subquery = scalarSubqueries.get(index);
        row.add(new LazyScalarValue(() -> subquery.evaluate(state.groupOperands(), state.scalarResults())));
      } else if (column.kind() == ColumnKind.EXPRESSION) {
        row.add(null);
      } else {
        row.add(state.groupValues().get(column.groupIndex()));
      }
    }
    if (!projectionExpressions.isEmpty()) {
      Map<String, Object> labels = buildLabelLookup(plan, row, state.groupValues());
      HavingEvaluator evaluator = new HavingEvaluator(plan, aggregateOperands, labels, execution.subqueryExecutor(),
          execution.outerQualifiers(), execution.correlationContext(), column -> false, inputSchema,
          new GroupEvaluation(state.groupValues(), state.groupOperands(), state.groupingSetIndex(),
              execution.scalarExpressions(), execution.subqueries(), state.scalarResults()));
      for (int index = 0; index < plan.resultColumns().size(); index++) {
        ResultColumn column = plan.resultColumns().get(index);
        if (column.kind() == ColumnKind.EXPRESSION) {
          Expression expression = projectionExpressions.get(index);
          row.set(index, new LazyScalarValue(() -> evaluator.value(expression)));
        }
      }
    }
    return row;
  }

  /**
   * Resolves a deferred scalar projection when its value is needed.
   *
   * @param value
   *          ordinary value or deferred scalar
   * @return resolved value, including null
   */
  private static Object resolveScalarValue(Object value) {
    return value instanceof LazyScalarValue scalar ? scalar.get() : value;
  }

  /** Caches a scalar projection once per group, including a NULL result. */
  private static final class LazyScalarValue {
    private final Supplier<Object> evaluation;
    private boolean resolved;
    private Object value;

    /**
     * Creates a deferred scalar for one group's current bindings.
     *
     * @param evaluation
     *          scalar computation
     */
    private LazyScalarValue(Supplier<Object> evaluation) {
      this.evaluation = evaluation;
    }

    /**
     * Returns the scalar, evaluating it only on the first access.
     *
     * @return scalar value, including null
     */
    private Object get() {
      if (!resolved) {
        value = evaluation.get();
        resolved = true;
      }
      return value;
    }
  }

  private static Map<String, Object> buildLabelLookup(AggregatePlan plan, List<Object> rowValues,
      List<Object> groupValues) {
    Map<String, Object> map = new HashMap<>();
    List<ResultColumn> columns = plan.resultColumns();
    for (int i = 0; i < columns.size(); i++) {
      String label = columns.get(i).label();
      if (label != null && !label.isBlank()) {
        String normalized = Identifier.lookupKey(label);
        if (normalized != null) {
          map.put(normalized, rowValues.get(i));
        }
      }
    }
    List<GroupExpression> groups = plan.groupExpressions();
    for (int i = 0; i < groups.size(); i++) {
      String label = groups.get(i).label();
      if (label != null && !label.isBlank()) {
        String normalized = Identifier.lookupKey(label);
        if (normalized != null) {
          map.putIfAbsent(normalized, groupValues.get(i));
        }
      }
    }
    return map;
  }

  /**
   * Create an immutable list from the supplied values while preserving any null
   * elements.
   *
   * <p>
   * {@link List#copyOf(Collection)} rejects null entries, but GROUPING SETS
   * require nulls to represent suppressed grouping expressions. This method
   * ensures the returned list is immutable yet retains those null placeholders.
   *
   * @param values
   *          source list, which must be non-null but may contain null elements
   * @return an immutable list containing the same elements, including nulls, as
   *         {@code values}
   */
  private static <T> List<T> immutableListAllowingNulls(List<T> values) {
    Objects.requireNonNull(values, "values");
    return Collections.unmodifiableList(new ArrayList<>(values));
  }

  private static final class GroupState {
    private final List<Object> groupValues;
    private final List<Operand> groupOperands;
    private final AggregateAccumulator[] accumulators;
    private final int groupingSetIndex;
    // One entry per grouped scalar subquery text; the map dies with the group,
    // keeping ORDER BY reuse from retaining unrelated groups.
    private final Map<String, SubqueryExecutor.SubqueryResult> scalarResults = new HashMap<>();

    GroupState(List<Object> groupValues, List<Operand> groupOperands, List<AggregateSpec> specs, int groupingSetIndex) {
      this.groupValues = immutableListAllowingNulls(groupValues);
      this.groupOperands = immutableListAllowingNulls(groupOperands);
      this.groupingSetIndex = groupingSetIndex;
      this.accumulators = new AggregateAccumulator[specs.size()];
      for (int i = 0; i < specs.size(); i++) {
        this.accumulators[i] = AggregateAccumulator.create(specs.get(i));
      }
    }

    void add(ValueExpressionEvaluator eval, GenericRecord record) {
      for (AggregateAccumulator accumulator : accumulators) {
        accumulator.add(eval, record);
      }
    }

    List<Object> groupValues() {
      return groupValues;
    }

    /**
     * Returns grouping sources without JDBC wall-clock normalization.
     *
     * @return typed grouping operands
     */
    List<Operand> groupOperands() {
      return groupOperands;
    }

    /**
     * Returns this group's grouped scalar subquery results, shared by every row and
     * clause evaluation of the group.
     *
     * @return per-subquery result cache owned by this group
     */
    Map<String, SubqueryExecutor.SubqueryResult> scalarResults() {
      return scalarResults;
    }

    int groupingSetIndex() {
      return groupingSetIndex;
    }

    AggregateAccumulator accumulator(int index) {
      if (index < 0 || index >= accumulators.length) {
        throw new IllegalArgumentException("Accumulator index out of bounds: " + index);
      }
      return accumulators[index];
    }

    /**
     * Captures aggregate results while retaining selected input declarations.
     *
     * @return typed aggregate results in plan order
     */
    List<Operand> results() {
      List<Operand> values = new ArrayList<>(accumulators.length);
      for (AggregateAccumulator accumulator : accumulators) {
        values.add(accumulator.resultOperand());
      }
      return immutableListAllowingNulls(values);
    }
  }

  /**
   * Identifies a group within a grouping set using a cached content hash.
   *
   * <p>
   * The caller must not modify the supplied values list after construction:
   * scalar-only lists are retained directly, and mutation would invalidate the
   * cached hash and map membership.
   */
  private static final class GroupKey {
    private final int groupingSetIndex;
    private final List<Object> values;
    private final int hash;

    /**
     * Creates a key whose values remain stable for its lifetime.
     *
     * @param groupingSetIndex
     *          index of the grouping set
     * @param values
     *          grouping values; the caller must not modify this list after
     *          construction
     */
    GroupKey(int groupingSetIndex, List<Object> values) {
      this.groupingSetIndex = groupingSetIndex;
      this.values = RelationalKeys.row(values);
      this.hash = 31 * groupingSetIndex + this.values.hashCode();
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof GroupKey other)) {
        return false;
      }
      return groupingSetIndex == other.groupingSetIndex && values.equals(other.values);
    }

    @Override
    public int hashCode() {
      return hash;
    }
  }

  private static final class GroupTypeTracker {
    private Class<?> observedType;

    void track(Object value) {
      if (value != null && observedType == null) {
        observedType = value.getClass();
      }
    }

    int sqlType() {
      return sqlTypeForClass(observedType);
    }
  }

  private abstract static class AggregateAccumulator {
    final AggregateSpec spec;
    private final Set<Object> distinctValues;
    Class<?> observedType;

    AggregateAccumulator(AggregateSpec spec) {
      this.spec = spec;
      // MIN and MAX are duplicate-insensitive and retain operand declarations
      // and interval tie handling without storing a duplicate set.
      distinctValues = spec.distinct() && spec.type() != AggregateType.MIN && spec.type() != AggregateType.MAX
          ? new HashSet<>()
          : null;
    }

    static AggregateAccumulator create(AggregateSpec spec) {
      return switch (spec.type()) {
        case COUNT -> new CountAccumulator(spec);
        case SUM -> new SumAccumulator(spec);
        case AVG -> new AvgAccumulator(spec);
        case MAX -> new ExtremumAccumulator(spec, true);
        case MIN -> new ExtremumAccumulator(spec, false);
        case STRING_AGG -> new StringAggAccumulator(spec);
      };
    }

    abstract void add(ValueExpressionEvaluator eval, GenericRecord record);

    abstract Object result();

    /**
     * Returns an aggregate result with its source declaration when applicable.
     *
     * @return result and optional declaration
     */
    Operand resultOperand() {
      return new Operand(result(), null);
    }

    int sqlType() {
      return sqlTypeForClass(observedType);
    }

    Object evaluate(ValueExpressionEvaluator eval, GenericRecord record) {
      if (spec.countStar() || spec.arguments().isEmpty()) {
        return null;
      }
      return evaluate(eval, record, spec.arguments().getFirst());
    }

    Object evaluate(ValueExpressionEvaluator eval, GenericRecord record, Expression argument) {
      return argument == null ? null : eval.eval(argument, record);
    }

    /**
     * Excludes NULL operands and duplicates using the same content keys as SQL
     * DISTINCT and GROUP BY. Each accumulator owns its keys for one grouping set.
     *
     * @param value
     *          evaluated aggregate operand
     * @return whether the operand contributes to this aggregate
     */
    boolean accepts(Object value) {
      return value != null && (distinctValues == null || distinctValues.add(RelationalKeys.value(value)));
    }

    void trackType(Object value) {
      if (value != null && observedType == null) {
        observedType = value.getClass();
      }
    }

    /**
     * Materializes an exact interval total and classifies result overflow.
     *
     * @param total
     *          accumulated interval components
     * @param divisor
     *          one for SUM or the operand count for AVG
     * @return the sum or average
     */
    TemporalInterval intervalResult(TemporalInterval.Accumulator total, long divisor) {
      try {
        return total.result(divisor);
      } catch (ArithmeticException overflow) {
        throw SqlExceptions.numericRangeFailure(spec.type() + " over INTERVAL values overflows the interval range");
      }
    }

    /**
     * Rejects an operand that mixes the interval and non-interval domains of one
     * SUM or AVG aggregate (#365).
     *
     * @return the exception carrying SQLState 42000
     */
    IllegalArgumentException rejectMixedOperandDomain() {
      return syntaxFailure(spec.type() + " cannot mix INTERVAL operands with other operand types");
    }
  }

  private static final class CountAccumulator extends AggregateAccumulator {
    private long count = 0L;

    CountAccumulator(AggregateSpec spec) {
      super(spec);
    }

    @Override
    void add(ValueExpressionEvaluator eval, GenericRecord record) {
      if (spec.countStar()) {
        count++;
        return;
      }
      Object value = evaluate(eval, record);
      if (accepts(value)) {
        trackType(value);
        count++;
      }
    }

    @Override
    Object result() {
      return count;
    }

    @Override
    int sqlType() {
      return Types.BIGINT;
    }
  }

  /**
   * Sums the non-finite FLOAT and DOUBLE operands of one aggregate so IEEE NaN
   * and infinities carry through the result, the way binary double arithmetic
   * preserves them, while finite operands keep their exact decimal accumulation.
   */
  private static final class NonFiniteSum {
    private Double sum;

    /**
     * Tracks one evaluated operand.
     *
     * @param value
     *          the operand, possibly null
     * @return whether the operand was a non-finite approximate value, which callers
     *         must keep out of decimal accumulation
     */
    boolean add(Object value) {
      if (!(value instanceof Float) && !(value instanceof Double)) {
        return false;
      }
      double doubleValue = ((Number) value).doubleValue();
      if (Double.isFinite(doubleValue)) {
        return false;
      }
      sum = sum == null ? doubleValue : sum + doubleValue;
      return true;
    }

    /**
     * Returns the accumulated sum of the tracked operands.
     *
     * @return the IEEE sum of the non-finite operands, or null when no operand was
     *         tracked
     */
    Double result() {
      return sum;
    }
  }

  /**
   * Accumulates numeric sums, promoting approximate inputs to DOUBLE, and folds
   * INTERVAL operands into an interval sum (#365).
   */
  private static final class SumAccumulator extends AggregateAccumulator {
    private BigDecimal sum = BigDecimal.ZERO;
    private final NonFiniteSum nonFinite = new NonFiniteSum();
    private TemporalInterval.Accumulator intervalSum;
    private boolean seenValue = false;

    SumAccumulator(AggregateSpec spec) {
      super(spec);
    }

    @Override
    void add(ValueExpressionEvaluator eval, GenericRecord record) {
      Object value = evaluate(eval, record);
      if (!accepts(value)) {
        return;
      }
      if (value instanceof TemporalInterval interval) {
        if (observedType != null && observedType != TemporalInterval.class) {
          throw rejectMixedOperandDomain();
        }
        trackType(value);
        if (intervalSum == null) {
          intervalSum = new TemporalInterval.Accumulator();
        }
        intervalSum.add(interval);
        seenValue = true;
        return;
      }
      if (intervalSum != null) {
        throw rejectMixedOperandDomain();
      }
      trackType(value);
      if (!nonFinite.add(value)) {
        // Bound each input so the accumulation stays cheap (#362); the running
        // sum only grows by bounded operands.
        sum = sum.add(NumericCasts.toBoundedDecimal(toBigDecimal(value)));
      }
      seenValue = true;
    }

    @Override
    Object result() {
      if (!seenValue) {
        return null;
      }
      if (intervalSum != null) {
        return intervalResult(intervalSum, 1);
      }
      Double nonFiniteSum = nonFinite.result();
      if (nonFiniteSum != null) {
        return nonFiniteSum;
      }
      Class<?> type = observedType;
      if (type == Byte.class || type == Short.class || type == Integer.class || type == Long.class) {
        return sum.longValue();
      }
      if (type == BigDecimal.class) {
        return sum;
      }
      return NumericCasts.toFiniteDouble(sum, "SUM overflows the DOUBLE range");
    }

    @Override
    int sqlType() {
      Class<?> type = observedType;
      if (type == null) {
        return Types.DOUBLE;
      }
      if (type == TemporalInterval.class) {
        return Types.OTHER;
      }
      if (type == Byte.class || type == Short.class || type == Integer.class || type == Long.class) {
        return Types.BIGINT;
      }
      if (type == Float.class || type == Double.class) {
        return Types.DOUBLE;
      }
      if (type == BigDecimal.class) {
        return Types.DECIMAL;
      }
      return Types.DOUBLE;
    }
  }

  /**
   * Averages numeric operands, carrying IEEE NaN and infinities through, and
   * averages INTERVAL operands by dividing their sum by the row count (#365).
   */
  private static final class AvgAccumulator extends AggregateAccumulator {
    private BigDecimal sum = BigDecimal.ZERO;
    private final NonFiniteSum nonFinite = new NonFiniteSum();
    private TemporalInterval.Accumulator intervalSum;
    private long count = 0L;

    AvgAccumulator(AggregateSpec spec) {
      super(spec);
    }

    @Override
    void add(ValueExpressionEvaluator eval, GenericRecord record) {
      Object value = evaluate(eval, record);
      if (!accepts(value)) {
        return;
      }
      if (value instanceof TemporalInterval interval) {
        if (observedType != null && observedType != TemporalInterval.class) {
          throw rejectMixedOperandDomain();
        }
        trackType(value);
        if (intervalSum == null) {
          intervalSum = new TemporalInterval.Accumulator();
        }
        intervalSum.add(interval);
        count++;
        return;
      }
      if (intervalSum != null) {
        throw rejectMixedOperandDomain();
      }
      trackType(value);
      if (!nonFinite.add(value)) {
        // Bound each input so the accumulation stays cheap (#362); the running
        // sum only grows by bounded operands.
        sum = sum.add(NumericCasts.toBoundedDecimal(toBigDecimal(value)));
      }
      count++;
    }

    @Override
    Object result() {
      if (count == 0L) {
        return null;
      }
      if (intervalSum != null) {
        return intervalResult(intervalSum, count);
      }
      Double nonFiniteSum = nonFinite.result();
      if (nonFiniteSum != null) {
        return nonFiniteSum / count;
      }
      return sum.divide(BigDecimal.valueOf(count), MathContext.DECIMAL64).doubleValue();
    }

    @Override
    int sqlType() {
      return observedType == TemporalInterval.class ? Types.OTHER : Types.DOUBLE;
    }
  }

  private static final class ExtremumAccumulator extends AggregateAccumulator {
    private Object extremum;
    private Operand source = new Operand(null, null);
    private final boolean isMax;

    ExtremumAccumulator(AggregateSpec spec, boolean isMax) {
      super(spec);
      this.isMax = isMax;
    }

    @Override
    void add(ValueExpressionEvaluator eval, GenericRecord record) {
      Operand candidate = eval.sourceOperand(spec.arguments().getFirst(), record);
      Object value = candidate.engineValue();
      if (value == null) {
        if (extremum == null && source.declaration() == null) {
          source = candidate;
        }
        return;
      }
      trackType(value);
      if (extremum == null) {
        extremum = value;
        source = candidate;
        return;
      }
      int cmp = SqlComparisons.typedCompare(value, extremum);
      if ((isMax && cmp > 0) || (!isMax && cmp < 0)
          || (cmp == 0 && value instanceof TemporalInterval interval && interval.isTemporalDifference())) {
        extremum = value;
        source = candidate;
      }
    }

    @Override
    Operand resultOperand() {
      return source;
    }

    @Override
    Object result() {
      return extremum;
    }
  }

  private static final class StringAggAccumulator extends AggregateAccumulator {
    private final List<String> parts = new ArrayList<>();
    private String separator;

    StringAggAccumulator(AggregateSpec spec) {
      super(spec);
      observedType = String.class;
    }

    @Override
    void add(ValueExpressionEvaluator eval, GenericRecord record) {
      List<Expression> arguments = spec.arguments();
      Object value = evaluate(eval, record, arguments.getFirst());
      if (!accepts(value)) {
        return;
      }
      if (arguments.size() > 1) {
        Object sep = evaluate(eval, record, arguments.get(1));
        if (sep != null) {
          separator = SqlText.valueOf(sep);
        }
      }
      parts.add(SqlText.valueOf(value));
    }

    @Override
    Object result() {
      if (parts.isEmpty()) {
        return null;
      }
      String sep = separator == null ? "" : separator;
      return String.join(sep, parts);
    }

    @Override
    int sqlType() {
      return Types.VARCHAR;
    }
  }

  /**
   * Converts a numeric operand to a decimal without leaking unclassified parse
   * errors, sharing the numeric-operand rules with the rounding-scale bound
   * (#664): integers of any magnitude convert exactly, non-finite approximate
   * values are classified as 22003 instead of reaching
   * {@code BigDecimal.valueOf}'s raw parse error, numeric text follows the CAST
   * rules, and any other non-numeric type is rejected by its SQL type name
   * (42000), as for BOOLEAN. INTERVAL operands never reach this method: SUM and
   * AVG fold them into interval sums (#365), and binary arithmetic rejects them
   * earlier as unsupported temporal arithmetic.
   *
   * @param value
   *          non-null arithmetic or aggregate operand
   * @return the decimal value
   * @throws IllegalArgumentException
   *           if the text is not numeric (SQLState 22018), the approximate value
   *           is NaN or infinite (SQLState 22003), or the operand type is not
   *           numeric (SQLState 42000), as for BOOLEAN
   */
  public static BigDecimal toBigDecimal(Object value) {
    return NumericCasts.toNumericOperand(value);
  }

  private static int sqlTypeForClass(Class<?> cls) {
    if (cls == null) {
      return Types.OTHER;
    }
    if (cls == Byte.class || cls == Short.class || cls == Integer.class) {
      return Types.INTEGER;
    }
    if (cls == Long.class) {
      return Types.BIGINT;
    }
    if (cls == Float.class) {
      return Types.REAL;
    }
    if (cls == Double.class) {
      return Types.DOUBLE;
    }
    if (cls == BigDecimal.class) {
      return Types.DECIMAL;
    }
    if (cls == Boolean.class) {
      return Types.BOOLEAN;
    }
    if (GenericRecord.class.isAssignableFrom(cls)) {
      return Types.STRUCT;
    }
    if (List.class.isAssignableFrom(cls) || Object[].class.isAssignableFrom(cls)) {
      return Types.ARRAY;
    }
    if (cls == String.class || CharSequence.class.isAssignableFrom(cls)) {
      return Types.VARCHAR;
    }
    if (Date.class.isAssignableFrom(cls) || LocalDate.class.isAssignableFrom(cls)) {
      return Types.DATE;
    }
    if (Time.class.isAssignableFrom(cls) || LocalTime.class.isAssignableFrom(cls)) {
      return Types.TIME;
    }
    if (Timestamp.class.isAssignableFrom(cls) || LocalDateTime.class.isAssignableFrom(cls)) {
      return Types.TIMESTAMP;
    }
    return Types.OTHER;
  }

  /**
   * Creates a Boolean type check using source metadata and column mappings.
   *
   * @param schema
   *          the source record schema
   * @param qualifierColumnMapping
   *          qualifier-to-column mappings
   * @param unqualifiedColumnMapping
   *          mappings for unique unqualified columns
   * @return a schema-backed Boolean column predicate
   */
  private static Predicate<Column> booleanColumnPredicate(Schema schema,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping) {
    Map<String, String> columnIndex = new HashMap<>();
    for (Schema.Field field : schema.getFields()) {
      columnIndex.put(Identifier.lookupKey(field.name()), field.name());
    }
    Map<String, Map<String, String>> qualified = ColumnMappingUtil.normaliseQualifierMapping(qualifierColumnMapping);
    Map<String, String> unqualified = ColumnMappingUtil.normaliseUnqualifiedMapping(unqualifiedColumnMapping);
    return column -> {
      String qualifier = column.getTable() == null ? null : column.getTable().getName();
      String canonical = ColumnMappingUtil.canonicalFieldName(qualifier, column.getColumnName(), qualified, unqualified,
          columnIndex);
      Schema.Field field = schema.getField(canonical);
      return field != null && JdbcTypeMapper.nonNullSchema(field.schema()).getType() == Schema.Type.BOOLEAN;
    };
  }

  /**
   * Dependencies shared by scalar projection and ORDER BY evaluations.
   *
   * @param subqueryExecutor
   *          nested query executor
   * @param outerQualifiers
   *          visible source qualifiers
   * @param correlationContext
   *          correlation mappings
   * @param scalarExpressions
   *          execution-local compiled expressions
   * @param subqueries
   *          validated grouped subqueries
   */
  private record ScalarExecution(SubqueryExecutor subqueryExecutor, List<String> outerQualifiers,
      Map<String, Map<String, String>> correlationContext, Map<String, GroupedExpression> scalarExpressions,
      Map<String, GroupedScalarSubquery> subqueries) {
  }

  /**
   * Current group values and the caches shared by its scalar evaluators.
   *
   * @param groupValues
   *          grouping values, including suppressed NULL keys
   * @param groupOperands
   *          source values and declarations, including suppressed NULLs
   * @param groupingSetIndex
   *          current grouping set
   * @param scalarExpressions
   *          execution-local compiled scalar expressions
   * @param groupedSubqueries
   *          validated scalar subqueries inside grouped expressions
   * @param scalarResults
   *          grouped scalar subquery results owned by this group
   */
  private record GroupEvaluation(List<Object> groupValues, List<Operand> groupOperands, int groupingSetIndex,
      Map<String, GroupedExpression> scalarExpressions, Map<String, GroupedScalarSubquery> groupedSubqueries,
      Map<String, SubqueryExecutor.SubqueryResult> scalarResults) {
  }

  private static final class HavingEvaluator {
    private final AggregatePlan plan;
    private final List<Operand> aggregateOperands;
    private final SubqueryExecutor subqueryExecutor;
    // Values can be LazyScalarValue placeholders; every value read must use
    // resolveScalarValue.
    private final Map<String, Object> labelLookup;
    private final List<String> correlatedQualifiers;
    private final Map<String, Map<String, String>> correlationContext;
    private final int groupingSetIndex;
    private final Map<String, Integer> groupIndexLookup;
    private final Predicate<Column> booleanColumn;
    private final List<Object> groupValues;
    private final List<Operand> groupOperands;
    private final Map<String, SubqueryExecutor.SubqueryResult> scalarResults;
    private final Map<String, GroupedExpression> scalarExpressions;
    private final Map<String, GroupedScalarSubquery> groupedSubqueries;
    private final Map<String, SubqueryExecutor.SubqueryResult> subqueryResults = new HashMap<>();
    private final Schema inputSchema;

    HavingEvaluator(AggregatePlan plan, List<Operand> aggregateOperands, Map<String, Object> labelLookup,
        SubqueryExecutor subqueryExecutor, List<String> correlatedQualifiers,
        Map<String, Map<String, String>> correlationContext, Predicate<Column> booleanColumn, Schema inputSchema,
        GroupEvaluation group) {
      this.plan = plan;
      this.groupValues = group.groupValues();
      this.groupOperands = group.groupOperands();
      this.scalarResults = group.scalarResults();
      this.scalarExpressions = group.scalarExpressions();
      this.groupedSubqueries = group.groupedSubqueries();
      this.aggregateOperands = aggregateOperands;
      this.labelLookup = Collections.unmodifiableMap(new HashMap<>(labelLookup));
      this.subqueryExecutor = subqueryExecutor;
      this.correlatedQualifiers = correlatedQualifiers == null ? List.of() : List.copyOf(correlatedQualifiers);
      this.correlationContext = ColumnMappingUtil
          .normaliseQualifierMapping(correlationContext == null ? Map.of() : correlationContext);
      this.groupingSetIndex = group.groupingSetIndex();
      this.groupIndexLookup = groupIndexLookup(plan.groupExpressions());
      this.booleanColumn = Objects.requireNonNull(booleanColumn, "booleanColumn");
      this.inputSchema = inputSchema;
    }

    boolean eval(Expression expression) {
      return Boolean.TRUE.equals(evalTruth(expression));
    }

    private Boolean evalTruth(Expression expression) {
      Expression expr = ExpressionEvaluator.unwrapParenthesis(expression);
      if (expr == null) {
        return true;
      }
      if (expr instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
        return evalTruth(list.getFirst());
      }
      if (expr instanceof NullValue) {
        return null;
      }
      if (expr instanceof net.sf.jsqlparser.expression.BooleanValue bool) {
        return bool.getValue();
      }
      if (expr instanceof AndExpression and) {
        Boolean left = evalTruth(and.getLeftExpression());
        return Boolean.FALSE.equals(left) ? Boolean.FALSE : SqlTruth.and(left, evalTruth(and.getRightExpression()));
      }
      if (expr instanceof OrExpression or) {
        Boolean left = evalTruth(or.getLeftExpression());
        return Boolean.TRUE.equals(left) ? Boolean.TRUE : SqlTruth.or(left, evalTruth(or.getRightExpression()));
      }
      if (expr instanceof NotExpression not) {
        return SqlTruth.not(evalTruth(not.getExpression()));
      }
      if (RowPredicates.handles(expr)) {
        return RowPredicates.evaluate(expr, this::predicateOperand, this::evaluateSubquery,
            SqlComparisons::compareOrUnknown,
            select -> subqueryExecutor == null ? null : subqueryExecutor.declaredDegree(select),
            select -> subqueryExecutor == null ? null : subqueryExecutor.declaredColumnCount(select));
      }
      if (expr instanceof IsNullExpression isNull) {
        Object operand = value(isNull.getLeftExpression());
        boolean isNullVal = operand == null;
        return isNull.isNot() != isNullVal;
      }
      if (expr instanceof IsUnknownExpression unknown) {
        return unknown.isNot() != (evalTruth(unknown.getLeftExpression()) == null);
      }
      if (expr instanceof IsBooleanExpression isBoolean) {
        Boolean truth = evalTruth(isBoolean.getLeftExpression());
        return SqlTruth.is(truth, isBoolean.isTrue(), isBoolean.isNot());
      }
      if (expr instanceof Between between) {
        Operand val = predicateOperand(between.getLeftExpression());
        Operand low = predicateOperand(between.getBetweenExpressionStart());
        Operand high = predicateOperand(between.getBetweenExpressionEnd());
        Boolean in = SqlTruth.and(SqlComparisons.compare(">=", SqlComparisons.compareOrUnknown(val, low)),
            SqlComparisons.compare("<=", SqlComparisons.compareOrUnknown(val, high)));
        return between.isNot() ? SqlTruth.not(in) : in;
      }
      if (expr instanceof InExpression in) {
        return evalIn(in);
      }
      if (expr instanceof ExistsExpression exists) {
        return evalExists(exists);
      }
      if (expr instanceof SimilarToExpression) {
        throw new IllegalArgumentException("SIMILAR TO is not supported in HAVING clauses");
      }
      if (expr instanceof LikeExpression like) {
        return evalLike(like);
      }
      if (expr instanceof BinaryExpression be) {
        if (!BooleanExpressions.isPredicate(expr)) {
          throw SqlExceptions.unsupportedPredicate(expr);
        }
        return evalBinary(be);
      }
      if (expr instanceof Column column
          && (findGroupIndex(column, groupIndexLookup, plan.groupExpressions(), plan.columnBinding()) == null
              || !booleanColumn.test(column))) {
        throw SqlExceptions.unsupportedPredicate(expr);
      }
      Object result = value(expr);
      if (result == null || result instanceof Boolean) {
        return (Boolean) result;
      }
      throw SqlExceptions.unsupportedPredicate(expr);
    }

    private Boolean evalIn(InExpression in) {
      Operand leftVal = predicateOperand(in.getLeftExpression());
      Object leftValue = leftVal.value() == null ? null : leftVal;
      Expression right = in.getRightExpression();
      if (right instanceof ExpressionList<?> list) {
        return SqlTruth.in(leftValue, list, this::predicateOperand, in.isNot());
      }
      if (right instanceof Select subSelect) {
        if (subqueryExecutor == null) {
          throw new IllegalStateException("IN subqueries require a subquery executor");
        }
        SubqueryExecutor.SubqueryResult result = subqueryExecutor.executeCorrelated(subSelect, correlationQualifiers(),
            correlationColumns(), correlationContext, (qualifier, column) -> correlatedValue(qualifier, column));
        return SqlTruth.in(leftValue, result.singleColumnValues(),
            candidate -> new Operand(candidate, result.projectionSchema()), in.isNot());
      }
      throw new IllegalArgumentException("Unsupported IN expression in HAVING clause: " + in);
    }

    private boolean evalExists(ExistsExpression exists) {
      if (subqueryExecutor == null) {
        throw new IllegalStateException("EXISTS subqueries require a subquery executor");
      }
      if (!(exists.getRightExpression() instanceof Select subSelect)) {
        throw new IllegalArgumentException("EXISTS requires a subquery");
      }
      boolean hasRows = subqueryExecutor.existsCorrelated(subSelect, correlationQualifiers(), correlationColumns(),
          correlationContext, (qualifier, column) -> correlatedValue(qualifier, column));
      return exists.isNot() != hasRows;
    }

    private Boolean evalLike(LikeExpression like) {
      Object left = value(like.getLeftExpression());
      Object right = value(like.getRightExpression());
      if (left == null || right == null) {
        return null;
      }
      String leftText = SqlText.valueOf(left);
      String pattern = SqlText.valueOf(right);
      LikeExpression.KeyWord keyWord = like.getLikeKeyWord();
      LikeExpression.KeyWord effective = keyWord == null ? LikeExpression.KeyWord.LIKE : keyWord;
      Character escapeChar = null;
      if (like.getEscape() != null) {
        Object escapeVal = value(like.getEscape());
        if (escapeVal != null) {
          String escape = SqlText.valueOf(escapeVal);
          if (!escape.isEmpty()) {
            if (escape.length() != 1) {
              throw new IllegalArgumentException("LIKE escape clause must be a single character");
            }
            escapeChar = escape.charAt(0);
          }
        }
      }
      boolean matches;
      if (effective == LikeExpression.KeyWord.SIMILAR_TO) {
        matches = StringFunctions.similarTo(leftText, pattern, escapeChar);
      } else {
        boolean caseInsensitive = effective == LikeExpression.KeyWord.ILIKE;
        matches = StringFunctions.like(leftText, pattern, caseInsensitive, escapeChar);
      }
      return like.isNot() != matches;
    }

    private Boolean evalBinary(BinaryExpression be) {
      Expression leftExpr = be.getLeftExpression();
      Expression rightExpr = be.getRightExpression();
      if (JSqlParserSupport.isQuantifiedOperand(leftExpr) || JSqlParserSupport.isQuantifiedOperand(rightExpr)) {
        return QuantifiedComparisons.evaluate(be,
            expression -> new QuantifiedComparisons.ScalarOperand(predicateOperand(expression),
                UnaryOperator.identity()),
            this::value, subSelect -> {
              SubqueryExecutor.SubqueryResult result = evaluateSubquery(subSelect);
              return result.singleColumnValues().stream()
                  .<Object>map(candidate -> new Operand(candidate, result.projectionSchema())).toList();
            });
      }
      String op = be.getStringExpression();
      Operand left = predicateOperand(be.getLeftExpression());
      Operand right = predicateOperand(be.getRightExpression());
      if (be instanceof net.sf.jsqlparser.expression.operators.relational.IsDistinctExpression distinct) {
        return distinct.isNot() != SqlTruth.isDistinctFrom(left.value() == null ? null : left,
            right.value() == null ? null : right);
      }
      return SqlComparisons.compare(op, SqlComparisons.compareOrUnknown(left, right));
    }

    private Object value(Expression expression) {
      Expression expr = unwrap(expression);
      Integer groupIndex = findGroupIndex(expr, groupIndexLookup, plan.groupExpressions(), plan.columnBinding());
      if (groupIndex != null) {
        return groupValues.get(groupIndex);
      }
      if (isGroupedPredicate(expr)) {
        return evalTruth(expr);
      }
      if (expr instanceof Select subSelect) {
        return evaluateScalarSubquery(subSelect);
      }
      if (expr instanceof ArrayConstructor array) {
        return arrayValues(array.getExpressions());
      }
      if (expr instanceof SignedExpression || expr instanceof Addition || expr instanceof Subtraction
          || expr instanceof Multiplication || expr instanceof Division || expr instanceof Modulo) {
        return scalarValue(expr);
      }
      if (expr instanceof Function func) {
        if ("ARRAY".equalsIgnoreCase(func.getName())) {
          ExpressionList<?> parameters = func.getParameters();
          if (parameters != null && !parameters.isEmpty() && parameters.getFirst() instanceof Select subSelect) {
            return ArrayFunctions.fromSubquery(evaluateSubquery(subSelect), subSelect);
          }
          return arrayValues(parameters);
        }
        if (CorrelatedBindings.isReserved(func)) {
          return CorrelatedBindings.value(func);
        }
        if (isGroupingFunction(func)) {
          return grouping(func);
        }
        if (isAggregateName(func.getName())) {
          return aggregateValue(func);
        }
        return scalarValue(expr);
      }
      if (expr instanceof Column col) {
        return aliasValue(col.getColumnName());
      }
      if (LiteralConverter.isLiteral(expr)) {
        return LiteralConverter.toLiteral(expr);
      }
      return scalarValue(expr);
    }

    /**
     * Evaluates scalar operators through the shared SQL value evaluator. Whole
     * predicate bindings use the grouped evaluator and preserve UNKNOWN as NULL. An
     * exact quotient is computed at its declared bounds wherever the division
     * appears: a top-level division is intercepted directly, and a nested division
     * binds as a grouped slot whose value resolves through the same bounded
     * computation, because the grouped evaluation rewrites operands into untyped
     * slots that lose their declarations (ISO/IEC 9075-2 6.27 GR 5b, #381, #382).
     *
     * @param expression
     *          scalar expression containing group-dependent operands
     * @return scalar value, possibly null
     */
    private Object scalarValue(Expression expression) {
      if (expression instanceof BinaryExpression division
          && NumericExpressionTypes.operation(expression) == Operation.DIV) {
        NumericType quotient = quotientPolicy(division);
        if (quotient != null) {
          return boundedQuotient(division, quotient);
        }
      }
      GroupedExpression scalar = scalarExpressions.computeIfAbsent(expression.toString(),
          text -> new GroupedExpression(expression, this::bindsGroupedOperand));
      return scalar.evaluate(operand -> predicateOperand(operand).value(), this::operandSchema);
    }

    /**
     * Identifies the operands the grouped evaluator supplies when compiling a
     * scalar expression: grouped predicates, exact quotients, and group or
     * aggregate references. Binding a quotient division as a single slot keeps its
     * bounded computation intact wherever the division appears (#381, #382).
     *
     * @param operand
     *          operand visited while compiling a grouped expression
     * @return whether the group evaluator supplies the operand's value
     */
    private boolean bindsGroupedOperand(Expression operand) {
      return isGroupedPredicate(operand) || isQuotientDivision(operand)
          || isGroupOperand(operand, groupIndexLookup, plan.groupExpressions(), plan.columnBinding());
    }

    /**
     * Reports whether an operand is a division whose declared bounds come from the
     * quotient policy.
     *
     * @param operand
     *          candidate division expression
     * @return whether the quotient policy applies
     */
    private boolean isQuotientDivision(Expression operand) {
      return operand instanceof BinaryExpression division && NumericExpressionTypes.operation(division) == Operation.DIV
          && quotientPolicy(division) != null;
    }

    /**
     * Computes an exact quotient at its declared bounds from the group's operand
     * values (#381, #382).
     *
     * @param division
     *          the division expression
     * @param quotient
     *          the quotient's declared bounds
     * @return the quotient value, possibly null for NULL operands or a zero divisor
     */
    private Object boundedQuotient(BinaryExpression division, NumericType quotient) {
      return calculate(value(division.getLeftExpression()), value(division.getRightExpression()), Operation.DIV,
          quotient);
    }

    /**
     * Reports the declared bounds of an exact quotient using the group's source
     * declarations, mirroring the metadata resolution so the reported type and the
     * computed value agree (#381, #382). An operand deriving from an approximate
     * numeric literal (ISO/IEC 9075-2 5.3 SR 23) is typed DOUBLE (#607), so
     * divisionReport reports no exact bounds and the quotient falls through to the
     * value evaluator's approximate arithmetic, exactly as the metadata resolution
     * does.
     *
     * @param division
     *          the division expression
     * @return the quotient's declared bounds, or null when no policy applies
     */
    private NumericType quotientPolicy(BinaryExpression division) {
      NumericType left = declaredOperandType(division.getLeftExpression());
      NumericType right = declaredOperandType(division.getRightExpression());
      return left == null || right == null ? null : left.divisionReport(right);
    }

    /**
     * Resolves an operand's declared numeric type against the group's source
     * declarations without evaluating it.
     *
     * @param operand
     *          grouped operand expression
     * @return declared numeric type, or null when unknown
     */
    private NumericType declaredOperandType(Expression operand) {
      return NumericExpressionTypes.resolve(operand,
          column -> NumericExpressionTypes.numeric(sourceFieldSchema(column)), this::operandSchema);
    }

    /**
     * Looks up an input column's declared schema through the plan's input binding,
     * the same canonical qualifier- and quote-aware resolution that binds the
     * grouped values, so the quotient's declared bounds cannot disagree with the
     * values bound to it (#381).
     *
     * @param column
     *          input column reference
     * @return declared field schema, or null when unknown
     */
    private Schema sourceFieldSchema(Column column) {
      if (inputSchema == null || plan.columnBinding() == null) {
        return null;
      }
      String field = plan.columnBinding().resolve(column);
      Schema.Field resolved = field == null ? null : inputSchema.getField(field);
      return resolved == null ? null : resolved.schema();
    }

    /**
     * Evaluates an array constructor using the current group's values.
     *
     * @param expressions
     *          the array elements, or null for an empty constructor
     * @return homogenized array values
     */
    private List<Object> arrayValues(ExpressionList<?> expressions) {
      List<Object> elements = new ArrayList<>();
      if (expressions != null) {
        for (Expression element : expressions) {
          elements.add(value(element));
        }
      }
      return ArrayFunctions.homogenizeArrayValues(elements);
    }

    private Object evaluateScalarSubquery(Select subSelect) {
      return evaluateSubquery(subSelect).scalarValue();
    }

    /**
     * Executes a subquery with the current group's correlation bindings.
     *
     * @param subSelect
     *          the nested query
     * @return the subquery result
     * @throws IllegalStateException
     *           if no subquery executor is available
     */
    private SubqueryExecutor.SubqueryResult evaluateSubquery(Select subSelect) {
      if (subqueryExecutor == null) {
        throw new IllegalStateException("HAVING subqueries require a subquery executor");
      }
      GroupedScalarSubquery grouped = groupedSubqueries.get(subSelect.toString());
      return grouped == null
          ? subqueryResults.computeIfAbsent(subSelect.toString(),
              text -> subqueryExecutor.executeCorrelated(subSelect, correlationQualifiers(), correlationColumns(),
                  correlationContext, (qualifier, column) -> correlatedValue(qualifier, column)))
          : grouped.evaluateResult(groupOperands, scalarResults);
    }

    /**
     * Resolves a bound group or aggregate declaration without evaluating values.
     *
     * @param expression
     *          grouped operand
     * @return source schema, or null when unknown
     */
    private Schema operandSchema(Expression expression) {
      Expression operand = unwrap(expression);
      Integer index = findGroupIndex(operand, groupIndexLookup, plan.groupExpressions(), plan.columnBinding());
      if (index != null) {
        return groupOperands.get(index).declaration();
      }
      if (operand instanceof Select select) {
        GroupedScalarSubquery grouped = groupedSubqueries.get(select.toString());
        SubqueryExecutor.SubqueryResult result = subqueryResults.get(select.toString());
        Schema projection = grouped != null
            ? grouped.projectionSchema(scalarResults)
            : result != null
                ? result.projectionSchema()
                : subqueryExecutor == null ? null : subqueryExecutor.projectionSchema(select);
        if (projection != null) {
          return projection;
        }
        Schema declared = subqueryExecutor == null ? null : subqueryExecutor.projectionResultSchema(select);
        return declared != null
            && (declared.getType() == Schema.Type.NULL || NumericExpressionTypes.numeric(declared) != null)
                ? declared
                : null;
      }
      return operand instanceof Function function && isAggregateName(function.getName())
          ? aggregateOperands.get(aggregateIndex(function)).declaration()
          : null;
    }

    /**
     * Retains source fields and declarations at grouped predicate boundaries.
     *
     * @param expression
     *          predicate operand
     * @return typed group, aggregate, or computed value
     */
    private Operand predicateOperand(Expression expression) {
      Expression operand = unwrap(expression);
      Integer index = findGroupIndex(operand, groupIndexLookup, plan.groupExpressions(), plan.columnBinding());
      if (index != null) {
        return groupOperands.get(index);
      }
      if (operand instanceof Function function && isAggregateName(function.getName())) {
        return aggregateOperands.get(aggregateIndex(function));
      }
      if (operand instanceof Select select) {
        SubqueryExecutor.SubqueryResult result = evaluateSubquery(select);
        return new Operand(result.scalarValue(), result.projectionSchema());
      }
      return new Operand(value(operand), operandSchema(operand));
    }

    private Object aggregateValue(Function func) {
      return aggregateOperands.get(aggregateIndex(func)).engineValue();
    }

    /**
     * Finds the planned aggregate slot without evaluating its result.
     *
     * @param func
     *          aggregate expression
     * @return matching aggregate index
     */
    private int aggregateIndex(Function func) {
      AggregateType type = AggregateType.from(func.getName());
      if (type == null) {
        throw new IllegalArgumentException("Unsupported function in HAVING clause: " + func.getName());
      }
      for (int i = 0; i < plan.specs().size(); i++) {
        AggregateSpec spec = plan.specs().get(i);
        if (spec.type() != type || spec.distinct() != func.isDistinct()) {
          continue;
        }
        if (spec.countStar() != (type == AggregateType.COUNT && isCountStar(func))) {
          continue;
        }
        if (!spec.countStar()) {
          ExpressionList<?> params = func.getParameters();
          if (params == null || params.size() != spec.arguments().size()) {
            continue;
          }
          boolean matches = true;
          for (int j = 0; j < spec.arguments().size(); j++) {
            Expression expected = spec.arguments().get(j);
            Expression actual = params.get(j);
            if (!expressionsEquivalent(expected, actual)) {
              matches = false;
              break;
            }
          }
          if (!matches) {
            continue;
          }
        }
        return i;
      }
      throw new IllegalArgumentException(
          "HAVING references aggregate not present in SELECT: " + SqlExceptions.describe(func));
    }

    private Object grouping(Function func) {
      List<Integer> indexes = groupingArgumentIndexes(func, groupIndexLookup, plan.groupExpressions(),
          plan.groupByAliases(), plan.columnBinding());
      return groupingValue(plan, groupingSetIndex, indexes);
    }

    private Object correlatedValue(String qualifier, String column) {
      Column reference = new Column(column);
      if (qualifier != null) {
        reference.setTable(new Table(qualifier));
      }
      Integer index = findGroupIndex(reference, groupIndexLookup, plan.groupExpressions(), plan.columnBinding());
      if (index != null) {
        return groupOperands.get(index);
      }
      String normalizedQualifier = JParqUtil.normalizeQualifier(qualifier);
      String normalizedColumn = Identifier.lookupKey(column);
      if (normalizedQualifier != null && normalizedColumn != null && !correlationContext.isEmpty()) {
        Map<String, String> mapping = correlationContext.get(normalizedQualifier);
        if (mapping != null) {
          String canonical = mapping.get(normalizedColumn);
          if (canonical != null) {
            String lookupKey = Identifier.lookupKey(canonical);
            if (labelLookup.containsKey(lookupKey)) {
              return resolveScalarValue(labelLookup.get(lookupKey));
            }
          }
        }
      }
      return aliasValue(column);
    }

    private List<String> correlationQualifiers() {
      if (correlationContext.isEmpty()) {
        return correlatedQualifiers;
      }
      Set<String> qualifiers = new LinkedHashSet<>(correlatedQualifiers);
      qualifiers.addAll(correlationContext.keySet());
      return List.copyOf(qualifiers);
    }

    // Unlike ValueExpressionEvaluator/ExpressionEvaluator, we don't filter by
    // caseInsensitiveIndex because HAVING operates on aggregate results, not a
    // physical schema. All projection aliases should be available to subqueries.
    private Set<String> correlationColumns() {
      if (correlationContext.isEmpty()) {
        return Set.of();
      }
      Set<String> columns = new LinkedHashSet<>();
      for (Map<String, String> mapping : correlationContext.values()) {
        if (mapping == null) {
          continue;
        }
        for (Map.Entry<String, String> entry : mapping.entrySet()) {
          String column = entry.getKey();
          String canonical = entry.getValue();
          String normalizedColumn = Identifier.lookupKey(column);
          String normalizedCanonical = Identifier.lookupKey(canonical);
          if ((normalizedColumn != null && labelLookup.containsKey(normalizedColumn))
              || (normalizedCanonical != null && labelLookup.containsKey(normalizedCanonical))) {
            columns.add(column);
          }
        }
      }
      return Set.copyOf(columns);
    }

    private Object aliasValue(String name) {
      if (name == null) {
        return null;
      }
      String key = Identifier.lookupKey(name);
      if (!ColumnMappingUtil.containsEquivalentKey(labelLookup.keySet(), key)) {
        throw syntaxFailure("Unknown or ungrouped column in grouped expression: " + name);
      }
      if (!labelLookup.containsKey(key)) {
        key = ColumnMappingUtil.alternativeColumnKey(key);
      }
      return resolveScalarValue(labelLookup.get(key));
    }
  }

  /**
   * Perform the calculation suitable for the operation.
   *
   * @param leftVal
   *          the value on the left
   * @param rightVal
   *          the value on the right
   * @param op
   *          the operation to perform (ADD, SUB, MUL etc.)
   * @return the numeric result, or null for NULL operands or a zero divisor
   * @throws IllegalArgumentException
   *           if an operand type is not numeric (42000), text conversion fails
   *           (22018), text exceeds the DOUBLE range (22003), BIGINT arithmetic
   *           overflows (22003), double arithmetic on finite operands produces a
   *           non-finite result (22003), a decimal operand exceeds the exact
   *           digit bound (22003), or decimal arithmetic overflows (22003)
   */
  public static Object calculate(Object leftVal, Object rightVal, Operation op) {
    return calculate(leftVal, rightVal, op, null);
  }

  /**
   * Calculates arithmetic in the declared numeric family, falling back to operand
   * representations when a declaration is unavailable.
   *
   * @param leftVal
   *          evaluated left operand
   * @param rightVal
   *          evaluated right operand
   * @param op
   *          arithmetic operator
   * @param resultType
   *          statically resolved result type, or null
   * @return the numeric result, or null for NULL operands or a zero divisor
   * @throws IllegalArgumentException
   *           if an operand type is not numeric (42000), text conversion fails
   *           (22018), text exceeds the DOUBLE range (22003), BIGINT arithmetic
   *           overflows (22003), double arithmetic on finite operands produces a
   *           non-finite result (22003), a decimal operand exceeds the exact
   *           digit bound (22003), decimal arithmetic overflows (22003), or an
   *           exact quotient represented at its declared bounds loses leading
   *           significant digits (22003)
   */
  public static Object calculate(Object leftVal, Object rightVal, Operation op, NumericType resultType) {
    if (leftVal == null || rightVal == null) {
      return null;
    }
    if (resultType != null
        ? resultType.jdbcType() == Types.DOUBLE
        : leftVal instanceof Double || leftVal instanceof Float || rightVal instanceof Double
            || rightVal instanceof Float) {
      double left = arithmeticDouble(leftVal);
      double right = arithmeticDouble(rightVal);
      if (right == 0 && (op == Operation.DIV || op == Operation.MOD)) {
        return null;
      }
      double result = switch (op) {
        case ADD -> left + right;
        case SUB -> left - right;
        case MUL -> left * right;
        case DIV -> left / right;
        case MOD -> left % right;
      };
      if (Double.isFinite(left) && Double.isFinite(right) && !Double.isFinite(result)) {
        throw SqlExceptions.numericRangeFailure("DOUBLE arithmetic overflow");
      }
      return result;
    }
    if (resultType != null
        ? resultType.jdbcType() == Types.BIGINT
        : isWholeNumber(leftVal) && isWholeNumber(rightVal) && op != Operation.DIV) {
      long left = ((Number) leftVal).longValue();
      long right = ((Number) rightVal).longValue();
      try {
        return switch (op) {
          case ADD -> Math.addExact(left, right);
          case SUB -> Math.subtractExact(left, right);
          case MUL -> Math.multiplyExact(left, right);
          case MOD -> right == 0 ? null : left % right;
          default -> throw new IllegalStateException("Unexpected whole-number operation: " + op);
        };
      } catch (ArithmeticException failure) {
        throw new IllegalArgumentException("BIGINT arithmetic overflow",
            new SQLDataException("BIGINT arithmetic overflow", "22003", failure));
      }
    }
    BigDecimal leftNum = toBigDecimal(leftVal);
    BigDecimal rightNum = toBigDecimal(rightVal);
    if ((op == Operation.DIV || op == Operation.MOD) && rightNum.signum() == 0) {
      // Division and remainder by zero are NULL for any operand size, so this
      // precedes the digit bound to keep the rule magnitude-independent,
      // matching the DOUBLE and BIGINT branches.
      return null;
    }
    leftNum = NumericCasts.toBoundedDecimal(leftNum);
    rightNum = NumericCasts.toBoundedDecimal(rightNum);
    try {
      return switch (op) {
        case ADD -> leftNum.add(rightNum);
        case SUB -> leftNum.subtract(rightNum);
        case MUL -> leftNum.multiply(rightNum);
        case DIV -> resultType != null && resultType.jdbcType() == Types.DECIMAL && resultType.precision() > 0
            ? quotientAtDeclaredBounds(leftNum, rightNum, resultType)
            : leftNum.divide(rightNum, MathContext.DECIMAL64);
        case MOD -> leftNum.remainder(rightNum);
      };
    } catch (ArithmeticException failure) {
      // Defensive: the digit bounds above keep every operation cheap and
      // representable, so this classifies any residual BigDecimal failure
      // instead of leaking it unclassified (#362).
      throw new IllegalArgumentException("DECIMAL arithmetic overflow",
          new SQLDataException("DECIMAL arithmetic overflow", "22003", failure));
    }
  }

  /**
   * Computes an exact quotient at its declared bounds. ISO/IEC 9075-2 6.27
   * general rule 5 b raises a numeric value out of range exception when the
   * result represented with the precision and scale of the result data type loses
   * leading significant digits, so the quotient is divided directly to the
   * declared scale with half-up rounding and a quotient that would lose leading
   * significant digits is rejected instead of silently dropping them (#381).
   * Dividing once avoids the double rounding of a precision-limited intermediate,
   * which can carry a run of nines into the wrong digit; half-up matches the
   * engine's numeric casts.
   *
   * @param left
   *          the dividend
   * @param right
   *          the nonzero divisor
   * @param result
   *          the quotient's declared decimal type
   * @return the quotient at the declared scale
   */
  private static BigDecimal quotientAtDeclaredBounds(BigDecimal left, BigDecimal right, NumericType result) {
    BigDecimal scaled = left.divide(right, result.scale(), RoundingMode.HALF_UP);
    if (scaled.precision() - scaled.scale() > result.precision() - result.scale()) {
      throw SqlExceptions.numericRangeFailure("division result exceeds its declared precision");
    }
    return scaled;
  }

  /**
   * Converts text to DOUBLE using CAST's range checks while retaining native
   * numeric conversion behavior.
   *
   * @param value
   *          non-null arithmetic operand
   * @return the double operand
   * @throws IllegalArgumentException
   *           if text is invalid (22018) or exceeds the DOUBLE range (22003)
   */
  private static double arithmeticDouble(Object value) {
    if (value instanceof Number number) {
      return number.doubleValue();
    }
    return value instanceof CharSequence
        ? NumericCasts.convert(value, NumericCastTarget.DOUBLE, "DOUBLE").doubleValue()
        : toBigDecimal(value).doubleValue();
  }

  /**
   * Identifies Java whole-number operands eligible for exact long arithmetic.
   *
   * @param value
   *          evaluated operand
   * @return whether the operand has an integral Java type
   */
  private static boolean isWholeNumber(Object value) {
    return value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long;
  }

}
