package se.alipsa.jparq.engine;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLDataException;
import java.sql.SQLSyntaxErrorException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.*;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.IsJsonExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNormalizedExpression;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.parser.Node;
import net.sf.jsqlparser.parser.Token;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.*;
import net.sf.jsqlparser.util.deparser.ExpressionDeParser;
import org.apache.avro.Schema;
import se.alipsa.jparq.engine.function.AggregateFunctions;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.engine.function.FunctionSupport;
import se.alipsa.jparq.engine.window.WindowFunctions;
import se.alipsa.jparq.helper.FunctionEscapeResolver;
import se.alipsa.jparq.helper.JParqUtil;
import se.alipsa.jparq.helper.LiteralConverter;
import se.alipsa.jparq.helper.SqlTextScanner;
import se.alipsa.jparq.meta.InformationSchemaColumns;
import se.alipsa.jparq.meta.InformationSchemaTables;

/**
 * Handles parsing the SQL and translates that into something that the parquet
 * reader can understand.
 */
public final class SqlParser {

  private static final Set<String> TIME_KEYWORDS = Set.of("CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
      "LOCALTIME", "LOCALTIMESTAMP");
  private static final Set<String> CONVERT_TYPE_NAMES = Set.of("boolean", "bool", "char", "character", "nchar",
      "varchar", "charactervarying", "nvarchar", "string", "text", "clob");
  private static final Pattern QUOTED_ORDER_TEXT = Pattern
      .compile("\\$\\$[\\s\\S]*?\\$\\$|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|`(?:``|[^`])*`");

  private SqlParser() {
  }

  static boolean isConvertTypeName(String name) {
    if (name == null || name.isBlank()) {
      return false;
    }
    String normalized = name.trim().toLowerCase(Locale.ROOT);
    int paren = normalized.indexOf('(');
    if (paren > 0) {
      normalized = normalized.substring(0, paren).trim();
    }
    // Spaces join multi-word spellings such as SIGNED INTEGER, while underscores
    // keep names like big_int in their column role.
    String compact = normalized.replace(" ", "");
    return CONVERT_TYPE_NAMES.contains(normalized) || ScalarExpressionSchemas.declaredJdbcType(normalized) != null
        || NumericCastTarget.fromNormalizedName(compact) != null || NumericCastTarget.isUnsupportedAlias(normalized)
        || DecimalCasts.isDecimalType(normalized);
  }

  /**
   * Result of analyzing a CONVERT/CAST transcoding function for column
   * extraction.
   *
   * @param processInner
   *          if true, the inner expression should be processed by the visitor
   * @param syntheticColumnName
   *          if non-null, represents a synthetic column name that should be
   *          processed instead of the inner expression
   */
  record ConvertProcessingResult(boolean processInner, String syntheticColumnName) {
  }

  /**
   * Analyzes a {@link TranscodingFunction} to determine how it should be
   * processed for column extraction.
   *
   * <p>
   * This method handles the special case where CONVERT is used with a type name
   * in place of a column name. JSqlParser assigns the first argument to
   * {@code getColDataType()} and the second to {@code getExpression()}, so this
   * method detects the pattern where the arguments are in the value-first order
   * and returns a result indicating the actual column name to use. Without schema
   * knowledge, an inner expression spelling a type name is assumed to be the
   * target type.
   *
   * @param convert
   *          the transcoding function to analyze (may be null)
   * @return a result indicating whether to process the inner expression and/or a
   *         synthetic column name
   */
  static ConvertProcessingResult analyzeConvertFunction(TranscodingFunction convert) {
    return analyzeConvertFunction(convert, name -> false);
  }

  /**
   * Analyzes a {@link TranscodingFunction} for column extraction using visible
   * source column names.
   *
   * <p>
   * The resolution mirrors {@link CastExpressions#asCast(Expression, Predicate)}
   * so that column extraction agrees with evaluation: when both arguments spell
   * type names, a {@code Column} operand naming a visible source column keeps its
   * value role instead of being treated as the target type. When the arguments
   * are ambiguous, the type-name heuristic without schema knowledge is retained.
   *
   * @param convert
   *          the transcoding function to analyze (may be null)
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return a result indicating whether to process the inner expression and/or a
   *         synthetic column name
   */
  static ConvertProcessingResult analyzeConvertFunction(TranscodingFunction convert, Predicate<String> schemaColumns) {
    if (convert == null) {
      return new ConvertProcessingResult(false, null);
    }
    if (convert.isTranscodeStyle()) {
      return new ConvertProcessingResult(true, null);
    }
    Expression inner = convert.getExpression();
    String typeCandidate = convert.getColDataType() == null ? null : convert.getColDataType().getDataType();
    if (inner == null || typeCandidate == null) {
      return new ConvertProcessingResult(true, null);
    }
    CastExpression cast = CastExpressions.asCast(convert, schemaColumns);
    if (cast != null) {
      if (cast.getLeftExpression() != inner) {
        return new ConvertProcessingResult(false, cast.getLeftExpression().toString());
      }
      return new ConvertProcessingResult(true, null);
    }
    if (isConvertTypeName(inner.toString()) && (inner instanceof Column || !isConvertTypeName(typeCandidate))) {
      return new ConvertProcessingResult(false, typeCandidate);
    }
    return new ConvertProcessingResult(true, null);
  }

  /**
   * Representation of a parsed SQL query supported by the engine.
   */
  public sealed interface Query permits Select, SetQuery {

    /**
     * The common table expressions that are visible to the query.
     *
     * @return an immutable list of {@link CommonTableExpression} definitions
     */
    List<CommonTableExpression> commonTableExpressions();
  }

  /**
   * ORDER BY key (simple: column + direction and optional qualifier).
   *
   * @param column
   *          the column name (unqualified physical column name)
   * @param asc
   *          true if ascending order, false if descending
   * @param qualifier
   *          optional table or alias qualifier associated with the column
   * @param nullOrdering
   *          explicit null ordering specified in the {@code ORDER BY} clause; may
   *          be {@code null} when not provided
   * @param expression
   *          the original ORDER BY expression used for evaluation; {@code null}
   *          when the ORDER BY references a simple column
   * @param projectionIndex
   *          selected output position, or -1 for an input expression
   * @param source
   *          the ORDER BY expression as written, before alias expansion and
   *          qualifier stripping; used for DISTINCT validation and diagnostics,
   *          and {@code null} when unavailable
   */
  public record OrderKey(String column, boolean asc, String qualifier, OrderByElement.NullOrdering nullOrdering,
      Expression expression, int projectionIndex, Expression source) {
    /**
     * Creates an ordering key before its output position is resolved.
     *
     * @param column
     *          column name
     * @param asc
     *          whether ordering is ascending
     * @param qualifier
     *          optional table qualifier
     * @param nullOrdering
     *          optional NULL ordering
     * @param expression
     *          optional ordering expression
     */
    public OrderKey(String column, boolean asc, String qualifier, OrderByElement.NullOrdering nullOrdering,
        Expression expression) {
      this(column, asc, qualifier, nullOrdering, expression, -1, null);
    }
  }

  /**
   * A simple representation of a SELECT statement.
   *
   * @param labels
   *          display labels in projection order (alias if present, else column
   *          name)
   * @param columnNames
   *          physical column names in projection order (null if not a simple
   *          column)
   * @param table
   *          table name
   * @param tableAlias
   *          optional table alias (null if none)
   * @param where
   *          the where expression (with qualifiers stripped for single-table
   *          queries)
   * @param limit
   *          the limit value (-1 if none)
   * @param limitCap
   *          the original LIMIT clause value (-1 if none), applied as a hard cap
   *          on the final window so WITH TIES peers never exceed the LIMIT row
   *          count
   * @param offset
   *          number of rows to skip after filtering (0 if not specified)
   * @param fetchPercent
   *          the FETCH PERCENT value (7.13 GR 7 b ii), or {@code null} when the
   *          FETCH clause does not use PERCENT
   * @param fetchWithTies
   *          whether the FETCH clause carries WITH TIES (7.13 GR 7 d i)
   * @param orderBy
   *          ORDER BY keys (empty if none)
   * @param distinct
   *          true if DISTINCT is specified in this SELECT or inherited from an
   *          inner SELECT
   * @param innerDistinct
   *          true if DISTINCT originates from an inner SELECT
   * @param innerDistinctColumns
   *          physical column names describing the DISTINCT key of the inner
   *          SELECT (empty if not applicable)
   * @param expressions
   *          the normalized SELECT expressions in projection order
   * @param expressionOrder
   *          zero-based indexes describing the order each expression appeared in
   *          the original SELECT list
   * @param qualifiedWildcards
   *          qualified wildcard entries encountered in the SELECT list (empty if
   *          none)
   * @param groupByExpressions
   *          expressions that participate in the GROUP BY clause (empty if no
   *          grouping)
   * @param groupingSets
   *          grouping set definitions referencing group expressions by index
   * @param having
   *          the HAVING expression (may be {@code null})
   * @param preLimit
   *          a limit that must be applied before outer ORDER BY logic (typically
   *          sourced from an inner SELECT)
   * @param preOffset
   *          number of rows to skip prior to enforcing pre-stage ORDER BY,
   *          DISTINCT, and LIMIT operations
   * @param preOrderBy
   *          ORDER BY keys that must be applied prior to the outer ORDER BY
   *          (typically inherited from an inner SELECT)
   * @param tableReferences
   *          ordered collection of tables referenced in the {@code FROM} clause,
   *          including any JOIN participants
   * @param commonTableExpressions
   *          the common table expressions that can be referenced from this query
   */
  public record Select(List<String> labels, List<String> columnNames, String table, String tableAlias, Expression where,
      int limit, int limitCap, int offset, BigDecimal fetchPercent, boolean fetchWithTies, List<OrderKey> orderBy,
      boolean distinct, boolean innerDistinct, List<String> innerDistinctColumns, List<Expression> expressions,
      List<Integer> expressionOrder, List<QualifiedWildcard> qualifiedWildcards, List<Expression> groupByExpressions,
      List<List<Integer>> groupingSets, Expression having, int preLimit, int preOffset, List<OrderKey> preOrderBy,
      List<TableReference> tableReferences, List<CommonTableExpression> commonTableExpressions) implements Query {

    /**
     * returns "*" if no explicit projection.
     *
     * @return list of column names or ["*"]
     */
    public List<String> columns() {
      return (columnNames == null || columnNames.isEmpty()) ? List.of("*") : columnNames;
    }

    /**
     * ORDER BY keys (never null).
     *
     * @return list of OrderKey objects
     */
    public List<OrderKey> orderBy() {
      // parseSelect already ensures List.copyOf() which prevents null.
      return orderBy;
    }

    /**
     * Determines whether the SELECT needs join evaluation, including nested
     * parenthesized join groups.
     *
     * @return {@code true} if multiple tables participate in the query, otherwise
     *         {@code false}
     */
    public boolean hasMultipleTables() {
      return tableReferences != null
          && (tableReferences.size() > 1 || tableReferences.stream().anyMatch(ref -> !ref.joinGroup().isEmpty()));
    }
  }

  /**
   * Representation of a SQL set operation query (UNION, INTERSECT, EXCEPT).
   *
   * @param components
   *          ordered list of query components participating in the set operation
   * @param orderBy
   *          order specification applied to the combined result
   * @param limit
   *          optional limit applied after the set operation (-1 if not specified)
   * @param limitCap
   *          the original LIMIT clause value (-1 if none), applied as a hard cap
   *          on the final window so WITH TIES peers never exceed the LIMIT row
   *          count
   * @param offset
   *          number of rows to skip from the combined result (0 if not specified)
   * @param fetchPercent
   *          the FETCH PERCENT value (7.13 GR 7 b ii), or {@code null} when the
   *          FETCH clause does not use PERCENT
   * @param fetchWithTies
   *          whether the FETCH clause carries WITH TIES (7.13 GR 7 d i)
   * @param commonTableExpressions
   *          the common table expressions that can be referenced from this query
   */
  public record SetQuery(List<SetComponent> components, List<SetOrder> orderBy, int limit, int limitCap, int offset,
      BigDecimal fetchPercent, boolean fetchWithTies,
      List<CommonTableExpression> commonTableExpressions) implements Query {
  }

  /**
   * The row-count shape of a FETCH clause: an integer count, a PERCENT value, and
   * the WITH TIES option in any combination (7.13 GR 7 b, GR 7 d i).
   *
   * @param count
   *          the integer row count, {@code -1} when the clause uses PERCENT or no
   *          clause is present
   * @param percent
   *          the FETCH PERCENT value (GR 7 b ii), or {@code null} when the clause
   *          does not use PERCENT
   * @param withTies
   *          whether the clause carries WITH TIES (GR 7 d i)
   */
  record FetchShape(int count, BigDecimal percent, boolean withTies) {

    /**
     * The shape of an absent FETCH clause: no count, no percentage, no WITH TIES.
     */
    static final FetchShape NONE = new FetchShape(-1, null, false);
  }

  /**
   * A single component participating in a SQL set operation query.
   *
   * @param query
   *          parsed representation of the component query. This can be a plain
   *          {@link Select} statement or a nested {@link SetQuery} when
   *          parentheses enforce grouping
   * @param operator
   *          operator used to combine this component with the previous one
   * @param sql
   *          textual SQL used to execute the component query
   */
  public record SetComponent(Query query, SetOperator operator, String sql) {
  }

  /**
   * ORDER BY key for set operation queries supporting either column positions or
   * labels or full expressions.
   *
   * @param ordinal
   *          the ordinal literal exactly as written when ORDER BY uses positional
   *          syntax, validated at parse time and range-checked against the set
   *          result at execution, {@code null} otherwise
   * @param columnLabel
   *          column label when ORDER BY references a column name, {@code null}
   *          otherwise
   * @param asc
   *          {@code true} when ascending order is requested, {@code false} for
   *          descending
   * @param expression
   *          the ORDER BY expression when not a simple column reference
   * @param nullOrdering
   *          explicit NULL placement, or {@code null} for the default
   */
  public record SetOrder(String ordinal, String columnLabel, boolean asc, Expression expression,
      OrderByElement.NullOrdering nullOrdering) {
  }

  /**
   * Definition of a common table expression present in the query.
   *
   * @param name
   *          identifier representing the exposed name of the CTE
   * @param columnAliases
   *          optional column aliases defined alongside the CTE name
   * @param query
   *          the parsed query that produces the rows of the CTE
   * @param sql
   *          textual representation of the CTE body
   * @param recursive
   *          {@code true} when the WITH clause was declared with the
   *          {@code RECURSIVE} keyword
   * @param selfReferenced
   *          whether the body references this name outside nested shadowing
   *          scopes
   * @param selfReferencedInExpression
   *          whether such a reference occurs inside an expression subquery
   */
  public record CommonTableExpression(Identifier name, List<String> columnAliases, Query query, String sql,
      boolean recursive, boolean selfReferenced, boolean selfReferencedInExpression) {
  }

  /**
   * Enumeration of supported set operators applied between SELECT components.
   */
  public enum SetOperator {
    /** The first SELECT statement in the set query. */
    FIRST,
    /** UNION using distinct semantics. */
    UNION,
    /** UNION ALL preserving duplicates. */
    UNION_ALL,
    /** INTERSECT using distinct semantics. */
    INTERSECT,
    /** INTERSECT preserving duplicates. */
    INTERSECT_ALL,
    /** EXCEPT using distinct semantics. */
    EXCEPT,
    /** EXCEPT ALL preserving duplicates. */
    EXCEPT_ALL
  }

  /**
   * Internal record to hold schema, table name, and alias.
   *
   * @param schemaName
   *          optional schema that owns the table reference (may be {@code null})
   * @param tableName
   *          the table name
   * @param tableAlias
   *          the table alias (may be null)
   * @param columnMapping
   *          mapping between projection labels and physical column names
   * @param innerSelect
   *          optional plain SELECT plan for source-column schema inference; null
   *          for set-operation derived tables
   * @param subquerySql
   *          textual SQL used to materialize the derived table
   * @param lateral
   *          {@code true} when the from item is marked as {@code LATERAL}
   * @param tableSample
   *          sampling metadata associated with the table reference (may be
   *          {@code null})
   * @param columnAliases
   *          derived-table output names in ordinal order, empty when absent
   * @param joinGroup
   *          nested join participants, empty for an ordinary input
   */
  private record FromInfo(String schemaName, String tableName, String tableAlias, Map<String, String> columnMapping,
      Select innerSelect, String subquerySql, CommonTableExpression commonTableExpression,
      ValueTableDefinition valueTable, UnnestDefinition unnest, boolean lateral, TableSampleDefinition tableSample,
      List<String> columnAliases, List<TableReference> joinGroup) {

  }

  /**
   * Supported join types for explicit joins in the {@code FROM} clause.
   */
  public enum JoinType {
    /** The first table in the FROM clause. */
    BASE,
    /** An INNER JOIN participant. */
    INNER,
    /** A LEFT (OUTER) JOIN participant. */
    LEFT_OUTER,
    /** A RIGHT (OUTER) JOIN participant. */
    RIGHT_OUTER,
    /** A FULL (OUTER) JOIN participant. */
    FULL_OUTER,
    /**
     * A CROSS JOIN introduced via explicit {@code CROSS JOIN} or comma-separated
     * syntax.
     */
    CROSS
  }

  /**
   * Public representation of a table reference discovered in the {@code FROM}
   * clause.
   *
   * @param schemaName
   *          the referenced schema name (may be {@code null})
   * @param tableName
   *          the referenced table name
   * @param tableAlias
   *          optional alias used for the table (may be {@code null})
   * @param joinType
   *          type of join that introduced the table (BASE for the first table)
   * @param joinCondition
   *          expression defining the join condition (may be {@code null})
   * @param subquery
   *          parsed representation backing a derived table or a CTE reference
   *          (may be {@code null}, including for a set-operation derived table);
   *          use {@link TableReference#isDerivedTable()} to distinguish an
   *          independently materialized FROM subquery
   * @param subquerySql
   *          textual SQL used to materialize the derived table (may be
   *          {@code null})
   * @param commonTableExpression
   *          the referenced common table expression when the table originates
   *          from a CTE definition (may be {@code null})
   * @param usingColumns
   *          list of column names supplied via a {@code USING} clause that
   *          reference this table (empty when no {@code USING} clause is present)
   * @param valueTable
   *          metadata describing an inline {@code VALUES} table constructor
   *          backing this reference when applicable (may be {@code null})
   * @param unnest
   *          metadata describing an {@code UNNEST} table function associated with
   *          this reference (may be {@code null})
   * @param lateral
   *          {@code true} when the table reference originates from a
   *          {@code LATERAL} clause
   * @param tableSample
   *          sampling metadata associated with the table reference (may be
   *          {@code null})
   * @param columnAliases
   *          derived-table output names in ordinal order, empty when absent
   * @param joinGroup
   *          nested join participants, empty for an ordinary input
   * @param naturalJoin
   *          {@code true} when this participant is introduced by a
   *          {@code NATURAL JOIN} clause, whose common columns are resolved once
   *          input schemas are known
   */
  public record TableReference(String schemaName, String tableName, String tableAlias, JoinType joinType,
      Expression joinCondition, Select subquery, String subquerySql, CommonTableExpression commonTableExpression,
      List<String> usingColumns, ValueTableDefinition valueTable, UnnestDefinition unnest, boolean lateral,
      TableSampleDefinition tableSample, List<String> columnAliases, List<TableReference> joinGroup,
      boolean naturalJoin) {
    /** Copies the nested inputs so a prepared join plan remains immutable. */
    public TableReference {
      joinGroup = List.copyOf(joinGroup);
    }

    /**
     * Creates an ordinary reference without a NATURAL JOIN flag. Retains the
     * signature for callers passing nested join groups.
     *
     * @param schemaName
     *          referenced schema
     * @param tableName
     *          referenced table
     * @param tableAlias
     *          visible alias
     * @param joinType
     *          introducing join type
     * @param joinCondition
     *          ON predicate
     * @param subquery
     *          parsed derived query
     * @param subquerySql
     *          derived SQL
     * @param commonTableExpression
     *          referenced CTE
     * @param usingColumns
     *          merged columns
     * @param valueTable
     *          inline values
     * @param unnest
     *          table function
     * @param lateral
     *          whether correlated
     * @param tableSample
     *          sampling specification
     * @param columnAliases
     *          positional column aliases
     * @param joinGroup
     *          nested join participants
     */
    @SuppressWarnings("PMD.ExcessiveParameterList")
    public TableReference(String schemaName, String tableName, String tableAlias, JoinType joinType,
        Expression joinCondition, Select subquery, String subquerySql, CommonTableExpression commonTableExpression,
        List<String> usingColumns, ValueTableDefinition valueTable, UnnestDefinition unnest, boolean lateral,
        TableSampleDefinition tableSample, List<String> columnAliases, List<TableReference> joinGroup) {
      this(schemaName, tableName, tableAlias, joinType, joinCondition, subquery, subquerySql, commonTableExpression,
          usingColumns, valueTable, unnest, lateral, tableSample, columnAliases, joinGroup, false);
    }

    /**
     * Creates an ordinary reference without a nested join group. Retains the
     * original constructor signature for existing callers.
     *
     * @param schemaName
     *          referenced schema
     * @param tableName
     *          referenced table
     * @param tableAlias
     *          visible alias
     * @param joinType
     *          introducing join type
     * @param joinCondition
     *          ON predicate
     * @param subquery
     *          parsed derived query
     * @param subquerySql
     *          derived SQL
     * @param commonTableExpression
     *          referenced CTE
     * @param usingColumns
     *          merged columns
     * @param valueTable
     *          inline values
     * @param unnest
     *          table function
     * @param lateral
     *          whether correlated
     * @param tableSample
     *          sampling specification
     * @param columnAliases
     *          positional column aliases
     */
    @SuppressWarnings("PMD.ExcessiveParameterList")
    public TableReference(String schemaName, String tableName, String tableAlias, JoinType joinType,
        Expression joinCondition, Select subquery, String subquerySql, CommonTableExpression commonTableExpression,
        List<String> usingColumns, ValueTableDefinition valueTable, UnnestDefinition unnest, boolean lateral,
        TableSampleDefinition tableSample, List<String> columnAliases) {
      this(schemaName, tableName, tableAlias, joinType, joinCondition, subquery, subquerySql, commonTableExpression,
          usingColumns, valueTable, unnest, lateral, tableSample, columnAliases, List.of(), false);
    }

    /**
     * Identifies a FROM subquery by its own SQL, rather than a CTE's stored plan.
     *
     * @return true when this reference must execute its own derived-table SQL
     */
    public boolean isDerivedTable() {
      return subquerySql != null;
    }
  }

  /**
   * Representation of a {@code TABLESAMPLE} clause discovered in the {@code FROM}
   * list.
   *
   * @param method
   *          sampling method requested by the query
   * @param valueType
   *          indicates whether the sampling argument represents a percentage or a
   *          fixed row count
   * @param value
   *          numeric value supplied to {@code TABLESAMPLE}
   * @param repeatableSeed
   *          optional seed requested through {@code REPEATABLE}
   */
  public record TableSampleDefinition(SampleMethod method, SampleValueType valueType, double value,
      Long repeatableSeed) {

    /**
     * Supported sampling methods.
     */
    public enum SampleMethod {
      /** System sampling selects rows using a deterministic stride. */
      SYSTEM,
      /** Bernoulli sampling evaluates each row independently. */
      BERNOULLI
    }

    /**
     * Indicates the semantics of the sampling argument.
     */
    public enum SampleValueType {
      /** Sampling argument represents a percentage. */
      PERCENTAGE,
      /** Sampling argument represents a fixed row count. */
      ROWS
    }

    /**
     * Normalize optional elements and guard against invalid values.
     */
    public TableSampleDefinition {
      method = method == null ? SampleMethod.SYSTEM : method;
      valueType = valueType == null ? SampleValueType.PERCENTAGE : valueType;
      if (Double.isNaN(value)) {
        value = 0D;
      }
      if (value < 0D) {
        throw new IllegalArgumentException("TABLESAMPLE value must be non-negative");
      }
    }
  }

  /**
   * Representation of a {@code VALUES} table constructor discovered in the
   * {@code FROM} clause or as a stand-alone query. A single empty row with no
   * columns represents the implicit input of a {@code SELECT} without
   * {@code FROM}.
   *
   * @param rows
   *          ordered collection of row expressions supplied to the constructor;
   *          each inner list represents a single row
   * @param columnNames
   *          physical column names exposed by the value table in projection order
   */
  public record ValueTableDefinition(List<List<Expression>> rows, List<String> columnNames) {

    /**
     * Create defensive copies of the supplied row and column metadata.
     */
    public ValueTableDefinition {
      rows = rows == null
          ? List.of()
          : rows.stream().map(row -> row == null ? List.<Expression>of() : List.copyOf(row)).toList();
      columnNames = columnNames == null ? List.of() : List.copyOf(columnNames);
    }
  }

  /**
   * Representation of an {@code UNNEST} table function discovered in the
   * {@code FROM} clause.
   *
   * @param expression
   *          the array expression supplied to {@code UNNEST}
   * @param withOrdinality
   *          {@code true} when {@code WITH ORDINALITY} is requested
   * @param columnAliases
   *          optional list of column aliases defined alongside the table alias
   */
  public record UnnestDefinition(Expression expression, boolean withOrdinality, List<String> columnAliases) {

    /**
     * Create a defensive copy of the alias list when present.
     */
    public UnnestDefinition {
      columnAliases = columnAliases == null ? List.of() : List.copyOf(columnAliases);
    }
  }

  /**
   * Parse a simple SELECT SQL statement (single-table).
   *
   * @param sql
   *          the SQL string, optionally containing {@code --} line comments or
   *          {@code /* ... *&#47;} block comments
   * @return the parsed Select representation
   */
  @SuppressWarnings("PMD.AvoidLiteralsInIfCondition")
  public static Select parseSelect(String sql) {
    Query query = parseQuery(sql);
    if (query instanceof Select sel) {
      return sel;
    }
    throw new IllegalArgumentException(
        "SQL statement does not represent a single SELECT query: " + SqlExceptions.describe(sql));
  }

  /**
   * Parse a simple SELECT statement while allowing qualified wildcard projections
   * to remain in the AST. This helper is intended for analysis scenarios where
   * the caller needs access to the raw projection items prior to expansion.
   *
   * @param sql
   *          the SQL string, optionally containing {@code --} line comments or
   *          {@code /* ... *&#47;} block comments
   * @return the parsed {@link Select} representation including any qualified
   *         wildcard entries
   */
  @SuppressWarnings("PMD.AvoidLiteralsInIfCondition")
  public static Select parseSelectAllowQualifiedWildcards(String sql) {
    Query query = parseQuery(sql, true);
    if (query instanceof Select sel) {
      return sel;
    }
    throw new IllegalArgumentException(
        "SQL statement does not represent a single SELECT query: " + SqlExceptions.describe(sql));
  }

  /**
   * Parse a SQL query producing either a plain SELECT or a set operation based
   * query.
   *
   * @param sql
   *          the SQL string, optionally containing {@code --} line comments or
   *          block comments
   * @return a parsed {@link Query} representation
   */
  public static Query parseQuery(String sql) {
    return parseQuery(sql, true);
  }

  /**
   * Parse a SQL query, optionally skipping interval operand validation for bound
   * parameter re-plans whose pre-substitution SQL was already validated.
   *
   * @param sql
   *          the SQL string, optionally containing {@code --} line comments or
   *          block comments
   * @param allowQualifiedWildcards
   *          whether qualified wildcard projections are accepted
   * @param skipIntervalOperands
   *          whether interval operand validation already ran on the
   *          pre-parameter-substitution SQL
   * @return a parsed {@link Query} representation
   */
  public static Query parseQuery(String sql, boolean allowQualifiedWildcards, boolean skipIntervalOperands) {
    return parseQuery(sql, allowQualifiedWildcards, null, skipIntervalOperands);
  }

  private static Query parseQuery(String sql, boolean allowQualifiedWildcards) {
    return parseQuery(sql, allowQualifiedWildcards, null);
  }

  /**
   * Parses a query through the shared fallbacks, optionally collecting parameter
   * context.
   *
   * @param sql
   *          the SQL text
   * @param allowQualifiedWildcards
   *          whether qualified wildcard projections are accepted
   * @param preparation
   *          optional preparation analysis destination
   * @return the normalized query
   * @throws IllegalArgumentException
   *           if parsing or validation fails
   */
  private static Query parseQuery(String sql, boolean allowQualifiedWildcards, PreparationContext preparation) {
    return parseQuery(sql, allowQualifiedWildcards, preparation, false);
  }

  /**
   * Parses a query, optionally skipping interval operand validation for bound
   * parameter re-plans whose pre-substitution SQL was already validated.
   *
   * @param sql
   *          the SQL text
   * @param allowQualifiedWildcards
   *          whether qualified wildcard projections are accepted
   * @param preparation
   *          optional preparation analysis destination
   * @param skipIntervalOperands
   *          whether interval operand validation already ran on the
   *          pre-parameter-substitution SQL
   * @return the normalized query
   * @throws IllegalArgumentException
   *           if parsing or validation fails
   */
  private static Query parseQuery(String sql, boolean allowQualifiedWildcards, PreparationContext preparation,
      boolean skipIntervalOperands) {
    String normalizedSql = normalizeSql(sql);
    try {
      return parseWithJsqlParser(normalizedSql, allowQualifiedWildcards, preparation, skipIntervalOperands);
    } catch (JSQLParserException e) {
      String compactedSql = compactWhitespace(normalizedSql);
      try {
        return parseWithJsqlParser(compactedSql, allowQualifiedWildcards, preparation, skipIntervalOperands);
      } catch (JSQLParserException ignored) {
        // Report the original syntax error after the compacted retry also fails.
      }
      // The top-level preparation prefix stays verbatim; it comes from the
      // preparing statement, not from this engine diagnostic.
      String message = "Failed to parse SQL: " + SqlExceptions.describe(sql);
      throw new IllegalArgumentException(message, new SQLSyntaxErrorException(message, "42000", e));
    } catch (IllegalArgumentException e) {
      if (SqlExceptions.findSqlStateFailure(e) != null) {
        // Valid SQL can fail semantic checks before input schemas are bound.
        // Preserve the same classified diagnostic as later preparation checks.
        throw e;
      }
      throw new IllegalArgumentException("Failed to parse SQL: " + SqlExceptions.describe(sql), e);
    } catch (Exception e) {
      throw new IllegalArgumentException("Failed to parse SQL: " + SqlExceptions.describe(sql), e);
    }
  }

  /**
   * Validates a parameterized query and collects direct row-count parameters
   * during the same parse, including fallback parsing and nested query scopes.
   *
   * @param sql
   *          the parameterized SQL after named parameters have been rewritten
   * @return parameter indexes mapped to LIMIT, OFFSET, or FETCH clause names
   * @throws IllegalArgumentException
   *           if the SQL cannot be parsed
   */
  public static Map<Integer, String> rowCountParameters(String sql) {
    return prepareQuery(sql).rowCountParameters();
  }

  /**
   * Parses and normalizes a query using JSqlParser's simple-first strategy.
   * Complex retries use a fresh identifier-aware parser and the default nesting
   * limit, and execution failures are propagated without retrying. The
   * non-standard syntax and reserved identifier checks run before normalization
   * so they inspect the original identifier quoting.
   *
   * @param sql
   *          statement text
   * @param allowQualifiedWildcards
   *          whether qualified wildcard projections are accepted
   * @param preparation
   *          optional preparation analysis destination
   * @param skipIntervalOperands
   *          whether interval operand validation already ran on the
   *          pre-parameter-substitution SQL
   * @return the normalized query
   * @throws JSQLParserException
   *           if parsing fails
   * @throws IllegalArgumentException
   *           if a pre-execution check rejects the query, carrying the classified
   *           SQLState in its cause
   */
  private static Query parseWithJsqlParser(String sql, boolean allowQualifiedWildcards, PreparationContext preparation,
      boolean skipIntervalOperands) throws JSQLParserException {
    var stmt = (net.sf.jsqlparser.statement.select.Select) JSqlParserSupport.parseStatement(sql);
    NonStandardSyntaxValidation.validate(stmt);
    ReservedIdentifierValidation.validate(stmt);
    validateExpressions(stmt, preparation);
    SqlExpressionNormalizer.normalize(stmt);
    RelationQualifierValidation.validate(stmt);
    ArrayQueryValidation.validate(stmt, table -> null, skipIntervalOperands);
    SubqueryDegreeValidation.validateSetOperations(stmt, table -> null);
    if (preparation != null) {
      preparation.statement = stmt;
    }
    return parseSelectStatement(stmt, List.of(), Map.of(), allowQualifiedWildcards);
  }

  /**
   * Validates decimal bounds and binary lengths and rejects aggregate FILTER
   * clauses, structurally invalid FETCH clauses, unimplemented IS JSON and IS
   * NORMALIZED predicates, datetime time zone specifications, and inline window
   * specifications referencing a named window in one pass before query planning,
   * optionally collecting row-count parameters and datetime dependencies.
   *
   * @param statement
   *          parsed SELECT, including nested scopes
   * @param preparation
   *          optional preparation analysis destination
   * @throws IllegalArgumentException
   *           if bounds are invalid or FILTER is present; a FETCH clause violates
   *           7.13 SR 32 (WITH TIES without ORDER BY, SQLState 42000), or uses
   *           WITH TIES or PERCENT on VALUES (SQLState 0A000); an IS JSON
   *           predicate, an 8.12 IS NORMALIZED predicate, or a 6.31 &lt;time
   *           zone&gt; specification (AT LOCAL, AT TIME ZONE) is present
   *           (SQLState 0A000 until #721, #768, and #529 are resolved); an inline
   *           window specification references a named window (SQLState 0A000 when
   *           the query's own WINDOW clause defines it, or an enclosing query's
   *           WINDOW clause defines it within the 7.11 SR 12 scope region, until
   *           #638 is resolved, and SQLState 42000 when no window is in scope,
   *           7.11 SR 10 a); a WINDOW clause definition references a named window
   *           (SQLState 0A000 when an earlier definition in the same clause names
   *           it, until #638 is resolved, and SQLState 42000 when no window is in
   *           scope, 7.11 SR 10 a and SR 12)
   */
  private static void validateExpressions(net.sf.jsqlparser.statement.select.Select statement,
      PreparationContext preparation) {
    JSqlParserSupport.visitExpressions(statement, new JSqlParserSupport.StatementExpressionVisitor() {
      // The query scopes whose expressions are currently visited, innermost
      // first, so an inline window specification can resolve a referenced
      // window name against the WINDOW clause of the query that owns the
      // specification and, failing that, against an enclosing query whose
      // select list simply contains a window function (7.11 GR 1) and whose
      // select list textually contains the nested query (7.11 SR 12).
      private final ArrayDeque<net.sf.jsqlparser.statement.select.Select> queryScopes = new ArrayDeque<>();

      /** {@inheritDoc} */
      @Override
      protected void visitQuery(net.sf.jsqlparser.statement.select.Select select, Runnable traversal) {
        // The definition check runs before the walk so a WINDOW clause defect
        // fails preparation even when no window function uses the definition.
        rejectWindowDefinitionsReferencingNamedWindows(select);
        queryScopes.push(select);
        try {
          traversal.run();
        } finally {
          queryScopes.pop();
        }
      }

      /** {@inheritDoc} */
      @Override
      protected void inspectRowCount(Expression expression, String clause) {
        if (preparation != null && expression instanceof JdbcParameter parameter) {
          preparation.rowCountParameters.put(parameter.getIndex(), clause);
        }
      }

      /** {@inheritDoc} */
      @Override
      protected void inspectFetch(Fetch fetch, net.sf.jsqlparser.statement.select.Select scope) {
        validateFetchScope(fetch, scope);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(TimeKeyExpression keyword, S context) {
        if (preparation != null) {
          preparation.timeDependent = true;
        }
        return super.visit(keyword, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Function function, S context) {
        if (preparation != null && (isTimeKeyword(function.getName()) || isTimeAnchoredTimestampCall(function))) {
          preparation.timeDependent = true;
        }
        return super.visit(function, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(Column column, S context) {
        if (preparation != null && SqlExpressionNormalizer.timeKeyword(column) != null) {
          preparation.timeDependent = true;
        }
        return super.visit(column, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        if (analytic.getFilterExpression() != null) {
          String message = "Aggregate FILTER (WHERE ...) clauses are not supported";
          throw new IllegalArgumentException(message, new SQLSyntaxErrorException(message, "42000"));
        }
        rejectInlineWindowReference(analytic, queryScopes);
        return super.visit(analytic, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(IsJsonExpression json, S context) {
        // The SQL/JSON IS JSON predicate has no evaluator yet (#721).
        throw SqlExceptions.unsupportedFeature("IS JSON predicates are not supported");
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(TimezoneExpression timezone, S context) {
        // The 6.31 <time zone> specifier (AT LOCAL, AT TIME ZONE) has no
        // evaluator yet (#529).
        throw SqlExceptions
            .unsupportedFeature("Datetime time zone specifications (AT LOCAL, AT TIME ZONE) are not supported");
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(IsNormalizedExpression normalized, S context) {
        // The 8.12 IS NORMALIZED predicate has no evaluator yet (#768).
        throw SqlExceptions.unsupportedFeature("IS NORMALIZED predicates are not supported");
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(TranscodingFunction convert, S context) {
        CastExpression cast = CastExpressions.asCast(convert);
        if (cast != null) {
          DecimalCasts.validateBounds(cast);
          ScalarExpressionSchemas.binaryLength(cast);
        }
        return super.visit(convert, context);
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(CastExpression cast, S context) {
        // When #432 makes TIME-to-TIMESTAMP casts depend on CURRENT_DATE,
        // include that implicit dependency in preparation.timeDependent too.
        DecimalCasts.validateBounds(cast);
        ScalarExpressionSchemas.binaryLength(cast);
        return super.visit(cast, context);
      }
    });
  }

  /**
   * Rejects an inline window specification that references an existing window by
   * name. The 6.10 SR 11 transformation rewrites the specification into a WINDOW
   * clause definition, so 7.11 SR 10 a requires the referenced name to be in
   * scope, and 7.11 GR 1 i) 4) B and 5) B give the new window the named window's
   * partitioning and ordering. Resolving named windows is unimplemented work
   * (#638), and evaluating the reference while ignoring it would silently return
   * wrong results, so a reference to a window in scope rejects with SQLState
   * 0A000 and a reference to no in-scope window rejects with the SQLState 42000
   * the SR 10 a violation carries. A name is in scope when the query's own WINDOW
   * clause defines it, or when an enclosing query's WINDOW clause defines it, the
   * nested query sits inside the enclosing select list (7.11 SR 12), and that
   * select list simply contains a window function (7.11 GR 1 b; 6.10 SR 4 a
   * counts a window function written in the ORDER BY, which the 7.13
   * transformation moves into the select list); GR 1 a) disregards the clause
   * otherwise, creating no window structure descriptor for the rewritten
   * definition to resolve against. A nested query written in an ORDER BY clause
   * is not standard SQL, because 7.13 SR 28 b forbids a query expression in a
   * sort key, but JParq accepts and executes it as an extension, and within that
   * extension the region includes the ORDER BY, so a reference there resolves
   * like a select-list one.
   *
   * @param analytic
   *          the analytic expression whose window specification to inspect
   * @param queryScopes
   *          the query scopes being visited, innermost first; the first scope is
   *          the query whose WINDOW clause the reference resolves in first, and
   *          the remaining scopes are the enclosing queries a 7.11 SR 12 scope
   *          region can reach
   * @throws IllegalArgumentException
   *           if the specification references a window by name
   */
  private static void rejectInlineWindowReference(AnalyticExpression analytic,
      ArrayDeque<net.sf.jsqlparser.statement.select.Select> queryScopes) {
    WindowDefinition definition = analytic.getWindowDefinition();
    if (definition == null) {
      return;
    }
    String name = definition.getBaseWindowName();
    if (name == null || name.isBlank()) {
      return;
    }
    Iterator<net.sf.jsqlparser.statement.select.Select> scopes = queryScopes.iterator();
    boolean inScope = scopes.hasNext() && definesWindow(scopes.next(), name);
    if (!inScope) {
      inScope = windowNameInScopeOfEnclosingQuery(analytic, scopes, name);
    }
    if (inScope) {
      throw SqlExceptions
          .unsupportedFeature("Inline window specifications referencing a named window are not supported: " + name);
    }
    throw SqlExceptions
        .syntaxFailure("Window name " + name + " does not refer to a window defined in the WINDOW clause");
  }

  /**
   * Reports whether an inline window specification inside a nested query
   * references a window an enclosing query's WINDOW clause defines in a scope the
   * nested query can reach. The 6.10 SR 11 transformation rewrites the
   * specification into a window definition inside the nested query, and 7.11 SR
   * 10 a requires that definition to be within the scope of an equivalent window
   * name. 7.11 SR 12 scopes a window name to the select list of the query
   * specification containing the WINDOW clause, so the nested query must sit
   * inside that select list. 7.11 GR 1 a) disregards the WINDOW clause when the
   * select list does not simply contain a window function, creating no window
   * structure descriptor for the rewritten definition to resolve against, and GR
   * 1 b) with i) creates the descriptors only otherwise; a window function
   * written in the ORDER BY also counts toward the GR 1 condition, because 6.10
   * SR 4 a counts it and the 7.13 transformation moves it into the select list
   * before GR 1 applies. SR 12's own ORDER BY extension never contains a nested
   * query in standard SQL, because 7.13 SR 28 b forbids a query expression in a
   * sort key, but JParq accepts scalar subqueries written in an ORDER BY clause
   * as an extension and executes them; within that extension a PlainSelect scope
   * entry contributes its ORDER BY to the region, so a reference written there
   * resolves like a select-list one. A set operation is not a simple table query,
   * so the walk skips it and a reference in a set-operation ORDER BY rejects with
   * 42000 (#640 tracks that form's unclassified execution failure).
   *
   * @param failingReference
   *          the analytic expression whose inline window specification the nested
   *          query's own WINDOW clause does not define
   * @param enclosingQueries
   *          the enclosing query scopes, innermost first
   * @param reference
   *          the referenced window name, quotes preserved
   * @return true when an enclosing query defines the name within a scope region
   *         that contains the nested query
   */
  private static boolean windowNameInScopeOfEnclosingQuery(Expression failingReference,
      Iterator<net.sf.jsqlparser.statement.select.Select> enclosingQueries, String reference) {
    while (enclosingQueries.hasNext()) {
      net.sf.jsqlparser.statement.select.Select enclosing = enclosingQueries.next();
      if (!(enclosing instanceof PlainSelect plain) || plain.getSelectItems() == null) {
        continue;
      }
      List<SelectItem<?>> items = plain.getSelectItems();
      List<OrderByElement> orderBy = plain.getOrderByElements();
      if (!definesWindow(plain, reference) || !scopeRegionSimplyContainsWindowFunction(items, orderBy)) {
        continue;
      }
      if (scopeRegionContainsExpression(items, orderBy, failingReference)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Reports whether the scope region of an enclosing query — its select list,
   * plus a window function written in its ORDER BY clause, which 6.10 SR 4 a
   * counts and the 7.13 transformation moves into the select list before 7.11 GR
   * 1 applies — simply contains a window function, the 7.11 GR 1 a) condition for
   * its WINDOW clause to be in effect. The scan descends through ordinary
   * expression structure but stops at a nested query, whose window functions
   * belong to that query's own scope.
   *
   * @param items
   *          the select list items to scan
   * @param orderBy
   *          the ORDER BY elements to scan, possibly null
   * @return true when the scope region simply contains a window function
   */
  private static boolean scopeRegionSimplyContainsWindowFunction(List<SelectItem<?>> items,
      List<OrderByElement> orderBy) {
    for (SelectItem<?> item : items) {
      if (item != null && regionExpressionContainsWindowFunction(item.getExpression())) {
        return true;
      }
    }
    if (orderBy != null) {
      for (OrderByElement element : orderBy) {
        if (element != null && regionExpressionContainsWindowFunction(element.getExpression())) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Scans one scope region expression for a window function without crossing a
   * nested query boundary.
   *
   * @param expression
   *          the expression to scan
   * @return true when the expression simply contains a window function
   */
  private static boolean regionExpressionContainsWindowFunction(Expression expression) {
    final boolean[] found = new boolean[1];
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        found[0] = true;
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(net.sf.jsqlparser.statement.select.Select select, S context) {
        return null;
      }

      /** {@inheritDoc} */
      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        return null;
      }
    }, null);
    return found[0];
  }

  /**
   * Reports whether the scope region of an enclosing query — its select list,
   * plus its ORDER BY clause within JParq's extension for scalar subqueries
   * written there, which 7.13 SR 28 b forbids in standard SQL — textually
   * contains an expression. The scan descends through nested queries, so a window
   * specification inside a subquery of the select list or of an ORDER BY clause
   * accepted as that extension is within the region, while one inside a FROM
   * clause subquery or a set operation is not.
   *
   * @param items
   *          the select list items to scan
   * @param orderBy
   *          the ORDER BY elements to scan, possibly null
   * @param target
   *          the expression whose presence in the scope region to detect
   * @return true when the scope region contains the expression
   */
  private static boolean scopeRegionContainsExpression(List<SelectItem<?>> items, List<OrderByElement> orderBy,
      Expression target) {
    final boolean[] found = new boolean[1];
    JSqlParserSupport.NamedArgumentVisitor scanner = new JSqlParserSupport.NamedArgumentVisitor() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        found[0] = found[0] || analytic == target;
        return super.visit(analytic, context);
      }
    };
    FromItemVisitorAdapter<Void> sources = new FromItemVisitorAdapter<>();
    SelectVisitorAdapter<Void> selects = new SelectVisitorAdapter<>(scanner, new PivotVisitorAdapter<>(scanner),
        new SelectItemVisitorAdapter<>(scanner), sources);
    sources.setSelectVisitor(selects);
    sources.setExpressionVisitor(scanner);
    scanner.setSelectVisitor(selects);
    for (SelectItem<?> item : items) {
      if (item != null) {
        item.getExpression().accept(scanner, null);
      }
      if (found[0]) {
        break;
      }
    }
    if (!found[0] && orderBy != null) {
      for (OrderByElement element : orderBy) {
        if (element != null) {
          element.getExpression().accept(scanner, null);
        }
        if (found[0]) {
          break;
        }
      }
    }
    return found[0];
  }

  /**
   * Rejects a WINDOW clause definition that references another window by name.
   * The 7.11 SR 12 scope of a new window name covers the window definitions that
   * follow it and the select list of the query specification that contains the
   * WINDOW clause, so a definition may reference only a window an earlier
   * definition in the same clause names; 7.11 SR 10 a requires that name to be in
   * scope, and 7.11 GR 1 i) 4) B and 5) B give the new window the named window's
   * partitioning and ordering. Resolving named windows is unimplemented work
   * (#638), and evaluating the definition while ignoring the reference would
   * silently return the values of an unnamed specification, so a reference to a
   * window an earlier definition names rejects with SQLState 0A000 and a
   * reference to no in-scope window — including a self-reference and a forward
   * reference — rejects with the SQLState 42000 the SR 10 a violation carries.
   * The check runs for every query scope whether or not a window function uses
   * the definition.
   *
   * @param scope
   *          the query whose WINDOW clause definitions to inspect
   * @throws IllegalArgumentException
   *           if a definition references a window by name
   */
  private static void rejectWindowDefinitionsReferencingNamedWindows(net.sf.jsqlparser.statement.select.Select scope) {
    if (!(scope instanceof PlainSelect plain) || plain.getWindowDefinitions() == null) {
      return;
    }
    List<WindowDefinition> definitions = plain.getWindowDefinitions();
    for (int index = 0; index < definitions.size(); index++) {
      WindowDefinition definition = definitions.get(index);
      String name = definition.getBaseWindowName();
      if (name == null || name.isBlank()) {
        continue;
      }
      if (definesWindowIn(definitions.subList(0, index), name)) {
        throw SqlExceptions
            .unsupportedFeature("Window definitions referencing a named window are not supported: " + name);
      }
      throw SqlExceptions
          .syntaxFailure("Window name " + name + " does not refer to a window defined in the WINDOW clause");
    }
  }

  /**
   * Reports whether the query's WINDOW clause defines the referenced window name.
   * 7.11 SR 12 scopes a new window name to the select list of the query
   * specification that contains the WINDOW clause, so every definition of the
   * clause is in scope for a specification written there; name equivalence
   * follows the 5.2 identifier rules ({@link #equivalentWindowName}).
   *
   * @param scope
   *          the query whose WINDOW clause definitions to inspect
   * @param reference
   *          the referenced window name, quotes preserved
   * @return true when the WINDOW clause defines an equivalent name
   */
  private static boolean definesWindow(net.sf.jsqlparser.statement.select.Select scope, String reference) {
    if (!(scope instanceof PlainSelect plain) || plain.getWindowDefinitions() == null) {
      return false;
    }
    return definesWindowIn(plain.getWindowDefinitions(), reference);
  }

  /**
   * Reports whether the supplied window definitions name the referenced window.
   * The 7.11 SR 12 scope of a WINDOW clause definition covers only the
   * definitions that precede it, while a select-list specification is scoped by
   * every definition of the clause.
   *
   * @param definitions
   *          the window definitions whose names to inspect
   * @param reference
   *          the referenced window name, quotes preserved
   * @return true when one of the definitions names an equivalent window
   */
  private static boolean definesWindowIn(List<WindowDefinition> definitions, String reference) {
    for (WindowDefinition window : definitions) {
      String defined = window.getWindowName();
      if (defined != null && !defined.isBlank() && equivalentWindowName(defined, reference)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Reports whether two window names are equivalent under the 5.2 identifier
   * equivalence rules. Two regular identifiers are equivalent when their
   * case-normal forms are equal (5.2 SR 27); a regular identifier and a delimited
   * identifier are equivalent when the case-normal form of the regular identifier
   * equals the delimited identifier body (5.2 SR 28); two delimited identifiers
   * are equivalent when their bodies are equal (5.2 SR 29). The case-normal form
   * transliterates each lower-case or title-case character to its Unicode
   * upper-case equivalent (5.2 SR 24), so quoted and unquoted names are not
   * categorically disjoint: {@code w} is equivalent to {@code "W"} but not to
   * {@code "w"}.
   *
   * @param left
   *          one window name, quotes preserved
   * @param right
   *          the other window name, quotes preserved
   * @return true when the two names are equivalent
   */
  private static boolean equivalentWindowName(String left, String right) {
    Identifier first = Identifier.of(left);
    Identifier second = Identifier.of(right);
    if (first == null || second == null) {
      return false;
    }
    if (!first.quoted() && !second.quoted()) {
      return first.text().toUpperCase(Locale.ROOT).equals(second.text().toUpperCase(Locale.ROOT));
    }
    if (first.quoted() && second.quoted()) {
      return first.text().equals(second.text());
    }
    Identifier regular = first.quoted() ? second : first;
    Identifier delimited = first.quoted() ? first : second;
    return regular.text().toUpperCase(Locale.ROOT).equals(delimited.text());
  }

  /**
   * Reports whether a TIMESTAMPADD or TIMESTAMPDIFF call with a day-or-larger
   * unit can read the execution date: a unit of that size applied to a time-only
   * value anchors the time to the current date per the ODBC rule, so a prepared
   * plan must not reuse a stale datetime snapshot across executions. The check is
   * deliberately conservative: only operands that provably carry their own date
   * are treated as static, because a false positive only defers plan reuse while
   * a false negative returns a wrong date.
   *
   * @param function
   *          parsed function expression
   * @return true when the call can depend on the execution date through an
   *         operand
   */
  private static boolean isTimeAnchoredTimestampCall(Function function) {
    ExpressionList<?> parameters = function.getParameters();
    if (parameters == null || parameters.size() < 3) {
      return false;
    }
    String name = function.getName().toUpperCase(Locale.ROOT);
    boolean add = "TIMESTAMPADD".equals(name);
    if (!add && !"TIMESTAMPDIFF".equals(name)) {
      return false;
    }
    if (!DateTimeFunctions.isCalendarUnit(parameters.get(0).toString())) {
      return false;
    }
    if (add) {
      return mayReadCurrentDate(parameters.get(2));
    }
    return mayReadCurrentDate(parameters.get(1)) || mayReadCurrentDate(parameters.get(2));
  }

  /**
   * Reports whether a timestamp-function operand can resolve to a time value
   * whose day-or-larger arithmetic anchors it to the current date. Only the DATE,
   * TIMESTAMP, DATETIME, and TIMESTAMPTZ literals, the {d} and {ts} escapes, and
   * DATE, DATETIME, or TIMESTAMP casts in any precision provably carry their own
   * date; everything else - a TIME literal, a {t} escape, any other CAST, a
   * column, a parameter, or a nested call - may.
   *
   * @param expression
   *          the parsed operand expression
   * @return true when the operand cannot be proven to carry its own date
   */
  private static boolean mayReadCurrentDate(Object expression) {
    if (expression instanceof CastExpression cast) {
      return !isDateOrTimestampCast(cast);
    }
    return !(expression instanceof DateValue || expression instanceof TimestampValue
        || (expression instanceof DateTimeLiteralExpression literal
            && (literal.getType() == DateTimeLiteralExpression.DateTime.DATE
                || literal.getType() == DateTimeLiteralExpression.DateTime.TIMESTAMP
                || literal.getType() == DateTimeLiteralExpression.DateTime.DATETIME
                || literal.getType() == DateTimeLiteralExpression.DateTime.TIMESTAMPTZ)));
  }

  /**
   * Reports whether a CAST provably produces a date or timestamp value from its
   * target type. JSqlParser's {@code isDate} and {@code isTimeStamp} helpers miss
   * precision-qualified types such as {@code TIMESTAMP(3)}, so the comparison
   * uses the base type name, stopping at a precision argument or a qualifier such
   * as {@code WITH TIME ZONE}.
   *
   * @param cast
   *          the parsed cast expression
   * @return true when the cast target is a DATE, DATETIME, TIMESTAMP, or
   *         TIMESTAMPTZ type in any precision form
   */
  private static boolean isDateOrTimestampCast(CastExpression cast) {
    String type = cast.getColDataType() == null ? null : cast.getColDataType().getDataType();
    if (type == null) {
      return false;
    }
    int end = type.length();
    for (int i = 0; i < end; i++) {
      char c = type.charAt(i);
      if (c == ' ' || c == '(') {
        end = i;
        break;
      }
    }
    String base = type.substring(0, end).toUpperCase(Locale.ROOT);
    return "DATE".equals(base) || "DATETIME".equals(base) || "TIMESTAMP".equals(base) || "TIMESTAMPTZ".equals(base);
  }

  /**
   * Parses and validates SQL while collecting execution-dependent planning needs.
   * Window functions in clauses the SQL standard does not permit are rejected
   * during preparation as well, in every nested query scope.
   *
   * @param sql
   *          SQL text after named parameters have been rewritten
   * @return parsed query, row-count bindings, and datetime dependency
   * @throws IllegalArgumentException
   *           if SQL parsing or validation fails, or a window function appears in
   *           a disallowed clause; the cause carries SQLState 42000
   */
  public static PreparedQuery prepareQuery(String sql) {
    return prepareQuery(sql, false);
  }

  /**
   * Validates a parameterized query and collects direct row-count parameters
   * during the same parse, optionally skipping interval operand validation for
   * bound parameter re-plans.
   *
   * @param sql
   *          SQL text after named parameters have been rewritten
   * @param skipIntervalOperands
   *          whether interval operand validation already ran on the
   *          pre-parameter-substitution SQL
   * @return parsed query, row-count bindings, and datetime dependency
   * @throws IllegalArgumentException
   *           if SQL parsing or validation fails, or a window function appears in
   *           a disallowed clause; the cause carries SQLState 42000
   */
  public static PreparedQuery prepareQuery(String sql, boolean skipIntervalOperands) {
    PreparationContext preparation = new PreparationContext();
    Query query = parseQuery(sql, true, preparation, skipIntervalOperands);
    WindowFunctions.rejectDisallowedWindowClauses(preparation.statement);
    return new PreparedQuery(query, Map.copyOf(preparation.rowCountParameters), preparation.timeDependent,
        preparation.statement);
  }

  /**
   * Preparation facts collected during the normal statement validation walk.
   *
   * @param query
   *          parsed query
   * @param rowCountParameters
   *          parameter indexes mapped to row-count clause names
   * @param timeDependent
   *          whether any scope contains a datetime value function
   * @param statement
   *          normalized parser syntax tree for internal schema-aware statement
   *          validation, or null when parsed without a preparation context;
   *          callers must treat it as read-only and not mutate it
   */
  public record PreparedQuery(Query query, Map<Integer, String> rowCountParameters, boolean timeDependent,
      net.sf.jsqlparser.statement.select.Select statement) {
  }

  /** Mutable analysis destination shared by parser retries and nested scopes. */
  private static final class PreparationContext {
    private final Map<Integer, String> rowCountParameters = new LinkedHashMap<>();
    private boolean timeDependent;
    /** Normalized statement captured for preparation-time clause validation. */
    private net.sf.jsqlparser.statement.select.Select statement;
  }

  private static String normalizeSql(String sql) {
    String normalizedSql = stripSqlComments(sql);
    return FunctionEscapeResolver.resolveJdbcFunctionEscapes(normalizedSql);
  }

  /**
   * Enters a SELECT's WITH scope before parsing its body or unwrapping it.
   *
   * @param stmt
   *          parsed SELECT
   * @param ctes
   *          inherited CTE declarations
   * @param cteLookup
   *          inherited declarations indexed by name
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @return parsed query with local declarations taking precedence
   */
  private static Query parseSelectStatement(net.sf.jsqlparser.statement.select.Select stmt,
      List<CommonTableExpression> ctes, Map<Identifier, CommonTableExpression> cteLookup,
      boolean allowQualifiedWildcards) {
    return parseSelectStatement(stmt, ctes, cteLookup, allowQualifiedWildcards, false);
  }

  /**
   * Enters a SELECT's WITH scope before parsing its body or unwrapping it.
   *
   * @param stmt
   *          parsed SELECT
   * @param ctes
   *          inherited CTE declarations
   * @param cteLookup
   *          inherited declarations indexed by name
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @param lateralScope
   *          whether the body belongs to a LATERAL input whose outer correlations
   *          are bound after rewriting
   * @return parsed query with local declarations taking precedence
   */
  private static Query parseSelectStatement(net.sf.jsqlparser.statement.select.Select stmt,
      List<CommonTableExpression> ctes, Map<Identifier, CommonTableExpression> cteLookup,
      boolean allowQualifiedWildcards, boolean lateralScope) {
    List<CommonTableExpression> declared = parseWithItems(stmt.getWithItemsList(), allowQualifiedWildcards,
        lateralScope);
    if (declared.isEmpty()) {
      return parseSelectBody(stmt, ctes, cteLookup, allowQualifiedWildcards, lateralScope);
    }
    Map<Identifier, CommonTableExpression> localNames = buildCteLookup(declared);
    List<CommonTableExpression> scoped = new ArrayList<>();
    ctes.stream().filter(cte -> cte.name().resolve(localNames) == null).forEach(scoped::add);
    scoped.addAll(declared);
    List<CommonTableExpression> visible = List.copyOf(scoped);
    return parseSelectBody(stmt, visible, buildCteLookup(visible), allowQualifiedWildcards, lateralScope);
  }

  /**
   * Parses a SELECT body after its own WITH declarations have entered scope.
   *
   * @param stmt
   *          SELECT body, possibly parenthesized
   * @param ctes
   *          visible CTE declarations
   * @param cteLookup
   *          visible declarations indexed by identifier
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain in the result
   * @param lateralScope
   *          whether the body belongs to a LATERAL input whose outer correlations
   *          are bound after rewriting
   * @return parsed query plan
   */
  private static Query parseSelectBody(net.sf.jsqlparser.statement.select.Select stmt, List<CommonTableExpression> ctes,
      Map<Identifier, CommonTableExpression> cteLookup, boolean allowQualifiedWildcards, boolean lateralScope) {
    if (stmt instanceof ParenthesedSelect parenthesed) {
      return parseSelectStatement(parenthesed.getSelect(), ctes, cteLookup, allowQualifiedWildcards, lateralScope);
    }
    if (stmt instanceof SetOperationList setList) {
      return parseSetOperationList(setList, ctes, cteLookup, allowQualifiedWildcards, lateralScope);
    }
    if (stmt instanceof PlainSelect plain) {
      return parsePlainSelect(plain, ctes, cteLookup, allowQualifiedWildcards, lateralScope);
    }
    if (stmt instanceof Values values) {
      return parseValuesSelect(values, ctes, cteLookup, allowQualifiedWildcards);
    }
    throw new IllegalArgumentException("Unsupported SELECT statement: " + stmt);
  }

  /**
   * Parses WITH items, keeping correlation scopes open for LATERAL bodies whose
   * outer references are bound after rewriting.
   *
   * @param withItems
   *          parsed WITH declarations, or null
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @param lateralScope
   *          whether the items belong to a LATERAL input awaiting outer binding
   * @return parsed common table expressions in declaration order
   */
  private static List<CommonTableExpression> parseWithItems(List<WithItem<?>> withItems,
      boolean allowQualifiedWildcards, boolean lateralScope) {
    if (withItems == null || withItems.isEmpty()) {
      return List.of();
    }
    // RECURSIVE is a clause-level keyword, but JSqlParser reports it on the
    // first WITH item only, so every item in the clause shares the flag.
    boolean recursive = JSqlParserSupport.isRecursiveWith(withItems);
    List<CommonTableExpression> parsed = new ArrayList<>(withItems.size());
    List<CommonTableExpression> prior = new ArrayList<>();
    for (WithItem<?> item : withItems) {
      if (item == null) {
        continue;
      }
      ParenthesedSelect select = item.getSelect();
      if (select == null || select.getSelect() == null) {
        throw new IllegalArgumentException("Unsupported WITH item: " + item);
      }
      String rawName = item.getAliasName();
      if (rawName == null) {
        rawName = item.getUnquotedAliasName();
      }
      if (rawName == null || rawName.isBlank()) {
        throw new IllegalArgumentException("WITH item is missing a valid name: " + item);
      }
      Identifier name = Identifier.of(rawName);
      if (name == null) {
        throw new IllegalArgumentException("WITH item is missing a name: " + item);
      }
      List<String> columnAliases = parseCteColumns(item.getWithItemList());
      List<CommonTableExpression> available = List.copyOf(prior);
      Map<Identifier, CommonTableExpression> availableLookup = buildCteLookup(available);
      Query query = parseSelectStatement(select.getSelect(), available, availableLookup, allowQualifiedWildcards,
          lateralScope);
      String sql = select.toString();
      CteReferenceFinder references = new CteReferenceFinder(name);
      JSqlParserSupport.visitExpressions(select, references);
      CommonTableExpression cte = new CommonTableExpression(name, columnAliases, query, sql, recursive,
          references.found, references.expressionReference);
      parsed.add(cte);
      prior.add(cte);
    }
    return List.copyOf(parsed);
  }

  /** Finds references to one declaration while respecting nested WITH scopes. */
  private static final class CteReferenceFinder extends JSqlParserSupport.StatementExpressionVisitor {
    private final Map<Identifier, Boolean> names;
    private boolean found;
    private boolean insideExpression;
    private boolean expressionReference;

    /**
     * Creates a scan for a single CTE declaration.
     *
     * @param cteName
     *          the name whose references are sought
     */
    CteReferenceFinder(Identifier cteName) {
      this.names = Map.of(cteName, Boolean.TRUE);
    }

    /** {@inheritDoc} */
    @Override
    public <S> Void visit(net.sf.jsqlparser.statement.select.Select nested, S context) {
      boolean previous = insideExpression;
      insideExpression = true;
      try {
        return super.visit(nested, context);
      } finally {
        insideExpression = previous;
      }
    }

    /** {@inheritDoc} */
    @Override
    protected void visitWithItem(WithItem<?> item, Runnable traversal) {
      // visitQuery handles declaration order and recursive visibility explicitly.
    }

    /** {@inheritDoc} */
    @Override
    protected void visitQuery(net.sf.jsqlparser.statement.select.Select select, Runnable traversal) {
      boolean shadowed = false;
      List<WithItem<?>> withItems = select.getWithItemsList();
      if (withItems != null && !withItems.isEmpty()) {
        boolean clauseRecursive = JSqlParserSupport.isRecursiveWith(withItems);
        boolean anyClaimsName = withItems.stream().anyMatch(this::claimsName);
        for (WithItem<?> item : withItems) {
          if (item == null) {
            continue;
          }
          if (!shadowed && !(clauseRecursive && anyClaimsName)) {
            item.getSelect().accept(getSelectVisitor(), null);
          }
          if (claimsName(item)) {
            shadowed = true;
          }
        }
      }
      if (!shadowed) {
        traversal.run();
      }
    }

    /**
     * Checks whether a local declaration shadows the target name.
     *
     * @param item
     *          the local declaration
     * @return whether its name matches the target
     */
    private boolean claimsName(WithItem<?> item) {
      if (item == null) {
        return false;
      }
      String alias = item.getAliasName() != null ? item.getAliasName() : item.getUnquotedAliasName();
      Identifier name = Identifier.of(alias);
      return name != null && name.resolve(names) != null;
    }

    /** {@inheritDoc} */
    @Override
    protected void inspectTable(Table table) {
      boolean qualified = table.getSchemaName() != null && !table.getSchemaName().isBlank()
          || table.getDatabase() != null && table.getDatabase().getDatabaseName() != null
              && !table.getDatabase().getDatabaseName().isBlank();
      Identifier name = Identifier.of(table.getName());
      if (!qualified && name != null && name.resolve(names) != null) {
        found = true;
        expressionReference |= insideExpression;
      }
    }
  }

  private static Map<Identifier, CommonTableExpression> buildCteLookup(List<CommonTableExpression> ctes) {
    if (ctes == null || ctes.isEmpty()) {
      return Map.of();
    }
    Map<Identifier, CommonTableExpression> lookup = new HashMap<>();
    for (CommonTableExpression cte : ctes) {
      if (cte == null || cte.name() == null) {
        continue;
      }
      if (cte.name().resolve(lookup) != null) {
        throw SqlExceptions.syntaxFailure("Duplicate CTE name detected: " + cte.name().text());
      }
      lookup.put(cte.name(), cte);
    }
    return Map.copyOf(lookup);
  }

  /**
   * Collapse consecutive whitespace into single spaces while preserving content
   * inside quoted string or identifier literals.
   *
   * @param sql
   *          SQL text to normalize
   * @return whitespace-normalized SQL
   */
  private static String compactWhitespace(String sql) {
    StringBuilder result = new StringBuilder(sql.length());
    boolean inSingleQuote = false;
    boolean inDoubleQuote = false;
    boolean lastWasSpace = false;
    for (int i = 0; i < sql.length(); i++) {
      char c = sql.charAt(i);
      char next = i + 1 < sql.length() ? sql.charAt(i + 1) : '\0';

      if (inSingleQuote) {
        result.append(c);
        if (c == '\'' && next == '\'') {
          result.append(next);
          i++;
        } else if (c == '\'') {
          inSingleQuote = false;
        }
        lastWasSpace = false;
        continue;
      }
      if (inDoubleQuote) {
        result.append(c);
        if (c == '"' && next == '"') {
          result.append(next);
          i++;
        } else if (c == '"') {
          inDoubleQuote = false;
        }
        lastWasSpace = false;
        continue;
      }
      if (Character.isWhitespace(c)) {
        if (!lastWasSpace) {
          result.append(' ');
          lastWasSpace = true;
        }
        continue;
      }
      if (c == '\'') {
        inSingleQuote = true;
      } else if (c == '"') {
        inDoubleQuote = true;
      }
      result.append(c);
      lastWasSpace = false;
    }
    return result.toString().trim();
  }

  private static Identifier identifier(Table table) {
    if (table == null) {
      return null;
    }
    String[] candidates = {
        table.getName(), table.getFullyQualifiedName(), table.getUnquotedName()
    };
    for (String candidate : candidates) {
      Identifier identifier = Identifier.of(candidate);
      if (identifier != null) {
        return identifier;
      }
    }
    return null;
  }

  private static List<String> parseCteColumns(List<SelectItem<?>> items) {
    if (items == null || items.isEmpty()) {
      return List.of();
    }
    List<String> columns = new ArrayList<>(items.size());
    for (SelectItem<?> item : items) {
      columns.add(item.toString().trim());
    }
    return List.copyOf(columns);
  }

  private static CommonTableExpression resolveCommonTableExpression(Table table,
      Map<Identifier, CommonTableExpression> cteLookup) {
    if (table == null || cteLookup == null || cteLookup.isEmpty()) {
      return null;
    }
    Identifier identifier = identifier(table);
    if (identifier == null) {
      return null;
    }
    return identifier.resolve(cteLookup);
  }

  /**
   * Parses a plain SELECT body into its normalized representation, validating
   * qualifier visibility against the inputs declared in the FROM clause.
   *
   * @param ps
   *          parsed SELECT body produced by JSqlParser
   * @param ctes
   *          visible CTE declarations
   * @param cteLookup
   *          visible declarations indexed by identifier
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @param lateralScope
   *          whether the body belongs to a LATERAL input whose outer correlations
   *          are bound after rewriting; qualifier visibility is then validated on
   *          the rewritten query instead
   * @return the normalized SELECT, including derived-table references and join
   *         participants
   * @throws IllegalArgumentException
   *           if the body is unsupported or references an unknown qualifier
   */
  private static Select parsePlainSelect(PlainSelect ps, List<CommonTableExpression> ctes,
      Map<Identifier, CommonTableExpression> cteLookup, boolean allowQualifiedWildcards, boolean lateralScope) {
    if (ps.getFromItem() == null) {
      validateTableFreeSelect(ps, false);
    }
    // A table-free SELECT evaluates its expressions once over an empty row.
    FromInfo fromInfo = ps.getFromItem() == null
        ? new FromInfo(null, null, null, Map.of(), null, null, null,
            new ValueTableDefinition(List.of(List.of()), List.of()), null, false, null, List.of(), List.of())
        : parseFromItem(ps.getFromItem(), ctes, cteLookup, allowQualifiedWildcards, false, lateralScope);
    List<JoinInfo> joinInfos = parseJoins(ps.getJoins(), ctes, cteLookup, allowQualifiedWildcards, lateralScope);
    List<TableReference> tableRefs = buildTableReferences(fromInfo, joinInfos);
    normalizeScopeQualifiers(ps, tableRefs);
    final Projection projection = parseProjectionList(ps.getSelectItems(), fromInfo, tableRefs,
        allowQualifiedWildcards);

    Expression whereExpr = ps.getWhere();
    if (tableRefs.size() == 1) {
      stripQualifier(whereExpr, qualifiers(tableRefs));
    }
    // Derived tables and CTEs materialize their own relational operations.
    // The consuming SELECT uses only its own bounds, ordering, and DISTINCT.
    final FetchShape fetch = extractFetch(ps.getFetch());
    final int limit = resolveLimit(ps.getLimit(), fetch);
    final int limitCap = extractLimit(ps.getLimit());
    final int offset = computeOffset(ps);
    List<OrderKey> orderKeys = computeOrderKeys(ps, projection.labels(), projection.expressions(), tableRefs);
    // 7.13 SR 32: WITH TIES retains the peers of the last counted row, so the
    // rows must be ordered by the clause it applies to.
    if (fetch.withTies() && orderKeys.isEmpty()) {
      throw SqlExceptions.syntaxFailure("FETCH WITH TIES requires an ORDER BY clause");
    }
    final boolean distinct = ps.getDistinct() != null;

    List<String> labels = projection.labels();
    List<String> physicalCols = projection.physicalCols();
    List<Expression> expressions = projection.expressions();
    List<Integer> expressionOrder = projection.expressionOrder();

    if (projection.selectAll()) {
      // Expand from the input schema at execution time. Inner expressions have
      // already been evaluated, and CTE output aliases may rename their fields.
      labels = List.of();
      physicalCols = List.of();
      expressions = List.of();
      expressionOrder = List.of();
    }

    if (physicalCols == null) {
      physicalCols = List.of();
    }
    if (orderKeys == null) {
      orderKeys = List.of();
    }

    Expression havingExpr = ps.getHaving();
    if (tableRefs.size() == 1) {
      // Keep qualifiers where removing them could turn an input column into a
      // SELECT alias during grouped validation.
      Set<String> outputNames = labels.stream().map(Identifier::lookupKey).collect(Collectors.toSet());
      stripQualifier(havingExpr, qualifiers(tableRefs), outputNames);
    }

    Expression joinCondition = combineJoinConditions(joinInfos, tableRefs);
    Expression combinedWhere = combineExpressions(joinCondition, whereExpr);
    Expression combinedHaving = havingExpr;

    List<String> labelsCopy = List.copyOf(labels);
    List<String> physicalCopy = Collections.unmodifiableList(new ArrayList<>(physicalCols));
    List<OrderKey> orderCopy = List.copyOf(orderKeys);
    List<Expression> expressionCopy = List.copyOf(expressions);
    List<Integer> expressionOrderCopy = List.copyOf(expressionOrder);
    List<QualifiedWildcard> wildcardCopy = List.copyOf(projection.qualifiedWildcards());

    GroupByInfo groupByInfo = parseGroupBy(ps.getGroupBy(), tableRefs);

    return new Select(labelsCopy, physicalCopy, fromInfo.tableName(), fromInfo.tableAlias(), combinedWhere, limit,
        limitCap, offset, fetch.percent(), fetch.withTies(), orderCopy, distinct, false, List.of(), expressionCopy,
        expressionOrderCopy, wildcardCopy, groupByInfo.expressions(), groupByInfo.groupingSets(), combinedHaving, -1, 0,
        List.of(), tableRefs, List.copyOf(ctes));
  }

  /**
   * Rejects references to an absent input while keeping nested query scopes
   * separate.
   *
   * @param select
   *          the table-free SELECT to validate
   * @param lateral
   *          whether this SELECT is a LATERAL input awaiting outer binding
   * @throws IllegalArgumentException
   *           if a column or projection wildcard requires an input
   */
  private static void validateTableFreeSelect(PlainSelect select, boolean lateral) {
    final var validator = new JSqlParserSupport.NamedArgumentVisitor() {
      /** {@inheritDoc} */
      @Override
      public <S> Void visit(TranscodingFunction convert, S context) {
        if (!lateral && !convert.isTranscodeStyle()) {
          CastExpression cast = CastExpressions.requireCast(convert, name -> false);
          return cast.getLeftExpression().accept(this, context);
        }
        return super.visit(convert, context);
      }

      @Override
      public <S> Void visit(Column column, S context) {
        if (column.getTable() == null && isTimeKeyword(column.getColumnName())) {
          return null;
        }
        if (lateral) {
          throw new IllegalArgumentException("Column references in LATERAL subqueries without FROM are not supported; "
              + "add an explicit input such as FROM (VALUES (1)) v(z): " + column);
        }
        throw new IllegalArgumentException("Missing column without FROM: " + column);
      }

      @Override
      public <S> Void visit(ParenthesedSelect nested, S context) {
        return null;
      }

      @Override
      public <S> Void visit(net.sf.jsqlparser.statement.select.Select nested, S context) {
        return null;
      }
    };
    Set<Identifier> aliases = new LinkedHashSet<>();
    List<Expression> expressions = new ArrayList<>();
    for (SelectItem<?> item : select.getSelectItems()) {
      Expression expression = item.getExpression();
      if (expression instanceof AllColumns || expression instanceof AllTableColumns) {
        throw new IllegalArgumentException("SELECT * without FROM is not valid");
      }
      expressions.add(expression);
      if (item.getAlias() != null) {
        aliases.add(Identifier.of(item.getAlias().getName()));
      }
    }
    expressions.add(select.getWhere());
    expressions.add(select.getHaving());
    if (select.getWindowDefinitions() != null) {
      for (var window : select.getWindowDefinitions()) {
        expressions.addAll(window.getAllExpressions());
      }
    }
    if (select.getDistinct() != null && select.getDistinct().getOnSelectItems() != null) {
      for (var item : select.getDistinct().getOnSelectItems()) {
        Expression expression = item.getExpression();
        if (expression instanceof Column column && column.getTable() == null
            && aliases.contains(Identifier.of(column.getColumnName()))) {
          continue;
        }
        expressions.add(expression);
      }
    }
    if (select.getGroupBy() != null && select.getGroupBy().getGroupByExpressionList() != null) {
      expressions.addAll(select.getGroupBy().getGroupByExpressionList());
    }
    if (select.getGroupBy() != null && select.getGroupBy().getGroupingSets() != null) {
      expressions.addAll(select.getGroupBy().getGroupingSets());
    }
    if (select.getOrderByElements() != null) {
      for (OrderByElement order : select.getOrderByElements()) {
        Expression expression = order.getExpression();
        if (expression instanceof Column column && column.getTable() == null
            && aliases.contains(Identifier.of(column.getColumnName()))) {
          continue;
        }
        expressions.add(expression);
      }
    }
    for (Expression expression : expressions) {
      if (expression != null) {
        expression.accept(validator, null);
      }
    }
  }

  private static Select parseValuesSelect(Values values, List<CommonTableExpression> ctes,
      Map<Identifier, CommonTableExpression> cteLookup, boolean allowQualifiedWildcards) {
    if (values == null) {
      throw new IllegalArgumentException("VALUES statement cannot be null");
    }
    FromInfo fromInfo = parseFromItem(values, ctes, cteLookup, allowQualifiedWildcards);
    if (fromInfo.valueTable() == null) {
      throw new IllegalArgumentException("VALUES statement did not produce a value table definition: " + values);
    }
    List<TableReference> tableRefs = buildTableReferences(fromInfo, List.of());
    List<String> columnNames = fromInfo.valueTable().columnNames();
    if (columnNames.isEmpty()) {
      throw new IllegalArgumentException(
          "VALUES statement must produce at least one column but produced zero: " + values);
    }
    List<String> labels = new ArrayList<>(columnNames);
    List<Expression> expressions = new ArrayList<>(columnNames.size());
    List<Integer> expressionOrder = new ArrayList<>(columnNames.size());
    for (int i = 0; i < columnNames.size(); i++) {
      String columnName = columnNames.get(i);
      Column column = new Column();
      column.setColumnName(columnName);
      String qualifier = fromInfo.tableAlias();
      if (qualifier != null && !qualifier.isBlank()) {
        Table table = new Table();
        table.setName(qualifier);
        column.setTable(table);
      }
      expressions.add(column);
      expressionOrder.add(i);
    }
    List<String> labelCopy = List.copyOf(labels);
    List<String> columnCopy = List.copyOf(columnNames);
    List<Expression> expressionCopy = List.copyOf(expressions);
    List<Integer> orderCopy = List.copyOf(expressionOrder);
    return new Select(labelCopy, columnCopy, fromInfo.tableName(), fromInfo.tableAlias(), null, -1, -1, 0, null, false,
        List.of(), false, false, List.of(), expressionCopy, orderCopy, List.of(), List.of(), List.of(), null, -1, 0,
        List.of(), tableRefs, List.copyOf(ctes));
  }

  /**
   * Parse a {@link SetOperationList} into a {@link SetQuery} representation.
   *
   * @param list
   *          parsed set operation list produced by JSqlParser
   * @param ctes
   *          visible CTE declarations
   * @param cteLookup
   *          visible declarations indexed by identifier
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @param lateralScope
   *          whether the components belong to a LATERAL input whose outer
   *          correlations are bound after rewriting
   * @return a normalized {@link SetQuery} describing the components and modifiers
   */
  private static SetQuery parseSetOperationList(SetOperationList list, List<CommonTableExpression> ctes,
      Map<Identifier, CommonTableExpression> cteLookup, boolean allowQualifiedWildcards, boolean lateralScope) {
    List<net.sf.jsqlparser.statement.select.Select> selects = list.getSelects();
    List<SetOperation> operations = list.getOperations();
    if (selects == null || selects.isEmpty()) {
      throw new IllegalArgumentException("Set operation query must contain at least one SELECT statement");
    }
    normalizeSetRowBounds(list, selects.getLast());
    List<SetComponent> components = new ArrayList<>();
    for (int i = 0; i < selects.size(); i++) {
      net.sf.jsqlparser.statement.select.Select body = selects.get(i);
      Query component = parseSelectStatement(body, ctes, cteLookup, allowQualifiedWildcards, lateralScope);
      SetOperator operator = SetOperator.FIRST;
      if (i > 0) {
        SetOperation op = operations.get(i - 1);
        if (op instanceof UnionOp unionOp) {
          operator = unionOp.isAll() ? SetOperator.UNION_ALL : SetOperator.UNION;
        } else if (op instanceof IntersectOp intersectOp) {
          operator = intersectOp.isAll() ? SetOperator.INTERSECT_ALL : SetOperator.INTERSECT;
        } else if (op instanceof ExceptOp exceptOp) {
          operator = exceptOp.isAll() ? SetOperator.EXCEPT_ALL : SetOperator.EXCEPT;
        } else {
          throw new IllegalArgumentException("Unsupported set operation: " + op);
        }
      }
      components.add(new SetComponent(component, operator, body.toString()));
    }
    List<SetOrder> orderBy = parseSetOrderBy(list.getOrderByElements());
    validateSetOrderPositions(orderBy, components.getFirst());
    FetchShape fetch = extractFetch(list.getFetch());
    int limit = resolveLimit(list.getLimit(), fetch);
    int limitCap = extractLimit(list.getLimit());
    int offset = extractOffset(list.getOffset());
    return new SetQuery(List.copyOf(components), orderBy, limit, limitCap, offset, fetch.percent(), fetch.withTies(),
        List.copyOf(ctes));
  }

  /**
   * Range-checks positional set ORDER BY references at preparation when the first
   * branch fixes the result width: an explicit select list determines the width,
   * while a wildcard branch defers the check to execution.
   *
   * @param orderBy
   *          the parsed set ORDER BY keys
   * @param first
   *          the first set component, whose projection determines the result
   *          width
   * @throws IllegalArgumentException
   *           if a positional reference is outside the known width, with SQLState
   *           42000 naming the position as written
   */
  private static void validateSetOrderPositions(List<SetOrder> orderBy, SetComponent first) {
    if (orderBy.isEmpty() || !(first.query() instanceof Select select)) {
      return;
    }
    if (select.labels().isEmpty() || !select.qualifiedWildcards().isEmpty()) {
      return;
    }
    for (SetOrder order : orderBy) {
      if (order.ordinal() != null) {
        OrderingUtil.position(order.ordinal(), select.labels().size());
      }
    }
  }

  /**
   * Moves trailing row bounds from an unparenthesized final branch to its set.
   * JSqlParser can attach LIMIT and OFFSET to the branch when no set ORDER BY is
   * present, even when FETCH belongs to the set. Normalize before creating
   * component plans and SQL so branch execution cannot consume these bounds.
   * Parentheses keep the enclosed query's bounds local to that branch. This
   * mutates the tree owned by the current parse, after expression and
   * relation-qualifier validation have finished; callers receive query plans
   * rather than the original statement tree.
   *
   * @param list
   *          the set operation receiving the trailing clauses
   * @param last
   *          the final branch without unwrapping parentheses
   */
  private static void normalizeSetRowBounds(SetOperationList list, net.sf.jsqlparser.statement.select.Select last) {
    if (last instanceof ParenthesedSelect) {
      return;
    }
    if (list.getLimit() == null) {
      list.setLimit(last.getLimit());
      last.setLimit(null);
    }
    if (list.getOffset() == null) {
      list.setOffset(last.getOffset());
      last.setOffset(null);
    }
    if (list.getFetch() == null) {
      list.setFetch(last.getFetch());
      last.setFetch(null);
    }
  }

  /**
   * Parse ORDER BY elements applied to a set operation query.
   *
   * @param orderByElements
   *          raw ORDER BY elements from the parser
   * @return normalized {@link SetOrder} definitions
   * @throws IllegalArgumentException
   *           if a positional reference cannot be represented or is zero, with
   *           SQLState 42000; range checks against the set result run at
   *           execution, also for an empty result
   */
  private static List<SetOrder> parseSetOrderBy(List<OrderByElement> orderByElements) {
    if (orderByElements == null || orderByElements.isEmpty()) {
      return List.of();
    }
    List<SetOrder> orders = new ArrayList<>(orderByElements.size());
    for (OrderByElement element : orderByElements) {
      Expression expression = element.getExpression();
      String ordinal = null;
      String columnLabel = null;
      Expression orderExpression = null;
      if (expression instanceof LongValue value) {
        // The literal stays as written so the execution-time range check can
        // name it verbatim; the parse rejects zero and unrepresentable values
        // at preparation.
        ordinal = value.getStringValue();
        OrderingUtil.position(ordinal);
      } else if (expression instanceof Column column) {
        columnLabel = column.getColumnName();
      } else {
        orderExpression = expression;
      }
      boolean asc = !element.isAscDescPresent() || element.isAsc();
      orders.add(new SetOrder(ordinal, columnLabel, asc, orderExpression, element.getNullOrdering()));
    }
    return List.copyOf(orders);
  }

  /**
   * Extract the LIMIT value from a parsed clause.
   *
   * @param limit
   *          LIMIT clause (may be {@code null})
   * @return limit value, or {@code -1} when not specified
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unsupported expressions, 2201W/2201X
   *           for negative counts, 22003 for overflow, or 0A000 for comma-form
   *           LIMIT
   */
  private static int extractLimit(Limit limit) {
    if (limit != null && limit.getOffset() != null) {
      throw SqlExceptions.unsupportedFeature("LIMIT offset, count is not supported; use OFFSET and LIMIT");
    }
    if (limit == null || limit.getRowCount() == null) {
      return -1;
    }
    return extractRowCount(limit.getRowCount(), "LIMIT");
  }

  /**
   * Extract the row-count shape from a FETCH clause: an integer count, a PERCENT
   * value, the WITH TIES option, or any combination (7.13 GR 7 b, GR 7 d i). The
   * count is {@code -1} when the clause specifies PERCENT or no clause is
   * present; an omitted count defaults to one row (GR 7 b iii).
   *
   * @param fetch
   *          FETCH clause (may be {@code null})
   * @return the resolved fetch shape
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unsupported expressions, 2201W for
   *           negative counts or percentages, or 22003 for overflow
   */
  private static FetchShape extractFetch(Fetch fetch) {
    if (fetch == null) {
      return FetchShape.NONE;
    }
    boolean withTies = JSqlParserSupport.hasFetchOption(fetch, "WITH TIES");
    if (JSqlParserSupport.hasFetchOption(fetch, "PERCENT")) {
      Expression expression = fetch.getExpression();
      if (expression == null) {
        throw SqlExceptions.syntaxFailure("FETCH PERCENT requires a percentage value");
      }
      return new FetchShape(-1, extractPercentValue(expression), withTies);
    }
    Expression expression = fetch.getExpression();
    if (expression == null) {
      return new FetchShape(1, null, withTies);
    }
    return new FetchShape(extractRowCount(expression, "FETCH"), null, withTies);
  }

  /**
   * Reads the FETCH PERCENT value. JDBC parameters use a temporary zero during
   * syntax validation; execution reparses the query after binding parameter
   * values, like the integer row counts. An approximate numeric literal (text
   * with an exponent, 5.3 SR 23) takes its approximate value: 5.3 GR 5 gives an
   * underflowing value as the rounded zero, so 1e-400 behaves exactly like 0e0,
   * and an overflowing literal never reaches this path because prepare-time
   * syntax validation rejects it (SR 23, NOTE 111). An exact literal without an
   * exponent (SR 22) parses exactly, so a decimal with hundreds of leading
   * fractional zeros keeps its tiny nonzero value. The value then clamps to the
   * engine bounds like the bound-parameter path, which does not change the
   * result: any percentage at or above 100 retains the full result, and any
   * positive percentage down to 1E-12 retains a single row.
   *
   * @param expression
   *          the parsed percentage expression
   * @return the clamped non-negative percentage value
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for non-numeric expressions, or 2201W for a
   *           negative percentage
   */
  private static BigDecimal extractPercentValue(Expression expression) {
    if (expression instanceof JdbcParameter) {
      return BigDecimal.ZERO;
    }
    Expression magnitude = expression;
    char sign = '+';
    if (expression instanceof SignedExpression signed) {
      if (signed.getSign() != '+' && signed.getSign() != '-') {
        throw SqlExceptions.syntaxFailure(
            "FETCH PERCENT requires a nonnegative numeric literal: " + SqlExceptions.describe(expression));
      }
      magnitude = signed.getExpression();
      sign = signed.getSign();
    }
    BigDecimal value;
    if (magnitude instanceof LongValue literal) {
      value = new BigDecimal(literal.getBigIntegerValue());
    } else if (magnitude instanceof DoubleValue literal) {
      String text = literal.toString();
      try {
        // An approximate numeric literal (text with an exponent) takes its
        // approximate value: GR 5 gives an underflowing value as the rounded
        // zero, so 1e-400 behaves exactly like 0e0, and an overflowing literal
        // is rejected at prepare time and never reaches here. An exact literal
        // without an exponent (SR 22) keeps the exact decimal path.
        if (text.indexOf('e') >= 0 || text.indexOf('E') >= 0) {
          value = BigDecimal.valueOf(Double.parseDouble(text));
        } else {
          value = new BigDecimal(text);
        }
      } catch (NumberFormatException e) {
        throw SqlExceptions.syntaxFailure(
            "FETCH PERCENT requires a nonnegative numeric literal: " + SqlExceptions.describe(expression));
      }
    } else {
      throw SqlExceptions
          .syntaxFailure("FETCH PERCENT requires a nonnegative numeric literal: " + SqlExceptions.describe(expression));
    }
    if (sign == '-') {
      value = value.negate();
    }
    if (value.signum() < 0) {
      SQLDataException failure = SqlExceptions.invalidRowCount("FETCH PERCENT", value);
      throw new IllegalArgumentException(failure.getMessage(), failure);
    }
    return FetchSlicer.clampPercent(value);
  }

  /**
   * Validates the structural rules of a FETCH clause before planning: WITH TIES
   * requires an ORDER BY clause in the same query (7.13 SR 32), and the VALUES
   * row-limiting scope does not implement WITH TIES or PERCENT yet. Plain count
   * FETCH clauses on VALUES keep their existing treatment.
   *
   * @param fetch
   *          the parsed FETCH clause
   * @param scope
   *          the query owning the clause
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for WITH TIES without ORDER BY, or 0A000
   *           for WITH TIES or PERCENT on VALUES
   */
  private static void validateFetchScope(Fetch fetch, net.sf.jsqlparser.statement.select.Select scope) {
    boolean withTies = JSqlParserSupport.hasFetchOption(fetch, "WITH TIES");
    boolean percent = JSqlParserSupport.hasFetchOption(fetch, "PERCENT");
    if (scope instanceof Values) {
      if (withTies || percent) {
        throw SqlExceptions
            .unsupportedFeature("FETCH option " + (withTies ? "WITH TIES" : "PERCENT") + " is not supported on VALUES");
      }
      return;
    }
    if (withTies) {
      var orderBy = scope.getOrderByElements();
      if (orderBy == null || orderBy.isEmpty()) {
        throw SqlExceptions.syntaxFailure("FETCH WITH TIES requires an ORDER BY clause");
      }
    }
  }

  /**
   * Resolve the effective LIMIT by combining SQL LIMIT and FETCH clauses. When
   * both are supplied (which is non-standard), the more restrictive value bounds
   * the counted window. WITH TIES may extend that window with the peers of the
   * last counted row, and the original LIMIT clause caps the final window as a
   * hard output limit (see {@link FetchSlicer#bounds}). A FETCH PERCENT
   * contributes no integer count; its effective count is computed from the
   * cardinality at run time and combined with an integer count by taking the more
   * restrictive value then.
   *
   * @param limit
   *          LIMIT clause (may be {@code null})
   * @param fetch
   *          the resolved FETCH shape
   * @return the effective limit, or {@code -1} when neither clause specifies an
   *         integer count
   */
  private static int resolveLimit(Limit limit, FetchShape fetch) {
    int limitValue = extractLimit(limit);
    int fetchValue = fetch.count();
    if (limitValue >= 0 && fetchValue >= 0) {
      return Math.min(limitValue, fetchValue);
    }
    return limitValue >= 0 ? limitValue : fetchValue;
  }

  /**
   * Extract the OFFSET value from a parsed clause.
   *
   * @param offset
   *          OFFSET clause (may be {@code null})
   * @return offset value, or {@code 0} when not specified
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unsupported expressions, 2201W/2201X
   *           for negative counts, or 22003 for overflow
   */
  private static int extractOffset(Offset offset) {
    if (offset == null || offset.getOffset() == null) {
      return 0;
    }
    return extractRowCount(offset.getOffset(), "OFFSET");
  }

  /**
   * Reads a nonnegative integer row count without narrowing overflow. JDBC
   * parameters use a temporary zero during syntax validation; execution reparses
   * the query after binding parameter values.
   *
   * @param expression
   *          the parsed row-count expression
   * @param clause
   *          the clause name used in diagnostics
   * @return the row count in the supported integer range
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unsupported expressions, 2201W/2201X
   *           for negative counts, or 22003 for overflow
   */
  private static int extractRowCount(Expression expression, String clause) {
    if (expression instanceof JdbcParameter) {
      return 0;
    }
    Expression magnitude = expression;
    char sign = '+';
    if (expression instanceof SignedExpression signed) {
      if (signed.getSign() != '+' && signed.getSign() != '-') {
        throw SqlExceptions
            .syntaxFailure(clause + " requires a nonnegative integer literal: " + SqlExceptions.describe(expression));
      }
      magnitude = signed.getExpression();
      sign = signed.getSign();
    }
    if (!(magnitude instanceof LongValue literal)) {
      throw SqlExceptions
          .syntaxFailure(clause + " requires a nonnegative integer literal: " + SqlExceptions.describe(expression));
    }
    BigInteger value = literal.getBigIntegerValue();
    if (sign == '-') {
      value = value.negate();
    }
    if (value.signum() < 0) {
      SQLDataException failure = SqlExceptions.invalidRowCount(clause, value);
      throw new IllegalArgumentException(failure.getMessage(), failure);
    }
    try {
      return value.intValueExact();
    } catch (ArithmeticException e) {
      String message = clause + " row count exceeds " + Integer.MAX_VALUE + ": " + value;
      throw new IllegalArgumentException(message, new SQLDataException(message, "22003", e));
    }
  }

  // === Parsing Helper Methods =================================================

  /**
   * Internal record to hold the projection (SELECT list) results.
   */
  private record Projection(List<String> labels, List<String> physicalCols, List<Expression> expressions,
      List<Integer> expressionOrder, List<QualifiedWildcard> qualifiedWildcards, boolean selectAll) {
  }

  /**
   * Parses an input relation, retaining nested parenthesized joins.
   *
   * @param fromItem
   *          input relation
   * @param ctes
   *          visible CTE declarations
   * @param cteLookup
   *          CTE declarations indexed by identifier
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @return parsed input and any nested join participants
   * @throws IllegalArgumentException
   *           if the input is unsupported or invalid
   */
  private static FromInfo parseFromItem(FromItem fromItem, List<CommonTableExpression> ctes,
      Map<Identifier, CommonTableExpression> cteLookup, boolean allowQualifiedWildcards) {
    return parseFromItem(fromItem, ctes, cteLookup, allowQualifiedWildcards, false, false);
  }

  /**
   * Parses a relation with an optional inherited LATERAL context.
   *
   * @param fromItem
   *          input relation
   * @param ctes
   *          visible CTE declarations
   * @param cteLookup
   *          CTE declarations indexed by identifier
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @param lateralHint
   *          whether the enclosing join requests LATERAL evaluation
   * @param lenientQualifiers
   *          whether the enclosing LATERAL body may reference outer qualifiers
   *          that are bound after correlation rewriting
   * @return parsed input and any nested join participants
   * @throws IllegalArgumentException
   *           if the input is unsupported or invalid
   */
  private static FromInfo parseFromItem(FromItem fromItem, List<CommonTableExpression> ctes,
      Map<Identifier, CommonTableExpression> cteLookup, boolean allowQualifiedWildcards, boolean lateralHint,
      boolean lenientQualifiers) {
    boolean lateral = lateralHint;
    TableSampleDefinition tableSample = parseTableSample(fromItem);
    if (fromItem instanceof Table t) {
      String tableName = t.getName();
      String schemaName = t.getSchemaName();
      final String tableAlias = (t.getAlias() != null) ? t.getAlias().getName() : null;
      if (InformationSchemaTables.matchesQualifiedName(schemaName, tableName, t.getFullyQualifiedName())) {
        tableName = InformationSchemaTables.TABLE_IDENTIFIER;
        schemaName = IdentifierUtil.sanitizeIdentifier(t.getSchemaName());
      } else if (InformationSchemaColumns.matchesQualifiedName(schemaName, tableName, t.getFullyQualifiedName())) {
        tableName = InformationSchemaColumns.TABLE_IDENTIFIER;
        schemaName = IdentifierUtil.sanitizeIdentifier(t.getSchemaName());
      }
      CommonTableExpression cte = resolveCommonTableExpression(t, cteLookup);
      Map<String, String> mapping = Map.of();
      Select innerSelect = null;
      List<String> columnAliases = extractAliasColumns(t.getAlias());
      validateDerivedColumnAliases(columnAliases);
      if (cte != null) {
        if (cte.query() instanceof Select selectQuery) {
          innerSelect = selectQuery;
          mapping = buildColumnMapping(selectQuery);
        }
        if (cte.columnAliases() != null && !cte.columnAliases().isEmpty()) {
          Map<String, String> aliasMapping = new HashMap<>();
          for (String alias : cte.columnAliases()) {
            if (alias != null && !alias.isBlank()) {
              aliasMapping.put(alias, alias);
            }
          }
          if (!aliasMapping.isEmpty()) {
            mapping = Map.copyOf(aliasMapping);
          }
        }
      }
      return new FromInfo(schemaName, tableName, tableAlias, mapping, innerSelect, null, cte, null, null, lateral,
          tableSample, columnAliases, List.of());
    }
    if (fromItem instanceof ParenthesedFromItem parenthesed) {
      FromItem inner = parenthesed.getFromItem();
      if (parenthesed.getJoins() != null && !parenthesed.getJoins().isEmpty()) {
        FromInfo base = parseFromItem(inner, ctes, cteLookup, allowQualifiedWildcards, lateral, lenientQualifiers);
        List<JoinInfo> joins = parseJoins(parenthesed.getJoins(), ctes, cteLookup, allowQualifiedWildcards,
            lenientQualifiers);
        FromInfo group = new FromInfo(null, null, null, Map.of(), null, null, null, null, null, lateral, tableSample,
            List.of(), buildTableReferences(base, joins));
        return applyAlias(group, parenthesed.getAlias());
      }
      FromInfo innerInfo = parseFromItem(inner, ctes, cteLookup, allowQualifiedWildcards, lateral, lenientQualifiers);
      FromInfo aliased = applyAlias(innerInfo, parenthesed.getAlias());
      return applySample(aliased, tableSample);
    }
    if (fromItem instanceof LateralSubSelect lateralSub) {
      lateral = true;
      Alias aliasNode = lateralSub.getAlias();
      FromInfo info = parseSubSelect(lateralSub.getSelect(), aliasNode, ctes, cteLookup, allowQualifiedWildcards,
          lateral, lenientQualifiers);
      return applySample(info, tableSample);
    }
    if (fromItem instanceof ParenthesedSelect sub) {
      Alias aliasNode = sub.getAlias();
      FromInfo info = parseSubSelect(sub.getSelect(), aliasNode, ctes, cteLookup, allowQualifiedWildcards, lateral,
          lenientQualifiers);
      return applySample(info, tableSample);
    }
    if (fromItem instanceof TableFunction tableFunction) {
      boolean tableFunctionLateral = lateral || "lateral".equalsIgnoreCase(tableFunction.getPrefix());
      FromInfo info = parseTableFunction(tableFunction, tableFunctionLateral);
      return applySample(info, tableSample);
    }
    if (fromItem instanceof Values valuesItem) {
      FromInfo info = parseValuesFromItem(valuesItem, lateral);
      return applySample(info, tableSample);
    }
    throw new IllegalArgumentException("Unsupported FROM item: " + fromItem);
  }

  private static TableSampleDefinition parseTableSample(FromItem fromItem) {
    if (fromItem == null) {
      return null;
    }
    SampleClause sampleClause = fromItem.getSampleClause();
    if (sampleClause == null) {
      return null;
    }
    Number argument = sampleClause.getPercentageArgument();
    if (argument == null) {
      throw new IllegalArgumentException("TABLESAMPLE requires a numeric argument: " + fromItem);
    }
    double value = argument.doubleValue();
    String unit = sampleClause.getPercentageUnit();
    TableSampleDefinition.SampleValueType valueType = "ROWS".equalsIgnoreCase(unit)
        ? TableSampleDefinition.SampleValueType.ROWS
        : TableSampleDefinition.SampleValueType.PERCENTAGE;
    if (valueType == TableSampleDefinition.SampleValueType.PERCENTAGE && value > 100D) {
      value = 100D;
    }
    TableSampleDefinition.SampleMethod method = mapSampleMethod(sampleClause.getMethod());
    Number repeat = sampleClause.getRepeatArgument();
    Long seed = repeat == null ? null : repeat.longValue();
    return new TableSampleDefinition(method, valueType, value, seed);
  }

  private static TableSampleDefinition.SampleMethod mapSampleMethod(SampleClause.SampleMethod method) {
    if (method == null) {
      return TableSampleDefinition.SampleMethod.SYSTEM;
    }
    return switch (method) {
      case BERNOULLI -> TableSampleDefinition.SampleMethod.BERNOULLI;
      case SYSTEM, BLOCK -> TableSampleDefinition.SampleMethod.SYSTEM;
      default -> TableSampleDefinition.SampleMethod.SYSTEM;
    };
  }

  private static FromInfo applySample(FromInfo info, TableSampleDefinition tableSample) {
    if (info == null || tableSample == null) {
      return info;
    }
    return new FromInfo(info.schemaName(), info.tableName(), info.tableAlias(), info.columnMapping(),
        info.innerSelect(), info.subquerySql(), info.commonTableExpression(), info.valueTable(), info.unnest(),
        info.lateral(), tableSample, info.columnAliases(), info.joinGroup());
  }

  /**
   * Parses a derived query without restricting its body to a plain SELECT.
   *
   * @param body
   *          the complete derived query, including local WITH declarations
   * @param aliasNode
   *          the optional table and column aliases
   * @param ctes
   *          visible inherited CTE declarations
   * @param cteLookup
   *          inherited declarations indexed by identifier
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @param lateral
   *          whether the query requires per-row outer binding
   * @param lenientQualifiers
   *          whether the enclosing LATERAL body may reference outer qualifiers
   *          that are bound after correlation rewriting
   * @return the reference used to materialize the query independently
   */
  private static FromInfo parseSubSelect(net.sf.jsqlparser.statement.select.Select body, Alias aliasNode,
      List<CommonTableExpression> ctes, Map<Identifier, CommonTableExpression> cteLookup,
      boolean allowQualifiedWildcards, boolean lateral, boolean lenientQualifiers) {
    if (body == null) {
      throw new IllegalArgumentException("Derived table requires a query");
    }
    List<String> columnAliases = extractAliasColumns(aliasNode);
    validateDerivedColumnAliases(columnAliases);
    if (lateral && body instanceof PlainSelect plain && plain.getFromItem() == null) {
      validateTableFreeSelect(plain, true);
    }
    Query query = parseSelectStatement(body, ctes, cteLookup, allowQualifiedWildcards, lateral || lenientQualifiers);
    // Set queries execute through their SQL just like plain derived queries.
    // Keep the optional plain plan only for source-column schema inference.
    Select innerSelect = query instanceof Select select ? select : null;
    String tableName = innerSelect == null ? null : innerSelect.table();
    String alias = null;
    if (aliasNode != null && aliasNode.getName() != null && !aliasNode.getName().isBlank()) {
      alias = aliasNode.getName();
    } else if (innerSelect != null && innerSelect.tableAlias() != null && !innerSelect.tableAlias().isBlank()) {
      alias = innerSelect.tableAlias();
    } else {
      alias = tableName;
    }
    Map<String, String> mapping = buildColumnMapping(innerSelect);
    if (!columnAliases.isEmpty()) {
      mapping = Map.of();
    }
    String subquerySql = body.toString();
    return new FromInfo(null, tableName, alias, mapping, innerSelect, subquerySql, null, null, null, lateral, null,
        columnAliases, List.of());
  }

  private static FromInfo parseTableFunction(TableFunction tableFunction, boolean lateral) {
    Function function = tableFunction.getFunction();
    if (function == null || function.getName() == null) {
      throw new IllegalArgumentException("Unsupported table function in FROM clause: " + tableFunction);
    }
    Function effectiveFunction = unwrapTableWrapper(function, tableFunction);
    String name = effectiveFunction.getName();
    if (!"unnest".equalsIgnoreCase(name)) {
      throw new IllegalArgumentException("Only UNNEST table functions are supported: " + tableFunction);
    }
    ExpressionList<?> parameters = effectiveFunction.getParameters();
    List<Expression> expressions = parameters == null
        ? List.of()
        : parameters.stream().filter(Expression.class::isInstance).map(Expression.class::cast)
            .collect(Collectors.toUnmodifiableList());
    if (expressions.isEmpty()) {
      throw new IllegalArgumentException("UNNEST requires an array expression: " + tableFunction);
    }
    if (expressions.size() != 1) {
      throw new IllegalArgumentException("UNNEST accepts exactly one argument: " + tableFunction);
    }
    Expression expression = expressions.get(0);
    Alias alias = tableFunction.getAlias();
    String aliasName = alias == null ? null : alias.getName();
    if (aliasName == null || aliasName.isBlank()) {
      throw new IllegalArgumentException("UNNEST must specify a table alias: " + tableFunction);
    }
    List<String> columnAliases = extractAliasColumns(alias);
    boolean withOrdinality = tableFunction.getWithClause() != null
        && "ORDINALITY".equalsIgnoreCase(tableFunction.getWithClause().trim());
    UnnestDefinition unnest = new UnnestDefinition(expression, withOrdinality, columnAliases);
    return new FromInfo(null, null, aliasName, Map.of(), null, null, null, null, unnest, lateral, null, List.of(),
        List.of());
  }

  private static Function unwrapTableWrapper(Function function, TableFunction tableFunction) {
    if (!"table".equalsIgnoreCase(function.getName())) {
      return function;
    }
    ExpressionList<?> parameters = function.getParameters();
    if (parameters == null || parameters.isEmpty()) {
      throw new IllegalArgumentException("TABLE wrapper requires an inner function: " + tableFunction);
    }
    if (parameters.size() != 1) {
      throw new IllegalArgumentException("TABLE wrapper accepts exactly one argument: " + tableFunction);
    }
    Object parameter = parameters.get(0);
    if (!(parameter instanceof Function innerFunction)) {
      throw new IllegalArgumentException("TABLE wrapper must contain a function call: " + tableFunction);
    }
    return innerFunction;
  }

  private static FromInfo parseValuesFromItem(Values values, boolean lateral) {
    List<List<Expression>> rows = valuesRows(values);
    if (rows.isEmpty()) {
      throw SqlExceptions.syntaxFailure("VALUES constructor must specify at least one row: " + values);
    }
    int columnCount = rows.getFirst().size();
    Alias aliasNode = values.getAlias();
    List<String> aliasColumns = extractAliasColumns(aliasNode);
    if (!aliasColumns.isEmpty() && aliasColumns.size() != columnCount) {
      throw SqlExceptions.syntaxFailure("VALUES alias column count " + aliasColumns.size()
          + " does not match constructor column count " + columnCount + ": " + values);
    }
    List<String> columnNames;
    if (!aliasColumns.isEmpty()) {
      columnNames = aliasColumns;
    } else {
      List<String> generated = new ArrayList<>(columnCount);
      for (int i = 0; i < columnCount; i++) {
        generated.add("column" + (i + 1));
      }
      columnNames = List.copyOf(generated);
    }
    Map<String, String> mapping = new LinkedHashMap<>();
    for (String columnName : columnNames) {
      mapping.put(columnName, columnName);
    }
    String aliasName = aliasNode == null ? null : aliasNode.getName();
    String tableName = (aliasName != null && !aliasName.isBlank()) ? aliasName : "values";
    ValueTableDefinition valueTable = new ValueTableDefinition(rows, columnNames);
    return new FromInfo(null, tableName, aliasName, Map.copyOf(mapping), null, null, null, valueTable, null, lateral,
        null, List.of(), List.of());
  }

  /**
   * Extracts the rows of a VALUES table value constructor. When the outer
   * expression list is parenthesized, as in {@code VALUES (1, 2)}, it is a single
   * explicit row value constructor. Otherwise each comma-separated item is one
   * table row value expression (7.3 GR 2): a parenthesized row such as
   * {@code (1, 2)} or a {@code ROW(1, 2)} row constructor, or a bare value such
   * as {@code 1} that forms a degree-1 row (7.1 SR 1). All rows must have the
   * same nonzero degree (7.3 SR 1).
   *
   * @param values
   *          parsed VALUES constructor
   * @return rows in source order, each holding its field expressions
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a row is empty or row degrees differ,
   *           or SQLState 0A000 when a row contains a nested row field, which
   *           requires unsupported row-typed columns (feature T051)
   */
  static List<List<Expression>> valuesRows(Values values) {
    ExpressionList<?> expressions = values.getExpressions();
    if (expressions == null || expressions.isEmpty()) {
      return List.of();
    }
    List<List<Expression>> rows = new ArrayList<>();
    if (expressions instanceof ParenthesedExpressionList<?>) {
      rows.add(valuesRowFields(expressions));
    } else {
      for (Object item : expressions) {
        rows.add(valuesRowFields(valuesItemFields(item)));
      }
    }
    int degree = rows.getFirst().size();
    for (List<Expression> row : rows) {
      if (row.isEmpty()) {
        throw SqlExceptions.syntaxFailure("VALUES row cannot be empty: " + values);
      }
      if (row.size() != degree) {
        throw SqlExceptions.syntaxFailure("VALUES rows must all have column count " + degree + ": " + values);
      }
    }
    return rows;
  }

  /**
   * Returns the field expressions of one item in a non-parenthesized VALUES list:
   * the elements of a parenthesized row such as {@code (1, 2)}, the parameters of
   * an explicit {@code ROW(...)} constructor (7.1 Format), or the item itself
   * when it is a bare scalar (7.1 SR 1). JSqlParser reports the single argument
   * of {@code ROW((1, 2))} as a parenthesized parameter list of two items; that
   * parameter list is itself the single (row-valued) field. Unlike
   * {@link RowPredicates#fields(Expression)}, a single-element parenthesized item
   * such as {@code (1)} stays a one-field row here.
   *
   * @param item
   *          one comma-separated item of the VALUES expression list
   * @return field expressions of the item's row
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a ROW(...) constructor has no fields
   */
  private static Iterable<?> valuesItemFields(Object item) {
    if (item instanceof ExpressionList<?> list) {
      return list;
    }
    if (item instanceof Function function && "ROW".equalsIgnoreCase(function.getName())) {
      ExpressionList<?> parameters = rowFunctionParameters(function);
      if (parameters instanceof ParenthesedExpressionList<?> && parameters.size() > 1) {
        return Collections.singletonList(parameters);
      }
      return parameters;
    }
    return Collections.singletonList(item);
  }

  /**
   * Returns the parameters of a ROW(...) row constructor, rejecting an empty
   * element list per 7.1 Format.
   *
   * @param function
   *          JSqlParser function named ROW
   * @return non-empty row field expressions
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the ROW constructor has no fields
   */
  private static ExpressionList<?> rowFunctionParameters(Function function) {
    ExpressionList<?> parameters = function.getParameters();
    if (parameters == null || parameters.isEmpty()) {
      throw SqlExceptions.syntaxFailure("ROW constructor requires at least one field: " + function);
    }
    return parameters;
  }

  /**
   * Collects the field expressions of one VALUES row, rejecting nested row value
   * constructors because row-typed columns (feature T051) are unsupported and
   * must not be silently exposed as SQL ARRAY values.
   *
   * @param items
   *          expressions contained in the row constructor
   * @return field expressions in order
   * @throws IllegalArgumentException
   *           carrying SQLState 0A000 if a field is a row value constructor, or
   *           SQLState 42000 if a ROW field constructor has no fields
   */
  private static List<Expression> valuesRowFields(Iterable<?> items) {
    List<Expression> fields = new ArrayList<>();
    for (Object item : items) {
      if (item instanceof Expression expr) {
        if (expr instanceof Function function && "ROW".equalsIgnoreCase(function.getName())) {
          rowFunctionParameters(function);
        }
        if (RowPredicates.fields(expr) != null) {
          throw SqlExceptions.unsupportedFeature("Row-typed VALUES columns are not supported (feature T051): " + expr);
        }
        fields.add(expr);
      }
    }
    return List.copyOf(fields);
  }

  private static FromInfo applyAlias(FromInfo info, Alias aliasNode) {
    if (info == null || aliasNode == null) {
      return info;
    }
    String aliasName = aliasNode.getName();
    if (aliasName != null) {
      aliasName = aliasName.trim();
      if (aliasName.isEmpty()) {
        aliasName = null;
      }
    }
    Map<String, String> mapping = info.columnMapping() == null ? Map.of() : info.columnMapping();
    ValueTableDefinition valueTable = info.valueTable();
    List<String> aliasColumns = extractAliasColumns(aliasNode);
    validateDerivedColumnAliases(aliasColumns);
    if (!aliasColumns.isEmpty()) {
      if (valueTable != null) {
        if (valueTable.columnNames().size() != aliasColumns.size()) {
          throw SqlExceptions.syntaxFailure("VALUES alias column count " + aliasColumns.size()
              + " does not match constructor column count " + valueTable.columnNames().size());
        }
        valueTable = new ValueTableDefinition(valueTable.rows(), aliasColumns);
        Map<String, String> aliasMapping = new LinkedHashMap<>();
        for (String columnName : aliasColumns) {
          aliasMapping.put(columnName, columnName);
        }
        mapping = Map.copyOf(aliasMapping);
      } else if (info.subquerySql() != null || info.commonTableExpression() != null) {
        // Bind output names after wildcard expansion, against JDBC ordinals.
        mapping = Map.of();
      } else if (info.innerSelect() != null && info.innerSelect().columnNames() != null
          && !info.innerSelect().columnNames().isEmpty()) {
        List<String> physical = info.innerSelect().columnNames();
        if (physical.size() != aliasColumns.size()) {
          throw new IllegalArgumentException("Alias column count does not match derived table projection");
        }
        Map<String, String> aliasMapping = new LinkedHashMap<>();
        for (int i = 0; i < aliasColumns.size(); i++) {
          String aliasColumn = aliasColumns.get(i);
          String physicalColumn = physical.get(i);
          if (physicalColumn == null || physicalColumn.isBlank()) {
            physicalColumn = aliasColumn;
          }
          aliasMapping.put(aliasColumn, physicalColumn);
        }
        mapping = Map.copyOf(aliasMapping);
      } else {
        Map<String, String> aliasMapping = new LinkedHashMap<>();
        for (String columnName : aliasColumns) {
          aliasMapping.put(columnName, columnName);
        }
        mapping = Map.copyOf(aliasMapping);
      }
    }

    String tableName = info.tableName();
    String tableAlias = aliasName != null ? aliasName : info.tableAlias();
    return new FromInfo(info.schemaName(), tableName, tableAlias, mapping, info.innerSelect(), info.subquerySql(),
        info.commonTableExpression(), valueTable, info.unnest(), info.lateral(), info.tableSample(),
        !aliasColumns.isEmpty() ? aliasColumns : info.columnAliases(), info.joinGroup());
  }

  /**
   * Rejects duplicate derived column aliases before executing their inputs.
   *
   * @param aliases
   *          column aliases in output order
   * @throws IllegalArgumentException
   *           with a syntax error cause if names collide during lookup or Avro
   *           field creation
   */
  private static void validateDerivedColumnAliases(List<String> aliases) {
    Set<String> aliasNames = new LinkedHashSet<>();
    Set<String> fieldAliases = new LinkedHashSet<>();
    for (String alias : aliases) {
      Identifier identifier = Identifier.of(alias);
      if (!aliasNames.add(identifier.normalized()) || !fieldAliases.add(identifier.text())) {
        String message = "Duplicate column alias in table alias list: " + alias;
        throw new IllegalArgumentException(message, new SQLSyntaxErrorException(message, "42000"));
      }
    }
  }

  /**
   * Extracts the column names of a table alias list, preserving order and
   * dropping blank entries.
   *
   * @param alias
   *          table alias whose column names are needed, or null
   * @return column alias names, empty when the alias lists none
   */
  static List<String> extractAliasColumns(Alias alias) {
    if (alias == null || alias.getAliasColumns() == null || alias.getAliasColumns().isEmpty()) {
      return List.of();
    }
    List<String> columns = new ArrayList<>(alias.getAliasColumns().size());
    for (Alias.AliasColumn column : alias.getAliasColumns()) {
      if (column == null) {
        continue;
      }
      String name = column.name;
      if (name == null) {
        continue;
      }
      String trimmed = name.trim();
      if (!trimmed.isEmpty()) {
        columns.add(trimmed);
      }
    }
    return List.copyOf(columns);
  }

  private static Map<String, String> buildColumnMapping(Select select) {
    if (select == null) {
      return Map.of();
    }
    List<String> labels = select.labels();
    List<String> physical = select.columnNames();
    if (labels == null || physical == null || labels.isEmpty()) {
      return Map.of();
    }
    Map<String, String> mapping = new HashMap<>();
    int count = Math.min(labels.size(), physical.size());
    for (int i = 0; i < count; i++) {
      String label = labels.get(i);
      String phys = physical.get(i);
      if (label != null) {
        String mapped = phys == null || phys.isBlank() ? label : phys;
        mapping.put(label, mapped);
      }
    }
    return Map.copyOf(mapping);
  }

  /**
   * Parses the SELECT list, resolving aliases and determining physical column
   * names.
   */
  private static Projection parseProjectionList(List<SelectItem<?>> selectItems, FromInfo fromInfo,
      List<TableReference> tableRefs, boolean allowQualifiedWildcards) {
    List<String> labels = new ArrayList<>();
    List<String> physicalCols = new ArrayList<>();
    List<Expression> expressions = new ArrayList<>();
    List<QualifiedWildcard> qualifiedWildcards = new ArrayList<>();
    List<Integer> expressionOrder = new ArrayList<>();

    boolean selectAll = false;
    int selectIndex = 0;
    List<QualifiedWildcard> starWildcards = new ArrayList<>();
    for (SelectItem<?> item : selectItems) {
      String text = item.toString().trim();
      Expression expr = item.getExpression();

      if (expr instanceof AllTableColumns tableColumns) {
        String qualifier = wildcardQualifierTokens(item);
        if (qualifier == null) {
          qualifier = resolveQualifiedWildcardQualifier(tableColumns, text);
        }
        SourcePosition position = extractSourcePosition(item);
        qualifiedWildcards
            .add(new QualifiedWildcard(stripCompositeIdentifierQuotes(qualifier), position, selectIndex, qualifier));
        selectIndex++;
        if (!allowQualifiedWildcards) {
          throw new IllegalArgumentException("Qualified * (table.*) not supported yet: " + text);
        }
        continue;
      }
      if (expr instanceof AllColumns) {
        String qualifier = singleInputQualifier(tableRefs);
        if (qualifier == null) {
          selectAll = true;
          break;
        }
        // A * mixed with other items expands with the input's columns at
        // preparation, keeping its position in the select list.
        starWildcards.add(new QualifiedWildcard(qualifier, extractSourcePosition(item), selectIndex, qualifier, true));
        selectIndex++;
        continue;
      }

      if (tableRefs.size() == 1) {
        stripQualifier(expr, qualifiers(tableRefs));
      }

      final Alias aliasObj = item.getAlias();
      final String alias = aliasObj == null ? null : aliasObj.getName();

      String label;
      String underlying = null;

      if (expr instanceof Column col) {
        underlying = col.getColumnName();
        String mapped = fromInfo.columnMapping().get(underlying);
        if (mapped != null && fromInfo.subquerySql() == null && fromInfo.commonTableExpression() == null) {
          underlying = mapped;
        }
        if (alias != null && !alias.isEmpty()) {
          label = alias;
        } else {
          label = col.getColumnName();
        }
      } else {
        if (alias != null && !alias.isEmpty()) {
          label = alias;
        } else {
          label = expr.toString();
        }
        underlying = label;
      }

      labels.add(label);
      physicalCols.add(underlying);
      expressions.add(expr);
      expressionOrder.add(selectIndex);
      selectIndex++;
    }

    if (selectAll || (starWildcards.size() == 1 && labels.isEmpty() && qualifiedWildcards.isEmpty())) {
      // A lone * expands from the input schema at execution time, when the
      // full record width is known.
      selectAll = true;
      labels = List.of();
      physicalCols = List.of();
      expressions = List.of();
      expressionOrder = List.of();
    } else {
      qualifiedWildcards.addAll(starWildcards);
    }

    return new Projection(labels, physicalCols, expressions, List.copyOf(expressionOrder),
        List.copyOf(qualifiedWildcards), selectAll);
  }

  /**
   * Resolves the qualifier an unqualified {@code *} expands against when the
   * query reads a single input.
   *
   * @param tableRefs
   *          table references participating in the query
   * @return the single input's alias or table name, or {@code null} when the
   *         query has several inputs or the input has no usable name
   */
  private static String singleInputQualifier(List<TableReference> tableRefs) {
    if (tableRefs == null || tableRefs.size() != 1) {
      return null;
    }
    TableReference reference = tableRefs.getFirst();
    if (!reference.joinGroup().isEmpty()) {
      return null;
    }
    return reference.tableAlias() != null ? reference.tableAlias() : reference.tableName();
  }

  /**
   * Describes a column produced when expanding a qualified wildcard projection.
   *
   * @param label
   *          column label that should appear in the result set metadata
   * @param physicalName
   *          canonical physical column name used when accessing the underlying
   *          schema
   */
  public record QualifiedExpansionColumn(String label, String physicalName) {

    /**
     * Create a new expansion column definition.
     *
     * @param label
     *          column label that should appear in the result set metadata
     * @param physicalName
     *          canonical physical column name used when accessing the underlying
     *          schema
     */
    public QualifiedExpansionColumn {
      if (physicalName == null || physicalName.isBlank()) {
        throw new IllegalArgumentException("physicalName must not be null or blank");
      }
      if (label == null || label.isBlank()) {
        label = physicalName;
      }
    }
  }

  /**
   * Expand any qualified wildcard entries ({@code table.*}) into explicit column
   * projections using the supplied qualifier mapping.
   *
   * @param select
   *          the parsed select statement that may contain qualified wildcards
   * @param qualifierColumns
   *          mapping from qualifier to the ordered column definitions exposed by
   *          that qualifier
   * @return a {@link Select} instance where each qualified wildcard has been
   *         replaced with concrete column projections and ordering references
   *         resolved against the complete output; an unqualified {@code *} over
   *         duplicate output names instead reverts the select to execution-time
   *         wildcard expansion, dropping the other select items (#605, #609)
   * @throws IllegalArgumentException
   *           if a wildcard qualifier is unknown or an ordering label is
   *           ambiguous
   */
  public static Select expandQualifiedWildcards(Select select,
      Map<String, List<QualifiedExpansionColumn>> qualifierColumns) {
    if (select == null || select.qualifiedWildcards().isEmpty()) {
      return select;
    }
    if (qualifierColumns == null || qualifierColumns.isEmpty()) {
      throw new IllegalArgumentException("Qualified wildcard expansion requires available column metadata");
    }

    Map<String, List<QualifiedExpansionColumn>> normalized = normaliseQualifierColumns(qualifierColumns);
    List<OrderedSelectItem> ordered = new ArrayList<>();

    List<String> labels = select.labels();
    List<String> columnNames = select.columnNames();
    List<Expression> expressions = select.expressions();
    List<Integer> expressionOrder = select.expressionOrder();

    for (int i = 0; i < expressions.size(); i++) {
      Expression expression = expressions.get(i);
      int orderIndex = (expressionOrder != null && i < expressionOrder.size()) ? expressionOrder.get(i) : i;
      String label = (labels != null && i < labels.size()) ? labels.get(i) : null;
      String physical = (columnNames != null && i < columnNames.size()) ? columnNames.get(i) : null;
      ordered.add(new OrderedSelectItem(orderIndex, 0, label, physical, expression));
    }

    int fallbackIndex = expressions.size();
    boolean multipleTables = select.hasMultipleTables();
    for (QualifiedWildcard wildcard : select.qualifiedWildcards()) {
      String expressionQualifier = canonicalQualifier(wildcard.qualifierIdentifier(), select.tableReferences());
      String qualifier = stripCompositeIdentifierQuotes(expressionQualifier);
      List<QualifiedExpansionColumn> columns = resolveQualifierColumns(qualifier, normalized);
      if (columns == null || columns.isEmpty()) {
        throw new IllegalArgumentException("Qualified wildcard references unknown qualifier: " + qualifier);
      }
      boolean duplicateLabels = hasDuplicateLabels(columns);
      if (wildcard.unqualifiedStar() && duplicateLabels) {
        // An unqualified * over duplicate output names cannot expand without
        // making every reference to them ambiguous (#605). Keep the
        // execution-time wildcard expansion, which drops the other select
        // items (#609), rather than failing a previously working query.
        return asSelectAll(select);
      }
      int orderIndex = wildcard.selectListIndex() >= 0 ? wildcard.selectListIndex() : fallbackIndex;
      if (wildcard.selectListIndex() < 0) {
        fallbackIndex++;
      }
      int subIndex = 0;
      for (QualifiedExpansionColumn columnInfo : columns) {
        String label = columnInfo.label();
        String physicalName = columnInfo.physicalName();
        Column column = new Column();
        // Labels can be arbitrary expression text; keep them intact instead of
        // letting the parser treat embedded dots as multipart name separators.
        column.setName(label, false);
        // A single input needs no qualifier: unqualified references bind like
        // explicit select items, so a wildcard column and an explicit
        // reference to the same column are the same ordering expression.
        // Duplicate labels keep the qualifier so their references stay
        // rejected (#605).
        if ((multipleTables || duplicateLabels) && qualifier != null && !qualifier.isBlank()) {
          Table table = new Table();
          table.setName(expressionQualifier, false);
          column.setTable(table);
        }
        ordered.add(new OrderedSelectItem(orderIndex, subIndex, label, physicalName, column));
        subIndex++;
      }
    }

    ordered.sort(Comparator.comparingInt(OrderedSelectItem::order).thenComparingInt(OrderedSelectItem::subOrder));

    List<String> newLabels = new ArrayList<>(ordered.size());
    List<String> newPhysical = new ArrayList<>(ordered.size());
    List<Expression> newExpressions = new ArrayList<>(ordered.size());
    List<Integer> newExpressionOrder = new ArrayList<>(ordered.size());

    for (int i = 0; i < ordered.size(); i++) {
      OrderedSelectItem item = ordered.get(i);
      newLabels.add(item.label());
      newPhysical.add(item.physical());
      newExpressions.add(item.expression());
      newExpressionOrder.add(i);
    }

    List<String> labelCopy = List.copyOf(newLabels);
    List<String> physicalCopy = Collections.unmodifiableList(new ArrayList<>(newPhysical));
    List<Expression> expressionCopy = List.copyOf(newExpressions);
    List<Integer> orderCopy = List.copyOf(newExpressionOrder);

    return new Select(labelCopy, physicalCopy, select.table(), select.tableAlias(), select.where(), select.limit(),
        select.limitCap(), select.offset(), select.fetchPercent(), select.fetchWithTies(),
        select.hasMultipleTables()
            ? select.orderBy()
            : resolveOrderKeys(select.orderBy(), labelCopy, expressionCopy, null),
        select.distinct(), select.innerDistinct(), select.innerDistinctColumns(), expressionCopy, orderCopy, List.of(),
        select.groupByExpressions(), select.groupingSets(), select.having(), select.preLimit(), select.preOffset(),
        select.hasMultipleTables()
            ? select.preOrderBy()
            : resolveOrderKeys(select.preOrderBy(), labelCopy, expressionCopy, null),
        select.tableReferences(), select.commonTableExpressions());
  }

  /**
   * Reports whether expanded wildcard columns repeat an output label.
   *
   * @param columns
   *          the wildcard's ordered column definitions
   * @return true when two columns share a lookup key
   */
  private static boolean hasDuplicateLabels(List<QualifiedExpansionColumn> columns) {
    Set<String> seen = new LinkedHashSet<>();
    for (QualifiedExpansionColumn column : columns) {
      if (!seen.add(Identifier.lookupKey(column.label()))) {
        return true;
      }
    }
    return false;
  }

  /**
   * Reverts a select to the wildcard-only projection shape whose columns expand
   * from the input at execution time.
   *
   * @param select
   *          the select to revert
   * @return the select without explicit projection items or pending wildcards
   */
  private static Select asSelectAll(Select select) {
    return new Select(List.of(), List.of(), select.table(), select.tableAlias(), select.where(), select.limit(),
        select.limitCap(), select.offset(), select.fetchPercent(), select.fetchWithTies(), select.orderBy(),
        select.distinct(), select.innerDistinct(), select.innerDistinctColumns(), List.of(), List.of(), List.of(),
        select.groupByExpressions(), select.groupingSets(), select.having(), select.preLimit(), select.preOffset(),
        select.preOrderBy(), select.tableReferences(), select.commonTableExpressions());
  }

  private static Map<String, List<QualifiedExpansionColumn>> normaliseQualifierColumns(
      Map<String, List<QualifiedExpansionColumn>> qualifierColumns) {
    Map<String, List<QualifiedExpansionColumn>> normalized = new LinkedHashMap<>();
    for (Map.Entry<String, List<QualifiedExpansionColumn>> entry : qualifierColumns.entrySet()) {
      String key = entry.getKey();
      List<QualifiedExpansionColumn> value = entry.getValue();
      if (key == null || value == null || value.isEmpty()) {
        continue;
      }
      List<QualifiedExpansionColumn> copy = List.copyOf(value);
      String normalizedKey = Identifier.lookupKey(key);
      if (normalizedKey != null) {
        normalized.putIfAbsent(normalizedKey, copy);
      }
    }
    return normalized;
  }

  private static List<QualifiedExpansionColumn> resolveQualifierColumns(String qualifier,
      Map<String, List<QualifiedExpansionColumn>> normalized) {
    if (qualifier == null) {
      return normalized.get(null);
    }
    String normalizedKey = Identifier.lookupKey(qualifier);
    if (normalizedKey == null) {
      return List.of();
    }
    return normalized.getOrDefault(normalizedKey, List.of());
  }

  private record OrderedSelectItem(int order, int subOrder, String label, String physical, Expression expression) {
  }

  /**
   * Reads the original wildcard qualifier before the parser reformats quoted
   * names containing dots as multipart names.
   *
   * @param item
   *          wildcard projection with optional parser tokens
   * @return original qualifier, or null when tokens are unavailable
   */
  static String wildcardQualifierTokens(SelectItem<?> item) {
    Node node = item.getASTNode();
    if (node == null) {
      return null;
    }
    StringBuilder qualifier = new StringBuilder();
    for (Token token = node.jjtGetFirstToken(); token != null; token = token.next) {
      if ("*".equals(token.image)) {
        int length = qualifier.length();
        return length > 0 && qualifier.charAt(length - 1) == '.' ? qualifier.substring(0, length - 1) : null;
      }
      qualifier.append(token.image);
      if (token == node.jjtGetLastToken()) {
        break;
      }
    }
    return null;
  }

  private static String resolveQualifiedWildcardQualifier(AllTableColumns tableColumns, String originalText) {
    if (tableColumns == null) {
      throw new IllegalArgumentException("Qualified wildcard is missing table reference: " + originalText);
    }
    Table table = tableColumns.getTable();
    if (table != null) {
      Alias alias = table.getAlias();
      if (alias != null && alias.getName() != null && !alias.getName().isBlank()) {
        return alias.getName();
      }
      String fqn = table.getFullyQualifiedName();
      if (fqn != null && !fqn.isBlank()) {
        return fqn;
      }
      String name = table.getName();
      if (name != null && !name.isBlank()) {
        return name;
      }
    }
    String text = tableColumns.toString();
    if (text != null) {
      String trimmed = text.trim();
      if (trimmed.endsWith(".*")) {
        String qualifier = trimmed.substring(0, trimmed.length() - 2).trim();
        if (!qualifier.isEmpty()) {
          return qualifier;
        }
      }
      if (!trimmed.isEmpty() && !".*".equals(trimmed)) {
        return trimmed;
      }
    }
    throw new IllegalArgumentException("Qualified wildcard is missing a qualifier: " + originalText);
  }

  /**
   * Decodes delimited qualifier components, including escaped delimiters.
   *
   * @param identifier
   *          qualifier with optional identifier quotes
   * @return qualifier text with each component decoded, or null for null input
   */
  private static String stripCompositeIdentifierQuotes(String identifier) {
    if (identifier == null) {
      return null;
    }
    String trimmed = identifier.trim();
    if (trimmed.isEmpty()) {
      return trimmed;
    }
    StringBuilder result = new StringBuilder();
    StringBuilder segment = new StringBuilder();
    boolean inDoubleQuote = false;
    boolean inBacktick = false;
    boolean inBracket = false;
    for (int i = 0; i < trimmed.length(); i++) {
      char ch = trimmed.charAt(i);
      if (ch == '"' && !inBacktick && !inBracket) {
        inDoubleQuote = !inDoubleQuote;
        segment.append(ch);
        continue;
      }
      if (ch == '`' && !inDoubleQuote && !inBracket) {
        inBacktick = !inBacktick;
        segment.append(ch);
        continue;
      }
      if (ch == '[' && !inDoubleQuote && !inBacktick && !inBracket) {
        inBracket = true;
        segment.append(ch);
        continue;
      }
      if (ch == ']' && inBracket) {
        inBracket = false;
        segment.append(ch);
        continue;
      }
      if (ch == '.' && !inDoubleQuote && !inBacktick && !inBracket) {
        appendIdentifierSegment(result, segment);
        result.append('.');
        segment.setLength(0);
      } else {
        segment.append(ch);
      }
    }
    appendIdentifierSegment(result, segment);
    return result.toString();
  }

  /**
   * Appends the decoded text of a nonempty qualifier component.
   *
   * @param target
   *          destination for decoded qualifier text
   * @param segment
   *          component with optional identifier quotes
   */
  private static void appendIdentifierSegment(StringBuilder target, StringBuilder segment) {
    String part = segment.toString().trim();
    if (part.isEmpty()) {
      return;
    }
    target.append(Identifier.of(part).text());
  }

  private static SourcePosition extractSourcePosition(SelectItem<?> item) {
    if (item == null) {
      return null;
    }
    Node node = item.getASTNode();
    if (node != null) {
      Token token = node.jjtGetFirstToken();
      if (token != null) {
        int line = token.beginLine;
        int column = token.beginColumn;
        if (line > 0 && column > 0) {
          return new SourcePosition(line, column);
        }
      }
    }
    return null;
  }

  private static Expression combineExpressions(Expression left, Expression right) {
    if (left == null) {
      return right;
    }
    if (right == null) {
      return left;
    }
    return new AndExpression(left, right);
  }

  private static int computeOffset(PlainSelect ps) {
    return extractOffset(ps.getOffset());
  }

  /**
   * Compute the {@link OrderKey}s (ORDER BY columns and sort directions) for a
   * parsed {@link PlainSelect} statement.
   *
   * <p>
   * This method normalizes and resolves ORDER BY expressions to their
   * corresponding SELECT expressions within the current query scope. Column
   * aliases resolve to input fields, while derived tables and CTEs expose their
   * materialized output names, not their inner source names. For example, in a
   * query like:
   * </p>
   *
   * <pre>{@code
   * SELECT mpg AS miles_per_gallon, model
   * FROM mtcars
   * ORDER BY miles_per_gallon DESC
   * }</pre>
   *
   * <p>
   * The ORDER BY alias {@code miles_per_gallon} resolves to the selected
   * expression {@code mpg}, an input column in this query's scope. Downstream
   * components use that expression to obtain each row's sort value.
   * </p>
   *
   * <p>
   * For {@code SELECT d.k, COUNT(*) FROM (SELECT n AS k FROM o) d
   * GROUP BY d.k ORDER BY d.k}, the ordering key remains {@code k}, matching the
   * outer grouping expression rather than the inner source column {@code n}.
   * </p>
   *
   * <p>
   * The method also strips table qualifiers (e.g. {@code t.col -> col}) from bare
   * single-table ordering columns. Qualifiers inside expressions retain their
   * input meaning when output aliases collide with input names. Join label
   * comparisons are deferred until the input schema can bind qualified and
   * unqualified columns to their fields.
   * </p>
   *
   * @param ps
   *          the {@link PlainSelect} representing the parsed SQL statement
   * @param labels
   *          the projection labels (aliases or column names as exposed in the
   *          SELECT list)
   * @param expressions
   *          projection expressions aligned with the labels, excluding wildcards
   * @param tableRefs
   *          table references participating in the query (used to normalize
   *          qualifiers)
   * @return a list of {@link OrderKey} objects representing the resolved ORDER BY
   *         keys; an empty list if the query has no ORDER BY clause
   * @throws IllegalArgumentException
   *           if a referenced output label is ambiguous, with SQLState 42702, or
   *           an ordinal is invalid, with SQLState 42000
   */
  private static List<OrderKey> computeOrderKeys(PlainSelect ps, List<String> labels, List<Expression> expressions,
      List<TableReference> tableRefs) {
    List<OrderKey> orderKeys = new ArrayList<>();
    List<OrderByElement> ob = ps.getOrderByElements();
    if (ob != null) {
      for (OrderByElement element : ob) {
        Expression expression = element.getExpression();
        // 7.13 SR 28 d) validates the key as written; retain a copy of the
        // original Column before qualifier stripping mutates it in place.
        Expression source = expression instanceof Column reference ? copyColumn(reference) : expression;
        if (tableRefs.size() == 1 && expression instanceof Column) {
          stripQualifier(expression, qualifiers(tableRefs));
        }
        String column;
        String qualifier = null;
        Expression evaluation = expression;
        if (expression instanceof Column reference) {
          column = reference.getColumnName();
          qualifier = extractQualifier(reference);
          evaluation = null;
        } else if (expression instanceof StringValue value) {
          column = LiteralConverter.decodeStringLiteral(value);
        } else {
          column = expression.toString();
          if (expression instanceof LongValue) {
            evaluation = null;
          }
        }
        boolean asc = !element.isAscDescPresent() || element.isAsc();
        orderKeys.add(new OrderKey(column, asc, qualifier, element.getNullOrdering(), evaluation, -1, source));
      }
    }
    boolean pendingWildcards = ps.getSelectItems().stream().anyMatch(
        item -> item.getExpression() instanceof AllColumns || item.getExpression() instanceof AllTableColumns);
    boolean join = tableRefs.size() > 1 || tableRefs.stream().anyMatch(ref -> !ref.joinGroup().isEmpty());
    return pendingWildcards || join ? List.copyOf(orderKeys) : resolveOrderKeys(orderKeys, labels, expressions, null);
  }

  /**
   * Binds ordering aliases after the complete projection and input schema are
   * known. Bare names retain output-name precedence; names inside expressions
   * resolve to input columns first, with deterministic SELECT aliases as a
   * fallback.
   *
   * @param select
   *          query with its complete projection
   * @param inputSchema
   *          input schema, or null to resolve only bare output names
   * @param columnBinding
   *          canonical column resolver for joins, or null for a single input
   * @return query with bound ordering keys
   * @throws IllegalArgumentException
   *           if an ordering alias is ambiguous, with SQLState 42702, cannot be
   *           safely expanded, or an ordinal is invalid, with SQLState 42000
   */
  public static Select resolveInputOrdering(Select select, Schema inputSchema,
      java.util.function.Function<Column, String> columnBinding) {
    Set<String> inputs = inputSchema == null ? null : MaterializedNames.lookupIndex(inputSchema).keySet();
    return new Select(select.labels(), select.columnNames(), select.table(), select.tableAlias(), select.where(),
        select.limit(), select.limitCap(), select.offset(), select.fetchPercent(), select.fetchWithTies(),
        resolveOrderKeys(select.orderBy(), select.labels(), select.expressions(), columnBinding, inputs),
        select.distinct(), select.innerDistinct(), select.innerDistinctColumns(), select.expressions(),
        select.expressionOrder(), select.qualifiedWildcards(), select.groupByExpressions(), select.groupingSets(),
        select.having(), select.preLimit(), select.preOffset(),
        resolveOrderKeys(select.preOrderBy(), select.labels(), select.expressions(), columnBinding, inputs),
        select.tableReferences(), select.commonTableExpressions());
  }

  /**
   * Validates the ORDER BY keys of a DISTINCT query against its select list.
   *
   * <p>
   * Per 7.13 SR 28 d) i), a sort key that references a column outside the result
   * table T is rewritten against the select list: only a key whose expression
   * matches a derived column's value expression as a whole is replaced (steps 3
   * to 6), and any column reference to the input table that remains afterwards
   * (step 7) violates 7.13 SR 28 d) 9) B) II) when the query specification
   * declares DISTINCT (7.12 SR 5 and 6 make T's degree the select list
   * cardinality and turn its columns into grouping operands). This check rejects
   * those keys with SQLState 42000. In-range ordinals, output-name keys,
   * whole-key matches against the select list, and unqualified expressions over
   * result columns remain allowed. Column references inside window specifications
   * and correlated references inside nested queries count as remaining
   * references, and per 7.13 SR 28 b a sort key shall not contain a set function
   * specification the select list does not expose. A wildcard select-list item
   * projects its expansion, so keys over the columns a {@code *}, {@code t.*}, or
   * mixed wildcard exposes remain allowed. Unknown columns are left to schema
   * binding, which reports them separately.
   *
   * <p>
   * Keys are validated as written: alias expansion and qualifier stripping are
   * binding mechanics that must not change the references a key makes, so an
   * unqualified name that is not an input column denotes a result column or an
   * unknown column rather than a hidden input reference.
   *
   * @param select
   *          the query whose ORDER BY keys are validated
   * @param inputSchema
   *          visible input schema, or null to skip validation that requires
   *          schema knowledge
   * @param columnBinding
   *          canonical column resolver for joins, or null for a single input
   * @param scopeColumns
   *          resolver returning the normalized names a nested query scope
   *          declares through its FROM inputs, or null when unknown; used to
   *          classify correlated references inside nested queries
   * @throws IllegalArgumentException
   *           if a sort key references an input column that the select list does
   *           not expose, with SQLState 42000
   */
  public static void validateDistinctSortKeys(Select select, Schema inputSchema,
      java.util.function.Function<Column, String> columnBinding,
      java.util.function.Function<net.sf.jsqlparser.statement.select.Select, Set<String>> scopeColumns) {
    if (select == null || !select.distinct() || inputSchema == null) {
      return;
    }
    List<OrderKey> keys = new ArrayList<>(select.orderBy());
    keys.addAll(select.preOrderBy());
    if (keys.isEmpty()) {
      return;
    }
    Set<String> inputs = MaterializedNames.lookupIndex(inputSchema).keySet();
    // A lone * or a * mixed with other select-list items exposes every input
    // column; a qualified t.* exposes only its own table's columns.
    boolean wildcardProjectsAllInputs = select.expressions().isEmpty() && select.qualifiedWildcards().isEmpty();
    Set<String> wildcardQualifiers = new LinkedHashSet<>();
    for (QualifiedWildcard wildcard : select.qualifiedWildcards()) {
      if (wildcard.unqualifiedStar()) {
        wildcardProjectsAllInputs = true;
      } else {
        String qualifier = orderingIdentifier(wildcard.qualifier());
        if (qualifier != null) {
          wildcardQualifiers.add(qualifier);
        }
      }
    }
    Set<String> outerQualifiers = new LinkedHashSet<>();
    for (TableReference reference : select.tableReferences()) {
      addNormalizedQualifier(outerQualifiers, reference.tableName());
      addNormalizedQualifier(outerQualifiers, reference.tableAlias());
    }
    Set<String> violations = new LinkedHashSet<>();
    for (OrderKey key : keys) {
      String violation = distinctSortKeyViolation(key, select.expressions(), inputs, columnBinding,
          wildcardProjectsAllInputs, wildcardQualifiers, outerQualifiers, scopeColumns);
      if (violation != null) {
        violations.add(violation);
      }
    }
    if (!violations.isEmpty()) {
      throw SqlExceptions.syntaxFailure(distinctSortKeyMessage(violations));
    }
  }

  /**
   * Adds one normalized table qualifier to a set, ignoring blank names.
   *
   * @param into
   *          the set receiving the qualifier
   * @param qualifier
   *          the raw table name or alias, may be null
   */
  private static void addNormalizedQualifier(Set<String> into, String qualifier) {
    String normalized = orderingIdentifier(qualifier);
    if (normalized != null && !normalized.isEmpty()) {
      into.add(normalized);
    }
  }

  /**
   * Binds ordering labels and positions after the complete output is known.
   * Repeated labels are usable when they denote the same expression. Labels
   * declared in both quoting forms, such as {@code c} and {@code "c"}, name the
   * same output under lowercase folding and are ambiguous when they denote
   * different expressions. Exact aliases take precedence over quoted lowercase
   * fallback aliases; ambiguity is checked against the alias that resolves the
   * reference.
   *
   * @param keys
   *          the original ordering references
   * @param labels
   *          output labels, including expanded wildcard columns
   * @param expressions
   *          expressions aligned with the output labels
   * @param columnBinding
   *          canonical column resolver for joins, or null for a single input
   * @return ordering keys bound to the selected expressions
   * @throws IllegalArgumentException
   *           if a label is ambiguous, with SQLState 42702, or a position is
   *           invalid, with SQLState 42000
   */
  private static List<OrderKey> resolveOrderKeys(List<OrderKey> keys, List<String> labels, List<Expression> expressions,
      java.util.function.Function<Column, String> columnBinding) {
    return resolveOrderKeys(keys, labels, expressions, columnBinding, null);
  }

  /**
   * Binds bare output names and optionally expands fallback aliases in
   * expressions.
   *
   * @param keys
   *          original ordering keys
   * @param labels
   *          complete output labels
   * @param expressions
   *          selected expressions aligned with labels
   * @param columnBinding
   *          canonical column resolver, or null for a single input
   * @param inputs
   *          normalized input names, or null to defer expression aliases
   * @return ordering keys preserving input precedence inside expressions
   * @throws IllegalArgumentException
   *           if an alias is ambiguous, with SQLState 42702, or unsafe to expand
   *           or a position is invalid, with SQLState 42000
   */
  private static List<OrderKey> resolveOrderKeys(List<OrderKey> keys, List<String> labels, List<Expression> expressions,
      java.util.function.Function<Column, String> columnBinding, Set<String> inputs) {
    if (keys.isEmpty()) {
      return List.of();
    }
    Map<String, Expression> aliases = new HashMap<>();
    Map<String, Integer> projectionIndexes = new HashMap<>();
    Set<String> ambiguous = new LinkedHashSet<>();
    for (int i = 0; i < Math.min(labels.size(), expressions.size()); i++) {
      String label = Identifier.lookupKey(labels.get(i));
      Expression selected = expressions.get(i);
      Expression previous = aliases.putIfAbsent(label, selected);
      projectionIndexes.putIfAbsent(label, i);
      if (previous != null && !sameOrderingExpression(previous, selected, columnBinding)) {
        ambiguous.add(label);
      }
      // Labels declared in both quoting forms, such as x and "x", name the same
      // output under lowercase folding and are ambiguous when they differ.
      String alternative = label == null ? null : ColumnMappingUtil.alternativeColumnKey(label);
      Expression equivalent = alternative == null ? null : aliases.get(alternative);
      if (equivalent != null && !sameOrderingExpression(equivalent, selected, columnBinding)) {
        ambiguous.add(label);
        ambiguous.add(alternative);
      }
    }
    List<OrderKey> resolved = new ArrayList<>(keys.size());
    for (OrderKey key : keys) {
      String column = key.column();
      String qualifier = key.qualifier();
      Expression evaluation = key.expression();
      int projectionIndex = key.projectionIndex();
      Expression selected = null;
      if (evaluation == null && qualifier == null && projectionIndex < 0) {
        if (OrderingUtil.isPosition(column)) {
          // With an unknown output width the upper bound is deferred to
          // execution, which validates the literal against the actual width.
          int position = labels.isEmpty()
              ? OrderingUtil.position(column)
              : OrderingUtil.position(column, labels.size());
          if (!labels.isEmpty()) {
            selected = expressions.get(position - 1);
            projectionIndex = position - 1;
          }
        } else {
          String label = orderingAliasLabel(column, aliases, ambiguous);
          selected = aliases.get(label);
          if (selected != null) {
            projectionIndex = projectionIndexes.get(label);
          }
        }
      }
      if (selected instanceof Column reference) {
        column = reference.getColumnName();
        qualifier = extractQualifier(reference);
        if (columnBinding != null) {
          // Retain the bound expression so repeated executions cannot remap its
          // physical name through a different SELECT alias.
          evaluation = reference;
        }
      } else if (selected != null) {
        evaluation = selected;
      }
      if (projectionIndex < 0 && evaluation != null && inputs != null) {
        evaluation = resolveOrderingAliases(evaluation, aliases, ambiguous, inputs);
      }
      resolved.add(
          new OrderKey(column, key.asc(), qualifier, key.nullOrdering(), evaluation, projectionIndex, key.source()));
    }
    return List.copyOf(resolved);
  }

  /**
   * Resolves an output name with exact-match precedence and ambiguity checks.
   *
   * @param name
   *          ordering reference
   * @param aliases
   *          selected expressions by output name
   * @param ambiguous
   *          output names denoting distinct expressions
   * @return normalized alias lookup key
   * @throws IllegalArgumentException
   *           if the matching alias is ambiguous
   */
  private static String orderingAliasLabel(String name, Map<String, Expression> aliases, Set<String> ambiguous) {
    String label = Identifier.lookupKey(name);
    if (!aliases.containsKey(label)) {
      String alternative = ColumnMappingUtil.alternativeColumnKey(label);
      if (alternative != null) {
        label = alternative;
      }
    }
    if (ambiguous.contains(label)) {
      throw SqlExceptions.ambiguousColumn(name);
    }
    return label;
  }

  /**
   * Expands unqualified output aliases only when no input column matches.
   * Rebinding is idempotent because inserted SELECT column references retain
   * their input meaning. Nested queries keep their independent name scopes.
   *
   * @param expression
   *          ordering expression
   * @param aliases
   *          selected expressions by normalized output name
   * @param ambiguous
   *          output names denoting distinct expressions
   * @param inputs
   *          normalized input names, including ambiguous input names
   * @return an independent expression with fallback alias operands expanded
   * @throws IllegalArgumentException
   *           if an alias is ambiguous or cannot be safely expanded
   * @throws IllegalStateException
   *           if generated SQL cannot be parsed, indicating an internal error
   */
  private static Expression resolveOrderingAliases(Expression expression, Map<String, Expression> aliases,
      Set<String> ambiguous, Set<String> inputs) {
    Predicate<String> schemaColumns = MaterializedNames.lookupKeys(inputs);
    Map<Column, Expression> replacements = new java.util.IdentityHashMap<>();
    for (Column column : ColumnsUsed.referencesInScope(expression, schemaColumns)) {
      String input = Identifier.lookupKey(column.getColumnName());
      if (extractQualifier(column) != null || ColumnMappingUtil.containsEquivalentKey(inputs, input)) {
        continue;
      }
      String label = orderingAliasLabel(column.getColumnName(), aliases, ambiguous);
      Expression selected = aliases.get(label);
      if (selected != null) {
        validateOrderingAliasExpansion(column.getColumnName(), selected);
        replacements.put(column, selected);
      }
    }
    if (replacements.isEmpty()) {
      return expression;
    }
    StringBuilder sql = new StringBuilder();
    expression.accept(new ExpressionDeParser(null, sql) {
      @Override
      public <S> StringBuilder visit(Column column, S context) {
        Expression replacement = replacements.get(column);
        return replacement == null ? super.visit(column, context) : sql.append('(').append(replacement).append(')');
      }

      @Override
      public <S> StringBuilder visit(ParenthesedSelect select, S context) {
        return sql.append(select);
      }

      @Override
      public <S> StringBuilder visit(net.sf.jsqlparser.statement.select.Select select, S context) {
        return sql.append(select);
      }
    }, null);
    try {
      return JSqlParserSupport.parseExpression(sql.toString());
    } catch (JSQLParserException e) {
      throw new IllegalStateException("Internal error resolving ORDER BY aliases in "
          + SqlExceptions.describe(expression) + "; generated SQL: " + SqlExceptions.describe(sql.toString()), e);
    }
  }

  /**
   * Rejects alias operands that require a materialized projection value.
   * Re-evaluating volatile functions or subqueries would change their value or
   * execution count, and copied windows would lose their computed state.
   *
   * @param alias
   *          referenced output alias
   * @param selected
   *          expression defining that alias
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unsafe expansion
   */
  private static void validateOrderingAliasExpansion(String alias, Expression selected) {
    selected.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      /** Creates a diagnostic requiring a materialized projection value. */
      private IllegalArgumentException unsupported() {
        return SqlExceptions.syntaxFailure("ORDER BY expression alias '" + alias
            + "' requires its computed projection value (window function, random function, or subquery); "
            + "expose it as an input column through a derived table or CTE");
      }

      @Override
      public <S> Void visit(AnalyticExpression analytic, S context) {
        throw unsupported();
      }

      @Override
      public <S> Void visit(Function function, S context) {
        if (FunctionSupport.isVolatile(function.getName())) {
          throw unsupported();
        }
        return super.visit(function, context);
      }

      @Override
      public <S> Void visit(net.sf.jsqlparser.statement.select.Select select, S context) {
        throw unsupported();
      }

      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        throw unsupported();
      }
    }, null);
  }

  /**
   * Compares bound columns and case-folded SQL expressions while preserving
   * quoted identifiers and string literal contents.
   *
   * @param left
   *          the first projected expression
   * @param right
   *          the second projected expression
   * @param columnBinding
   *          canonical column resolver for joins, or null for a single input
   * @return true when both ordering targets have the same expression
   */
  private static boolean sameOrderingExpression(Expression left, Expression right,
      java.util.function.Function<Column, String> columnBinding) {
    if (left instanceof Column leftColumn && right instanceof Column rightColumn) {
      if (columnBinding != null) {
        return Objects.equals(columnBinding.apply(leftColumn), columnBinding.apply(rightColumn));
      }
      return Objects.equals(orderingIdentifier(leftColumn.getColumnName()),
          orderingIdentifier(rightColumn.getColumnName()))
          && Objects.equals(orderingIdentifier(extractQualifier(leftColumn)),
              orderingIdentifier(extractQualifier(rightColumn)));
    }
    return orderingExpressionText(left).equals(orderingExpressionText(right));
  }

  /**
   * Folds SQL names and keywords while leaving delimited text unchanged.
   *
   * @param expression
   *          the expression to normalize
   * @return parser-rendered SQL with case-insensitive names folded to lowercase
   */
  private static String orderingExpressionText(Expression expression) {
    String sql = expression.toString();
    Matcher quoted = QUOTED_ORDER_TEXT.matcher(sql);
    StringBuilder normalized = new StringBuilder(sql.length());
    int offset = 0;
    while (quoted.find()) {
      normalized.append(sql.substring(offset, quoted.start()).toLowerCase(Locale.ROOT));
      normalized.append(quoted.group());
      offset = quoted.end();
    }
    return normalized.append(sql.substring(offset).toLowerCase(Locale.ROOT)).toString();
  }

  /**
   * Normalizes an identifier while retaining the case of delimited names.
   *
   * @param name
   *          the SQL identifier, or null for an absent qualifier
   * @return the identifier's comparison text, or null when absent
   */
  static String orderingIdentifier(String name) {
    Identifier identifier = Identifier.of(name);
    return identifier == null ? null : identifier.normalized();
  }

  /**
   * Returns the written qualifier of a column reference, preferring its alias.
   *
   * @param column
   *          the column reference, may be unqualified
   * @return the alias or fully qualified table name, or null when unqualified
   */
  static String extractQualifier(Column column) {
    Table table = column.getTable();
    if (table == null) {
      return null;
    }
    if (table.getAlias() != null && table.getAlias().getName() != null && !table.getAlias().getName().isBlank()) {
      return table.getAlias().getName();
    }
    return table.getFullyQualifiedName();
  }

  /**
   * Copies a column reference so that later qualifier stripping cannot mutate the
   * captured source text.
   *
   * @param column
   *          the column reference to copy
   * @return a copy retaining the qualifier and column name
   */
  private static Column copyColumn(Column column) {
    Table table = column.getTable();
    return table == null ? new Column(column.getColumnName()) : new Column(table, column.getColumnName());
  }

  /**
   * Reports one DISTINCT ORDER BY violation as the offending sort key's SQL text.
   *
   * @param key
   *          the unresolved ordering key to inspect
   * @param expressions
   *          select list expressions aligned with the output labels
   * @param inputs
   *          normalized input column names
   * @param columnBinding
   *          canonical column resolver for joins, or null for a single input
   * @param wildcardProjectsAllInputs
   *          whether a wildcard select-list item exposes every input column
   * @param wildcardQualifiers
   *          normalized qualifiers of qualified wildcard select-list items
   * @param outerQualifiers
   *          normalized table names and aliases of the query's own inputs
   * @param scopeColumns
   *          resolver returning the normalized names a nested query scope
   *          declares through its FROM inputs, or null when unknown
   * @return the offending sort key text, or null when the key is allowed
   */
  private static String distinctSortKeyViolation(OrderKey key, List<Expression> expressions, Set<String> inputs,
      java.util.function.Function<Column, String> columnBinding, boolean wildcardProjectsAllInputs,
      Set<String> wildcardQualifiers, Set<String> outerQualifiers,
      java.util.function.Function<net.sf.jsqlparser.statement.select.Select, Set<String>> scopeColumns) {
    if (key.projectionIndex() >= 0 || OrderingUtil.isPosition(key.column())) {
      return null;
    }
    // Validate the key as written: alias expansion and qualifier stripping are
    // binding mechanics that must not change the references the key makes.
    Expression expression = key.source() != null ? key.source() : sortKeyColumnReference(key);
    if (expression == null) {
      return null;
    }
    // 7.13 SR 28 d) i) 6): a key whose expression matches a derived column's
    // value expression as a whole is replaced by that column's name.
    if (matchesSelectListExpression(expression, expressions, columnBinding, outerQualifiers)) {
      return null;
    }
    // 7.13 SR 28 b: a sort key shall not contain a set function
    // specification; an aggregate the select list does not expose depends on
    // the grouping that DISTINCT collapses. Window functions and nested
    // queries carry their own references and are checked below.
    if (AggregateFunctions.containsSetFunctionSpecification(expression)) {
      return expression.toString();
    }
    // A window specification the select list does not expose as a whole
    // computes its values from the rows DISTINCT collapses, so per
    // 7.13 SR 28 d) i) 7) its references remain references to the input
    // table.
    if (AggregateFunctions.containsWindowSpecification(expression)) {
      return expression.toString();
    }
    List<ColumnsUsed.ScopedColumnReference> scoped = ColumnsUsed.referencesAcrossScopes(expression, inputs,
        outerQualifiers, scopeColumns);
    for (ColumnsUsed.ScopedColumnReference reference : scoped) {
      Column column = reference.column();
      String qualifier = orderingIdentifier(extractQualifier(column));
      if (reference.nested()) {
        // 7.13 SR 28 d) i) 7): a correlated reference inside a nested query
        // remains a reference to the enclosing query's table expression;
        // references the nested query or its ancestors own are their own.
        if (reference.resolution() == ColumnsUsed.Resolution.CORRELATED
            && ColumnMappingUtil.containsEquivalentKey(inputs, Identifier.lookupKey(column.getColumnName()))) {
          return expression.toString();
        }
        continue;
      }
      if (wildcardProjectsAllInputs) {
        // Every input column belongs to the wildcard expansion, so references
        // to input columns denote result columns; unknown names stay with
        // schema binding.
        continue;
      }
      if (qualifier == null) {
        if (!wildcardQualifiers.isEmpty()) {
          // An unqualified reference next to a qualified wildcard is ambiguous
          // about input membership.
          continue;
        }
        if (!ColumnMappingUtil.containsEquivalentKey(inputs, Identifier.lookupKey(column.getColumnName()))) {
          // Not an input column: the name denotes a result column or an
          // unknown column, so it is not a reference to the input table.
          continue;
        }
        // 7.13 SR 28 d) i) 6): an unqualified reference that denotes an input
        // column matches the select list only as its own expression.
        if (matchesSelectListExpression(column, expressions, columnBinding, outerQualifiers)) {
          continue;
        }
        return expression.toString();
      } else if (wildcardQualifiers.contains(qualifier)) {
        // The reference belongs to a qualified wildcard projection.
        continue;
      } else if (ColumnMappingUtil.containsEquivalentKey(inputs, Identifier.lookupKey(column.getColumnName()))) {
        // 7.13 SR 28 d) i) 6) replaces a sort key only as a whole: a qualified
        // reference inside a larger key remains a reference to the input table.
        return expression.toString();
      }
    }
    return null;
  }

  /**
   * Tests whether an ordering expression denotes one of the select list
   * expressions. Qualified column references compare qualifiers as well as bound
   * names, so same-named columns of different join inputs stay distinct even when
   * the resolver maps them to one canonical field. A key written with an explicit
   * qualifier matches an unqualified select-list expression when that qualifier
   * names one of the query's own inputs, and a join key with an unqualified side
   * matches when the bound names agree.
   *
   * @param expression
   *          the ordering expression or column reference
   * @param expressions
   *          select list expressions
   * @param columnBinding
   *          canonical column resolver for joins, or null for a single input
   * @param outerQualifiers
   *          normalized table names and aliases of the query's own inputs
   * @return true when the select list exposes the same expression
   */
  private static boolean matchesSelectListExpression(Expression expression, List<Expression> expressions,
      java.util.function.Function<Column, String> columnBinding, Set<String> outerQualifiers) {
    for (Expression selected : expressions) {
      if (selected == null) {
        continue;
      }
      if (columnBinding == null && expression instanceof Column keyColumn
          && selected instanceof Column selectedColumn) {
        if (!Objects.equals(orderingIdentifier(keyColumn.getColumnName()),
            orderingIdentifier(selectedColumn.getColumnName()))) {
          continue;
        }
        if (!sameWrittenQualifier(keyColumn, selectedColumn, outerQualifiers)) {
          continue;
        }
        return true;
      }
      if (!sameOrderingExpression(expression, selected, columnBinding)) {
        continue;
      }
      if (columnBinding != null && expression instanceof Column keyColumn && selected instanceof Column selectedColumn
          && !sameBoundQualifier(keyColumn, selectedColumn)) {
        continue;
      }
      return true;
    }
    return false;
  }

  /**
   * Compares the qualifiers written on a single-input key and select-list
   * expression. Equal qualifiers match; with exactly one side qualified, the key
   * matches only when the qualifier names one of the query's own inputs.
   *
   * @param keyColumn
   *          the key's column reference
   * @param selectedColumn
   *          the select-list expression's column reference
   * @param outerQualifiers
   *          normalized table names and aliases of the query's own inputs
   * @return true when the written qualifiers are compatible
   */
  private static boolean sameWrittenQualifier(Column keyColumn, Column selectedColumn, Set<String> outerQualifiers) {
    String keyQualifier = orderingIdentifier(extractQualifier(keyColumn));
    String selectedQualifier = orderingIdentifier(extractQualifier(selectedColumn));
    if (Objects.equals(keyQualifier, selectedQualifier)) {
      return true;
    }
    if (keyQualifier == null) {
      return outerQualifiers.contains(selectedQualifier);
    }
    return selectedQualifier == null && outerQualifiers.contains(keyQualifier);
  }

  /**
   * Compares the qualifiers of a join key and select-list expression after the
   * resolver bound both names. Bound names already distinguish the join inputs,
   * so a mismatch matters only when both sides are qualified, keeping same-named
   * columns of different inputs distinct.
   *
   * @param keyColumn
   *          the key's column reference
   * @param selectedColumn
   *          the select-list expression's column reference
   * @return true when the qualifiers are compatible
   */
  private static boolean sameBoundQualifier(Column keyColumn, Column selectedColumn) {
    String keyQualifier = orderingIdentifier(extractQualifier(keyColumn));
    String selectedQualifier = orderingIdentifier(extractQualifier(selectedColumn));
    return keyQualifier == null || selectedQualifier == null || Objects.equals(keyQualifier, selectedQualifier);
  }

  /**
   * Builds the column reference of a bare ordering key that carries no resolved
   * evaluation expression.
   *
   * @param key
   *          the ordering key
   * @return a column reference for the key's name and qualifier, or null when the
   *         key has no column name
   */
  private static Expression sortKeyColumnReference(OrderKey key) {
    if (key.column() == null) {
      return null;
    }
    Column column = new Column(key.column());
    if (key.qualifier() != null) {
      column.setTable(new Table(key.qualifier(), false));
    }
    return column;
  }

  /**
   * Renders the diagnostic for DISTINCT ORDER BY keys the select list does not
   * expose.
   *
   * @param violations
   *          offending sort key texts in clause order
   * @return the syntax failure message naming the keys
   */
  private static String distinctSortKeyMessage(Set<String> violations) {
    String keys = violations.stream().map(key -> "'" + key + "'").collect(Collectors.joining(", "));
    return violations.size() == 1
        ? "ORDER BY key " + keys + " must appear in the select list of a DISTINCT query"
        : "ORDER BY keys " + keys + " must appear in the select list of a DISTINCT query";
  }

  // === SQL Text Scanning ===================================================

  /**
   * Remove SQL comments from the supplied query string while preserving string
   * literals. Block comments are removed entirely; a single separating space is
   * inserted only when needed to prevent token concatenation (e.g.
   * {@code SELECT/*c*&#47;FROM} becomes {@code SELECT FROM}).
   *
   * <p>
   * The parser used by the engine does not retain comments, but unstripped
   * comments can still interfere with parsing when they appear in leading or
   * inline positions. This helper processes the SQL text and strips {@code --}
   * and {@code //} line comments as well as {@code /* ... *&#47;} block comments
   * so that {@link JSqlParserSupport} receives a clean statement. Content that
   * appears inside single-quoted or untagged {@code $$} literals, or
   * double-quoted and backtick identifiers, is preserved verbatim. Tagged dollar
   * quotes are not enabled in the parser, so tagged openers remain identifier
   * text here.
   * </p>
   *
   * @param sql
   *          the raw SQL text that may contain comments
   * @return the SQL text with comments removed
   * @throws IllegalArgumentException
   *           if a quoted literal or identifier is unterminated
   */
  public static String stripSqlComments(String sql) {
    if (sql == null || sql.isEmpty()) {
      return sql;
    }

    StringBuilder result = new StringBuilder(sql.length());
    boolean inLineComment = false;
    boolean inBlockComment = false;
    boolean addSpaceAfterBlock = false;

    for (int i = 0; i < sql.length(); i++) {
      char c = sql.charAt(i);
      char next = i + 1 < sql.length() ? sql.charAt(i + 1) : '\0';
      if (addSpaceAfterBlock) {
        if (!Character.isWhitespace(c)) {
          result.append(' ');
        }
        addSpaceAfterBlock = false;
      }

      if (inLineComment) {
        if (c == '\n') {
          result.append(c);
          inLineComment = false;
        } else if (c == '\r') {
          // Swallow carriage return but keep line comment state until newline
        }
        continue;
      }
      if (inBlockComment) {
        if (c == '*' && next == '/') {
          inBlockComment = false;
          boolean lastCharWhitespace = result.length() > 0
              && Character.isWhitespace(result.charAt(result.length() - 1));
          addSpaceAfterBlock = !lastCharWhitespace;
          i++;
        }
        continue;
      }

      int quotedEnd = SqlTextScanner.quotedRegionEnd(sql, i);
      if (quotedEnd >= 0) {
        result.append(sql, i, quotedEnd);
        i = quotedEnd - 1;
        continue;
      }

      // // is not a standard SQL comment, but JSqlParser's lexer treats it as a
      // line comment (issue #580); strip it here too so preprocessing and the
      // parser agree, and drop it together with the lexer support when #580 is
      // fixed.
      if ((c == '-' && next == '-') || (c == '/' && next == '/')) {
        inLineComment = true;
        i++;
        continue;
      }
      if (c == '/' && next == '*') {
        inBlockComment = true;
        boolean lastCharWhitespace = result.length() == 0 || Character.isWhitespace(result.charAt(result.length() - 1));
        addSpaceAfterBlock = !lastCharWhitespace;
        i++;
        continue;
      }

      result.append(c);
    }

    return result.toString();
  }

  // === Qualifier Stripping =================================================

  /**
   * Strip the table qualifier for a single-table query when the qualifier matches
   * the visible table name or declared alias, leaving Column as unqualified. This
   * keeps downstream evaluation simple (operate on column names only).
   *
   * @param expr
   *          expression whose input qualifiers may be removed
   * @param allowedQualifiers
   *          visible qualifiers of the single input
   */
  private static void stripQualifier(Expression expr, List<String> allowedQualifiers) {
    stripQualifier(expr, allowedQualifiers, Set.of());
  }

  /**
   * Removes known input qualifiers while retaining possible alias collisions.
   *
   * @param expr
   *          expression to normalize
   * @param allowedQualifiers
   *          qualifiers belonging to the input
   * @param retainedColumns
   *          normalized names whose qualifiers must remain visible
   */
  private static void stripQualifier(Expression expr, List<String> allowedQualifiers, Set<String> retainedColumns) {
    if (expr == null) {
      return;
    }

    List<String> allowed = allowedQualifiers == null ? List.of() : allowedQualifiers;

    expr.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Column column, S context) {
        String qualifier = RelationQualifiers.qualifier(column);
        boolean known = allowed.stream().anyMatch(name -> RelationQualifiers.matches(qualifier, name));
        if (known && !retainedColumns.contains(Identifier.lookupKey(column.getColumnName()))) {
          column.setTable(null);
        }
        return super.visit(column, context);
      }

      @Override
      public <S> Void visit(ParenthesedSelect subSelect, S context) {
        // Preserve qualifiers in sub queries to support correlated references.
        // Intentionally do not traverse into the sub select.
        return null;
      }
    });
  }

  /**
   * Collect column names that reference any of the supplied qualifiers.
   *
   * @param expr
   *          the expression to inspect
   * @param qualifiers
   *          table names or aliases to match
   * @return a set of column names that reference one of the qualifiers
   */
  public static Set<String> collectQualifiedColumns(Expression expr, List<String> qualifiers) {
    return collectQualifiedColumns(expr, qualifiers, true, name -> false);
  }

  /**
   * Collects references to supplied qualifiers using visible source column names
   * to resolve cast-style CONVERT arguments.
   *
   * @param expr
   *          the expression to inspect
   * @param qualifiers
   *          table names or aliases to match
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return matching column names
   */
  public static Set<String> collectQualifiedColumns(Expression expr, List<String> qualifiers,
      Predicate<String> schemaColumns) {
    return collectQualifiedColumns(expr, qualifiers, true, schemaColumns);
  }

  /**
   * Collects references to supplied qualifiers, optionally including unqualified
   * names.
   *
   * @param expr
   *          the expression to inspect
   * @param qualifiers
   *          table names or aliases to match
   * @param includeUnqualified
   *          whether a single qualifier also owns unqualified references
   * @return matching column names
   */
  public static Set<String> collectQualifiedColumns(Expression expr, List<String> qualifiers,
      boolean includeUnqualified) {
    return collectQualifiedColumns(expr, qualifiers, includeUnqualified, name -> false);
  }

  /**
   * Collects references to supplied qualifiers, optionally including unqualified
   * names, using visible source column names to resolve cast-style CONVERT
   * arguments.
   *
   * @param expr
   *          the expression to inspect
   * @param qualifiers
   *          table names or aliases to match
   * @param includeUnqualified
   *          whether a single qualifier also owns unqualified references
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return matching column names
   */
  public static Set<String> collectQualifiedColumns(Expression expr, List<String> qualifiers,
      boolean includeUnqualified, Predicate<String> schemaColumns) {
    if (expr == null || qualifiers == null || qualifiers.isEmpty()) {
      return Set.of();
    }
    Set<String> normalized = qualifiers.stream().map(JParqUtil::normalizeQualifier)
        .filter(s -> s != null && !s.isEmpty()).collect(Collectors.toCollection(LinkedHashSet::new));
    if (normalized.isEmpty()) {
      return Set.of();
    }
    Set<String> columns = new LinkedHashSet<>();
    expr.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Column column, S context) {
        if (isTimeKeyword(column.getColumnName())) {
          return super.visit(column, context);
        }
        Table table = column.getTable();
        if (table == null) {
          if (includeUnqualified && normalized.size() == 1) {
            columns.add(column.getColumnName());
          }
          return super.visit(column, context);
        } else {
          String[] candidates = {
              table.getUnquotedName(), table.getFullyQualifiedName(), table.getName()
          };
          for (String candidate : candidates) {
            String normalizedCandidate = JParqUtil.normalizeQualifier(candidate);
            if (normalizedCandidate != null && normalized.contains(normalizedCandidate)) {
              columns.add(column.getColumnName());
              break;
            }
          }
        }
        return super.visit(column, context);
      }

      @Override
      public <S> Void visit(AnyComparisonExpression any, S context) {
        net.sf.jsqlparser.statement.select.Select subSelect = any.getSelect();
        if (subSelect != null) {
          subSelect.accept(this, context);
        }
        return super.visit(any, context);
      }

      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        CorrelatedSubqueryRewriter.Result rewritten = CorrelatedSubqueryRewriter.rewrite(select, qualifiers,
            name -> null);
        columns.addAll(rewritten.correlatedColumns());
        return super.visit(select, context);
      }

      @Override
      public <S> Void visit(net.sf.jsqlparser.statement.select.Select select, S context) {
        CorrelatedSubqueryRewriter.Result rewritten = CorrelatedSubqueryRewriter.rewrite(select, qualifiers,
            name -> null);
        columns.addAll(rewritten.correlatedColumns());
        return super.visit(select, context);
      }

      @Override
      public <S> Void visit(TranscodingFunction convert, S context) {
        ConvertProcessingResult result = analyzeConvertFunction(convert, schemaColumns);
        if (result.syntheticColumnName() != null) {
          Column synthetic = new Column(result.syntheticColumnName());
          synthetic.accept(this, context);
          return null;
        }
        if (result.processInner() && convert != null) {
          Expression inner = convert.getExpression();
          if (inner != null) {
            inner.accept(this, context);
          }
        }
        return null;
      }
    });
    return Set.copyOf(columns);
  }

  private static GroupByInfo parseGroupBy(GroupByElement groupBy, List<TableReference> tableRefs) {
    if (groupBy == null) {
      return new GroupByInfo(List.of(), List.of());
    }

    List<String> allowedQualifiers = tableRefs.size() == 1 ? qualifiers(tableRefs) : List.of();

    Map<String, Integer> indexByExpression = new LinkedHashMap<>();
    List<Expression> expressions = new ArrayList<>();
    List<Integer> baseGrouping = new ArrayList<>();
    List<Integer> rollupOrder = new ArrayList<>();
    List<Integer> cubeOrder = new ArrayList<>();
    boolean encounteredRollup = false;
    boolean encounteredCube = false;

    ExpressionList<?> expressionList = groupBy.getGroupByExpressionList();
    if (expressionList != null && !expressionList.isEmpty()) {
      for (Expression expr : expressionList) {
        if (expr instanceof Function func) {
          String name = func.getName();
          if ("ROLLUP".equalsIgnoreCase(name)) {
            if (encounteredRollup) {
              throw new IllegalArgumentException("Multiple ROLLUP clauses in GROUP BY are not supported");
            }
            if (encounteredCube) {
              throw new IllegalArgumentException("ROLLUP cannot be combined with CUBE in GROUP BY");
            }
            encounteredRollup = true;
            ExpressionList<?> parameters = func.getParameters();
            if (parameters == null || parameters.isEmpty()) {
              throw new IllegalArgumentException("ROLLUP requires at least one grouping expression");
            }
            if (!allowedQualifiers.isEmpty()) {
              for (Expression paramObj : parameters) {
                stripQualifier(paramObj, allowedQualifiers);
              }
            }
            for (Expression param : parameters) {
              int index = registerGroupingExpression(param, expressions, indexByExpression);
              rollupOrder.add(index);
            }
          } else if ("CUBE".equalsIgnoreCase(name)) {
            if (encounteredCube) {
              throw new IllegalArgumentException("Multiple CUBE clauses in GROUP BY are not supported");
            }
            if (encounteredRollup) {
              throw new IllegalArgumentException("CUBE cannot be combined with ROLLUP in GROUP BY");
            }
            encounteredCube = true;
            ExpressionList<?> parameters = func.getParameters();
            if (parameters == null || parameters.isEmpty()) {
              throw new IllegalArgumentException("CUBE requires at least one grouping expression");
            }
            if (!allowedQualifiers.isEmpty()) {
              for (Expression paramObj : parameters) {
                stripQualifier(paramObj, allowedQualifiers);
              }
            }
            for (Expression param : parameters) {
              int index = registerGroupingExpression(param, expressions, indexByExpression);
              cubeOrder.add(index);
            }
          } else {
            if (encounteredRollup || encounteredCube) {
              throw new IllegalArgumentException(
                  "Special grouping elements such as ROLLUP or CUBE must be the last items in GROUP BY");
            }
            if (!allowedQualifiers.isEmpty()) {
              stripQualifier(expr, allowedQualifiers);
            }
            int index = registerGroupingExpression(expr, expressions, indexByExpression);
            baseGrouping.add(index);
          }
        } else {
          if (encounteredRollup || encounteredCube) {
            throw new IllegalArgumentException(
                "Special grouping elements such as ROLLUP or CUBE must be the last items in GROUP BY");
          }
          if (!allowedQualifiers.isEmpty()) {
            stripQualifier(expr, allowedQualifiers);
          }
          int index = registerGroupingExpression(expr, expressions, indexByExpression);
          baseGrouping.add(index);
        }
      }
    }

    List<List<Integer>> groupingSets = new ArrayList<>();
    List<ExpressionList<Expression>> groupingSetElements = groupBy.getGroupingSets();
    if (encounteredRollup) {
      if (groupingSetElements != null && !groupingSetElements.isEmpty()) {
        throw new IllegalArgumentException("ROLLUP cannot be combined with GROUPING SETS");
      }
      for (int size = rollupOrder.size(); size >= 0; size--) {
        List<Integer> indexes = new ArrayList<>(baseGrouping);
        for (int i = 0; i < size; i++) {
          indexes.add(rollupOrder.get(i));
        }
        groupingSets.add(List.copyOf(indexes));
      }
    } else if (encounteredCube) {
      if (groupingSetElements != null && !groupingSetElements.isEmpty()) {
        throw new IllegalArgumentException("CUBE cannot be combined with GROUPING SETS");
      }
      List<Integer> cubeDimensions = resolveCubeDimensions(baseGrouping, cubeOrder);
      generateCubeGroupingSets(groupingSets, new ArrayList<>(baseGrouping), cubeDimensions, 0);
    } else if (groupingSetElements != null && !groupingSetElements.isEmpty()) {
      for (ExpressionList<Expression> groupingSet : groupingSetElements) {
        List<Integer> indexes = new ArrayList<>(baseGrouping);
        if (groupingSet != null && !groupingSet.isEmpty()) {
          for (Expression expr : groupingSet) {
            if (!allowedQualifiers.isEmpty()) {
              stripQualifier(expr, allowedQualifiers);
            }
            int index = registerGroupingExpression(expr, expressions, indexByExpression);
            indexes.add(index);
          }
        }
        groupingSets.add(List.copyOf(indexes));
      }
    } else if (!baseGrouping.isEmpty()) {
      groupingSets.add(List.copyOf(baseGrouping));
    }

    return new GroupByInfo(List.copyOf(expressions), List.copyOf(groupingSets));
  }

  private static int registerGroupingExpression(Expression expression, List<Expression> expressions,
      Map<String, Integer> indexByExpression) {
    String key = expression == null ? null : expression.toString();
    if (key == null) {
      throw new IllegalArgumentException("GROUP BY expression cannot be null");
    }
    Integer existing = indexByExpression.get(key);
    if (existing != null) {
      return existing;
    }
    int index = expressions.size();
    expressions.add(expression);
    indexByExpression.put(key, index);
    return index;
  }

  private static List<Integer> resolveCubeDimensions(List<Integer> baseGrouping, List<Integer> cubeOrder) {
    if (cubeOrder.isEmpty()) {
      return List.of();
    }
    Set<Integer> baseIndexes = Set.copyOf(baseGrouping);
    LinkedHashSet<Integer> filtered = new LinkedHashSet<>();
    for (Integer index : cubeOrder) {
      if (index == null || baseIndexes.contains(index)) {
        continue;
      }
      filtered.add(index);
    }
    return List.copyOf(filtered);
  }

  private static void generateCubeGroupingSets(List<List<Integer>> target, List<Integer> current,
      List<Integer> cubeOrder, int position) {
    if (position == cubeOrder.size()) {
      target.add(List.copyOf(current));
      return;
    }

    current.add(cubeOrder.get(position));
    generateCubeGroupingSets(target, current, cubeOrder, position + 1);
    current.removeLast();
    generateCubeGroupingSets(target, current, cubeOrder, position + 1);
  }

  private record GroupByInfo(List<Expression> expressions, List<List<Integer>> groupingSets) {
  }

  private record JoinInfo(FromInfo table, Expression condition, JoinType joinType, List<String> usingColumns,
      boolean naturalJoin) {
  }

  /**
   * Parses join participants, propagating any enclosing LATERAL scope so nested
   * derived tables keep their outer correlations open.
   *
   * @param joins
   *          parsed JOIN clauses, or null
   * @param ctes
   *          visible CTE declarations
   * @param cteLookup
   *          CTE declarations indexed by identifier
   * @param allowQualifiedWildcards
   *          whether qualified wildcards may remain unresolved
   * @param lenientQualifiers
   *          whether the enclosing LATERAL body may reference outer qualifiers
   *          that are bound after correlation rewriting
   * @return parsed join participants in declaration order
   * @throws IllegalArgumentException
   *           if a JOIN clause is unsupported or invalid
   */
  private static List<JoinInfo> parseJoins(List<Join> joins, List<CommonTableExpression> ctes,
      Map<Identifier, CommonTableExpression> cteLookup, boolean allowQualifiedWildcards, boolean lenientQualifiers) {
    if (joins == null || joins.isEmpty()) {
      return List.of();
    }
    List<JoinInfo> joinInfos = new ArrayList<>(joins.size());
    for (Join join : joins) {
      boolean natural = join.isNatural();
      if (natural) {
        // 7.7 format: <natural join> takes only <join type> and <table factor>,
        // never CROSS or an ON/USING <join specification>.
        if (join.isCross()) {
          throw SqlExceptions.syntaxFailure("NATURAL JOIN cannot be combined with CROSS JOIN");
        }
        if (join.getOnExpressions() != null && !join.getOnExpressions().isEmpty()
            || join.getUsingColumns() != null && !join.getUsingColumns().isEmpty()) {
          throw SqlExceptions.syntaxFailure("NATURAL JOIN cannot specify an ON or USING clause");
        }
      }
      JoinType joinType;
      if (join.isFull()) {
        joinType = JoinType.FULL_OUTER;
      } else if (join.isRight() || (join.isOuter() && join.isRight())) {
        joinType = JoinType.RIGHT_OUTER;
      } else if (join.isLeft() || join.isOuter()) {
        joinType = JoinType.LEFT_OUTER;
      } else if (join.isCross() || join.isSimple()) {
        joinType = JoinType.CROSS;
      } else {
        joinType = JoinType.INNER;
      }
      if (joinType == JoinType.CROSS && join.getOnExpressions() != null && !join.getOnExpressions().isEmpty()) {
        throw new IllegalArgumentException("CROSS JOIN cannot specify an ON condition");
      }
      if (joinType == JoinType.CROSS && join.getUsingColumns() != null && !join.getUsingColumns().isEmpty()) {
        throw new IllegalArgumentException("CROSS JOIN cannot specify a USING clause");
      }
      if (join.isOuter() && joinType != JoinType.LEFT_OUTER && joinType != JoinType.RIGHT_OUTER
          && joinType != JoinType.FULL_OUTER) {
        throw new IllegalArgumentException("Unsupported outer join type");
      }
      FromItem rightItem = join.getRightItem();
      boolean joinLateral = rightItem instanceof LateralSubSelect;
      if (!joinLateral && rightItem instanceof TableFunction tableFunction) {
        joinLateral = "lateral".equalsIgnoreCase(tableFunction.getPrefix());
      }
      Expression condition = null;
      if (join.getOnExpressions() != null) {
        for (Expression on : join.getOnExpressions()) {
          condition = combineExpressions(condition, on);
        }
      }
      List<String> usingColumns = natural ? List.of() : parseUsingColumns(join);
      if (!usingColumns.isEmpty() && condition != null) {
        throw new IllegalArgumentException("JOIN cannot specify both USING and ON clauses");
      }
      // 7.7 format: <qualified join> requires a <join specification>. This also
      // catches NATURAL INNER JOIN, whose NATURAL flag JSqlParser drops (#791, #792).
      if (!natural && joinType != JoinType.CROSS && condition == null && usingColumns.isEmpty()) {
        throw SqlExceptions.syntaxFailure("JOIN requires an ON or USING clause");
      }
      FromInfo info = parseFromItem(rightItem, ctes, cteLookup, allowQualifiedWildcards, joinLateral,
          lenientQualifiers);
      joinInfos.add(new JoinInfo(info, natural ? null : condition, joinType, usingColumns, natural));
    }
    return List.copyOf(joinInfos);
  }

  private static List<TableReference> buildTableReferences(FromInfo base, List<JoinInfo> joins) {
    List<TableReference> refs = new ArrayList<>();
    refs.add(new TableReference(base.schemaName(), base.tableName(), base.tableAlias(), JoinType.BASE, null,
        base.innerSelect(), base.subquerySql(), base.commonTableExpression(), List.of(), base.valueTable(),
        base.unnest(), base.lateral(), base.tableSample(), base.columnAliases(), base.joinGroup(), false));
    if (joins != null) {
      for (JoinInfo join : joins) {
        FromInfo info = join.table();
        Expression usingCondition = buildUsingCondition(join.usingColumns(), info);
        Expression combinedCondition = combineExpressions(join.condition(), usingCondition);
        refs.add(new TableReference(info.schemaName(), info.tableName(), info.tableAlias(), join.joinType(),
            combinedCondition, info.innerSelect(), info.subquerySql(), info.commonTableExpression(),
            join.usingColumns(), info.valueTable(), info.unnest(), info.lateral(), info.tableSample(),
            info.columnAliases(), info.joinGroup(), join.naturalJoin()));
      }
    }
    return List.copyOf(refs);
  }

  /**
   * Build an {@code ON} expression equivalent for a {@code USING} clause by
   * comparing identically named columns between the accumulated join input and
   * the new join participant.
   *
   * @param usingColumns
   *          the column names supplied via {@code USING}
   * @param join
   *          metadata describing the right-hand table of the join
   * @return an equality expression that enforces the {@code USING} semantics, or
   *         {@code null} when no {@code USING} columns are present
   */
  private static Expression buildUsingCondition(List<String> usingColumns, FromInfo join) {
    if (usingColumns == null || usingColumns.isEmpty()) {
      return null;
    }
    String rightQualifier = join.tableAlias();
    if (rightQualifier == null || rightQualifier.isBlank()) {
      rightQualifier = join.tableName();
    }
    Expression combined = null;
    for (String columnName : usingColumns) {
      if (columnName == null || columnName.isBlank()) {
        continue;
      }
      Column leftColumn = new Column();
      leftColumn.setColumnName(columnName);

      Column rightColumn = new Column();
      if (rightQualifier != null && !rightQualifier.isBlank()) {
        Table table = new Table();
        table.setName(rightQualifier);
        rightColumn.setTable(table);
      }
      rightColumn.setColumnName(columnName);

      EqualsTo equals = new EqualsTo(leftColumn, rightColumn);
      combined = combineExpressions(combined, equals);
    }
    return combined;
  }

  /**
   * Extract column names from a {@code USING} clause definition.
   *
   * @param join
   *          the join definition parsed by JSqlParser
   * @return immutable list of column names referenced by {@code USING}
   */
  private static List<String> parseUsingColumns(Join join) {
    if (join == null || join.getUsingColumns() == null || join.getUsingColumns().isEmpty()) {
      return List.of();
    }
    List<String> columns = new ArrayList<>(join.getUsingColumns().size());
    for (Column column : join.getUsingColumns()) {
      if (column == null || column.getColumnName() == null) {
        continue;
      }
      columns.add(column.getColumnName());
    }
    return List.copyOf(columns);
  }

  /**
   * Determine whether an identifier should be treated as a SQL time keyword
   * rather than a column reference.
   *
   * @param name
   *          identifier to inspect
   * @return {@code true} when the identifier is a known time keyword
   */
  public static boolean isTimeKeyword(String name) {
    if (name == null) {
      return false;
    }
    return TIME_KEYWORDS.contains(name.toUpperCase(Locale.ROOT));
  }

  /**
   * Rebinds valid schema-qualified references to their visible input name and
   * leaves other qualifiers unchanged. Unknown qualifiers have already been
   * rejected by {@link RelationQualifierValidation} before planning.
   *
   * @param select
   *          current query scope
   * @param references
   *          its FROM inputs
   */
  private static void normalizeScopeQualifiers(PlainSelect select, List<TableReference> references) {
    List<Expression> expressions = new ArrayList<>();
    select.getSelectItems().forEach(item -> expressions.add(item.getExpression()));
    expressions.add(select.getWhere());
    expressions.add(select.getHaving());
    if (select.getGroupBy() != null && select.getGroupBy().getGroupByExpressionList() != null) {
      expressions.addAll(select.getGroupBy().getGroupByExpressionList());
    }
    if (select.getOrderByElements() != null) {
      select.getOrderByElements().forEach(order -> expressions.add(order.getExpression()));
    }
    if (select.getJoins() != null) {
      select.getJoins().forEach(join -> expressions.addAll(join.getOnExpressions()));
    }
    for (Expression expression : expressions) {
      for (Column column : ColumnsUsed.referencesInScope(expression)) {
        String qualifier = RelationQualifiers.qualifier(column);
        String canonical = canonicalQualifier(qualifier, references);
        if (canonical != null && !Objects.equals(canonical, qualifier)) {
          column.setTable(new Table(canonical, false));
        }
      }
    }
  }

  /**
   * Finds the visible input name for a full qualifier, preserving unknown names.
   *
   * @param qualifier
   *          optional reference qualifier
   * @param references
   *          inputs in the current scope
   * @return the input alias or table name, or the unresolved qualifier
   */
  private static String canonicalQualifier(String qualifier, List<TableReference> references) {
    for (TableReference reference : references) {
      if (reference.tableAlias() == null && !reference.joinGroup().isEmpty()) {
        String nested = canonicalQualifier(qualifier, reference.joinGroup());
        if (!Objects.equals(nested, qualifier)) {
          return nested;
        }
      } else if (qualifiers(List.of(reference)).stream()
          .anyMatch(name -> RelationQualifiers.matches(qualifier, name))) {
        return reference.tableAlias() == null ? reference.tableName() : reference.tableAlias();
      }
    }
    return qualifier;
  }

  /**
   * Lists SQL qualifiers visible through unaliased join groups.
   *
   * @param references
   *          inputs in the current query scope
   * @return table names and aliases, preserving identifier quoting
   */
  public static List<String> visibleQualifiers(List<TableReference> references) {
    List<String> names = new ArrayList<>();
    if (references == null) {
      return List.of();
    }
    for (TableReference reference : references) {
      if (reference.tableAlias() != null) {
        names.add(reference.tableAlias());
      } else if (!reference.joinGroup().isEmpty()) {
        names.addAll(visibleQualifiers(reference.joinGroup()));
      } else if (reference.tableName() != null) {
        names.addAll(qualifiers(List.of(reference)));
      }
    }
    return List.copyOf(names);
  }

  /**
   * Lists the qualifiers visible for single-table qualifier normalization: the
   * alias when declared, otherwise the table name together with its
   * schema-qualified form. An alias hides the table name, matching the visibility
   * rules used for JOIN qualifiers. Unaliased join groups are not expanded, so
   * their participant qualifiers are retained to distinguish duplicate column
   * names.
   *
   * @param tableRefs
   *          inputs in the current query scope
   * @return visible direct aliases or table names without nested group names
   */
  private static List<String> qualifiers(List<TableReference> tableRefs) {
    if (tableRefs == null) {
      return List.of();
    }
    List<String> names = new ArrayList<>();
    for (TableReference reference : tableRefs) {
      if (reference.tableAlias() != null && !reference.tableAlias().isBlank()) {
        names.add(reference.tableAlias());
      } else if (reference.tableName() != null && !reference.tableName().isBlank()) {
        names.add(reference.tableName());
        if (reference.schemaName() != null && !reference.tableName().contains(".")) {
          names.add(reference.schemaName() + "." + reference.tableName());
        }
        if (InformationSchemaTables.matchesTableReference(reference.tableName())) {
          names.add("tables");
        } else if (InformationSchemaColumns.matchesTableReference(reference.tableName())) {
          names.add("columns");
        }
      }
    }
    return List.copyOf(names);
  }

  private static Expression combineJoinConditions(List<JoinInfo> joinInfos, List<TableReference> tableRefs) {
    if (joinInfos == null || joinInfos.isEmpty()) {
      return null;
    }
    Expression combined = null;
    List<String> qualifierList = qualifiers(tableRefs);
    for (JoinInfo join : joinInfos) {
      if (join.joinType() == JoinType.LEFT_OUTER || join.joinType() == JoinType.RIGHT_OUTER
          || join.joinType() == JoinType.FULL_OUTER) {
        continue;
      }
      Expression condition = join.condition();
      if (condition != null) {
        if (tableRefs.size() == 1) {
          stripQualifier(condition, qualifierList);
        }
        combined = combineExpressions(combined, condition);
      }
    }
    return combined;
  }

}
