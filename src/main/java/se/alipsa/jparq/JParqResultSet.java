package se.alipsa.jparq;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Date;
import java.sql.ResultSetMetaData;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import javax.sql.rowset.serial.SerialBlob;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import se.alipsa.jparq.engine.AvroCoercions;
import se.alipsa.jparq.engine.BoundParameters;
import se.alipsa.jparq.engine.ColumnMappingProvider;
import se.alipsa.jparq.engine.ColumnMappingUtil;
import se.alipsa.jparq.engine.ColumnsUsed;
import se.alipsa.jparq.engine.CorrelationContextBuilder;
import se.alipsa.jparq.engine.CorrelationMappings;
import se.alipsa.jparq.engine.FetchSlicer;
import se.alipsa.jparq.engine.Identifier;
import se.alipsa.jparq.engine.JSqlParserSupport;
import se.alipsa.jparq.engine.JdbcConversions;
import se.alipsa.jparq.engine.JoinRecordReader;
import se.alipsa.jparq.engine.LegacyParenthesisSupport;
import se.alipsa.jparq.engine.MaterializedNames;
import se.alipsa.jparq.engine.NumericCastTarget;
import se.alipsa.jparq.engine.NumericCasts;
import se.alipsa.jparq.engine.NumericExpressionTypes;
import se.alipsa.jparq.engine.OrderingUtil;
import se.alipsa.jparq.engine.ParquetSchemas;
import se.alipsa.jparq.engine.QueryCancellation;
import se.alipsa.jparq.engine.QueryProcessor;
import se.alipsa.jparq.engine.RecordReader;
import se.alipsa.jparq.engine.RelationalKeys;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SqlParser;
import se.alipsa.jparq.engine.SqlText;
import se.alipsa.jparq.engine.SubqueryExecutor;
import se.alipsa.jparq.engine.ValueExpressionEvaluator;
import se.alipsa.jparq.engine.function.AggregateFunctions;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.engine.function.StatementTime;
import se.alipsa.jparq.engine.function.SystemFunctions;
import se.alipsa.jparq.engine.window.WindowFunctions;
import se.alipsa.jparq.engine.window.WindowPlan;
import se.alipsa.jparq.engine.window.WindowState;
import se.alipsa.jparq.helper.IntervalType;
import se.alipsa.jparq.helper.JParqUtil;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.model.ResultSetAdapter;

/** An implementation of the java.sql.ResultSet interface. */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class JParqResultSet extends ResultSetAdapter {
  /**
   * Materialization decoder retaining stored wall-clock fields inside container
   * columns; scalar columns keep their JDBC decoding.
   */
  private static final BiFunction<Object, Schema, Object> RETAINING_DECODER = (rawValue, schema) -> {
    Schema effective = AvroCoercions.effectiveSchema(schema);
    if (effective.getType() == Schema.Type.ARRAY || effective.getType() == Schema.Type.MAP) {
      return AvroCoercions.unwrapLocalFields(rawValue, schema);
    }
    return AvroCoercions.unwrap(rawValue, schema);
  };

  /** Calendar fields copied for date getters: the era and the calendar date. */
  private static final int[] REANCHOR_DATE_FIELDS = {
      Calendar.ERA, Calendar.YEAR, Calendar.MONTH, Calendar.DAY_OF_MONTH
  };

  /**
   * Calendar fields copied for time and timestamp getters: era, date and clock.
   */
  private static final int[] REANCHOR_TEMPORAL_FIELDS = {
      Calendar.ERA, Calendar.YEAR, Calendar.MONTH, Calendar.DAY_OF_MONTH, Calendar.HOUR_OF_DAY, Calendar.MINUTE,
      Calendar.SECOND, Calendar.MILLISECOND
  };

  private final List<String> physicalColumnOrder; // may be null
  private final QueryProcessor qp;
  private GenericRecord current;
  private final List<String> columnOrder;
  private final List<String> canonicalColumnNames;
  private final String tableName;
  private final String tableSchema;
  private final String tableCatalog;
  private final List<Expression> selectExpressions;
  private final SubqueryExecutor subqueryExecutor;
  private final List<String> queryQualifiers;
  private ValueExpressionEvaluator projectionEvaluator;
  private Schema metadataSchema;
  private final Map<Integer, Optional<Schema.Field>> materializedColumnBindings = new HashMap<>();
  private final Map<Integer, Optional<Schema>> intervalOutputSchemas = new HashMap<>();
  private final Map<Integer, Optional<Schema>> arrayElementSchemas = new HashMap<>();
  private final Map<Integer, ColumnTypeInfo> columnTypeInfos = new HashMap<>();
  private final CorrelationMappings metadataSourceMappings;
  private final Map<String, Map<String, String>> qualifierColumnMapping;
  private final Map<String, String> unqualifiedColumnMapping;
  private WindowState windowState;
  private final boolean aggregateQuery;
  private final List<List<Object>> aggregateRows;
  private final AggregateResultSetMetaData aggregateInferredMetadata;
  private AggregateResultSetMetaData aggregateMetadata;
  private int aggregateRowIndex = -1;
  private boolean aggregateOnRow = false;
  private volatile boolean closed = false;
  private volatile boolean canceled;
  private final AtomicBoolean resourcesClosed = new AtomicBoolean();
  private QueryCancellation cancellation;
  private SystemFunctions.ContextScope systemContext;
  private int rowNum = 0;
  private boolean lastWasNull = false;

  /**
   * Create a {@link JParqResultSet} backed by materialized rows (used for UNION
   * queries and other precomputed datasets).
   *
   * @param tableName
   *          virtual table name reported via metadata
   * @param columnLabels
   *          column labels exposed to the caller
   * @param sqlTypes
   *          SQL types corresponding to each column label
   * @param rows
   *          materialized row data
   * @return a {@link JParqResultSet} instance representing the supplied rows
   */
  public static JParqResultSet materializedResult(String tableName, List<String> columnLabels, List<Integer> sqlTypes,
      List<List<Object>> rows) {
    return materializedResult(tableName, null, null, columnLabels, sqlTypes, rows);
  }

  /**
   * Creates a set-operation result retaining structured source schemas.
   *
   * @param tableName
   *          virtual table name
   * @param columnLabels
   *          output labels
   * @param sqlTypes
   *          JDBC output types
   * @param rows
   *          materialized rows
   * @param valueSchemas
   *          source schemas in output order, allowing null entries
   * @return materialized result with source metadata
   */
  static JParqResultSet materializedResult(String tableName, List<String> columnLabels, List<Integer> sqlTypes,
      List<List<Object>> rows, List<Schema> valueSchemas) {
    JParqResultSet result = materializedResult(tableName, columnLabels, sqlTypes, rows);
    result.aggregateMetadata = new AggregateResultSetMetaData(result.aggregateInferredMetadata);
    result.aggregateMetadata.retainValueSchemas(valueSchemas);
    return result;
  }

  /**
   * Create a {@link JParqResultSet} from precomputed rows with optional schema
   * context.
   *
   * @param tableName
   *          virtual table name to expose through metadata
   * @param tableSchema
   *          schema associated with the virtual table (may be {@code null})
   * @param tableCatalog
   *          catalog associated with the virtual table (may be {@code null})
   * @param columnLabels
   *          column labels returned to callers
   * @param sqlTypes
   *          SQL types corresponding to {@code columnLabels}
   * @param rows
   *          materialized row data backing the result set
   * @return a {@link JParqResultSet} with the provided metadata
   */
  static JParqResultSet materializedResult(String tableName, String tableSchema, String tableCatalog,
      List<String> columnLabels, List<Integer> sqlTypes, List<List<Object>> rows) {
    return new JParqResultSet(tableName, tableSchema, tableCatalog, columnLabels, sqlTypes, rows);
  }

  /**
   * Constructor for JParqResultSet.
   *
   * @param reader
   *          record reader to read from
   * @param select
   *          the parsed select statement
   * @param tableName
   *          the name of the table
   * @param tableSchema
   *          schema that owns the table or {@code null} for derived results
   * @param tableCatalog
   *          catalog reported for the result set, typically the base directory
   * @param residual
   *          the residual WHERE expression (may be null)
   * @param columnOrder
   *          the projection column labels (aliases) or null
   * @param physicalColumnOrder
   *          the physical column names (may be null)
   * @param subqueryExecutor
   *          executor used to evaluate subqueries during row materialization
   *
   *          The constructor derives a correlation context from the projection
   *          labels and canonical column names so that correlated subqueries can
   *          reference outer aliases reliably, even when the underlying schema
   *          uses different field names. That context is propagated to evaluators
   *          for WHERE, ORDER BY, window functions, and projection expressions.
   * @throws SQLException
   *           if reading fails
   */
  public JParqResultSet(RecordReader reader, SqlParser.Select select, String tableName, String tableSchema,
      String tableCatalog, Expression residual, List<String> columnOrder, // projection labels (aliases) or null
      List<String> physicalColumnOrder, SubqueryExecutor subqueryExecutor) // physical names (may be null)
      throws SQLException {
    this(reader, select, tableName, tableSchema, tableCatalog, residual, columnOrder, physicalColumnOrder,
        subqueryExecutor, false);
  }

  /**
   * Creates a result set, optionally deferring interval operand validation that
   * already ran on the pre-parameter-substitution SQL.
   *
   * @param reader
   *          the source of rows
   * @param select
   *          the parsed SELECT plan
   * @param tableName
   *          the name of the table
   * @param tableSchema
   *          schema that owns the table or {@code null} for derived results
   * @param tableCatalog
   *          catalog reported for the result set, typically the base directory
   * @param residual
   *          the residual WHERE expression (may be null)
   * @param columnOrder
   *          the projection column labels (aliases) or null
   * @param physicalColumnOrder
   *          the physical column names (may be null)
   * @param subqueryExecutor
   *          executor used to evaluate subqueries during row materialization
   * @param operandsPreValidated
   *          whether interval operand validation already ran on the
   *          pre-parameter-substitution SQL
   * @throws SQLException
   *           if reading fails
   */
  public JParqResultSet(RecordReader reader, SqlParser.Select select, String tableName, String tableSchema,
      String tableCatalog, Expression residual, List<String> columnOrder, // projection labels (aliases) or null
      List<String> physicalColumnOrder, SubqueryExecutor subqueryExecutor, // physical names (may be null)
      boolean operandsPreValidated) throws SQLException {
    this.tableName = tableName;
    this.tableSchema = tableSchema;
    this.tableCatalog = tableCatalog;
    this.selectExpressions = List.copyOf(select.expressions());
    this.subqueryExecutor = subqueryExecutor;
    List<String> qualifiers = new ArrayList<>(SqlParser.visibleQualifiers(select.tableReferences()));
    if (qualifiers.isEmpty() && tableName != null && !tableName.isBlank()) {
      qualifiers.add(tableName);
    }
    this.queryQualifiers = List.copyOf(qualifiers);
    Map<String, Map<String, String>> qualifierMapping = Map.of();
    Map<String, String> unqualifiedMapping = Map.of();
    if (reader instanceof ColumnMappingProvider mappingProvider) {
      qualifierMapping = ColumnMappingUtil.normaliseQualifierMapping(mappingProvider.qualifierColumnMapping());
      unqualifiedMapping = ColumnMappingUtil.normaliseUnqualifiedMapping(mappingProvider.unqualifiedColumnMapping());
    }
    this.metadataSourceMappings = CorrelationMappings.of(queryQualifiers, qualifierMapping, unqualifiedMapping);
    Map<String, String> normalizedUnqualifiedMapping = unqualifiedMapping;
    Set<String> availableQualifiers = new LinkedHashSet<>(qualifierMapping.keySet());
    if (availableQualifiers.isEmpty() && !this.queryQualifiers.isEmpty()) {
      for (String qualifier : this.queryQualifiers) {
        String normalized = Identifier.lookupKey(qualifier);
        if (normalized != null && !normalized.isEmpty()) {
          availableQualifiers.add(normalized);
        }
      }
    }
    Expression effectiveResidual = pruneUnavailableQualifiers(residual, availableQualifiers);
    List<String> labels = (columnOrder != null ? new ArrayList<>(columnOrder) : new ArrayList<>());
    List<String> canonicalPhysical = canonicalizeProjection(select, physicalColumnOrder, qualifierMapping,
        unqualifiedMapping);
    List<String> canonicalLookup = canonicalPhysical == null ? null : List.copyOf(canonicalPhysical);
    final List<String> requestedColumns = canonicalLookup != null ? canonicalLookup : select.columns();
    List<String> physical = physicalColumnOrder == null ? null : List.copyOf(physicalColumnOrder);

    try {
      new JParqResultSetMetaData(reader.schema(), labels, physical, canonicalLookup, tableName, tableSchema,
          tableCatalog, selectExpressions, metadataSourceMappings)
          .validateArrayDeclarations(select, table -> null, operandsPreValidated);
    } catch (RuntimeException failure) {
      throw SqlExceptions.wrap("Invalid projection declaration", failure);
    }

    AggregateFunctions.AggregatePlan aggregatePlan = AggregateFunctions.plan(select, reader.schema(),
        metadataSourceMappings);
    if (aggregatePlan != null) {
      labels = new ArrayList<>(aggregatePlan.labels());
      physical = null;
      canonicalLookup = null;
      List<String> correlationColumns = buildCorrelationColumns(canonicalLookup, labels);
      List<String> correlationCanonical = new ArrayList<>(labels.size());
      for (int i = 0; i < labels.size(); i++) {
        String canonical = null;
        AggregateFunctions.ResultColumn resultColumn = aggregatePlan.resultColumns().get(i);
        if (resultColumn.kind() == AggregateFunctions.ColumnKind.GROUP && resultColumn.groupIndex() >= 0
            && resultColumn.groupIndex() < aggregatePlan.groupExpressions().size()) {
          Expression expr = aggregatePlan.groupExpressions().get(resultColumn.groupIndex()).expression();
          if (expr instanceof Column column) {
            String fallbackName = select.columnNames() != null && i < select.columnNames().size()
                ? select.columnNames().get(i)
                : correlationColumns.get(i);
            canonical = canonicalColumnName(column, fallbackName, qualifierMapping, unqualifiedMapping);
          }
        }
        if (canonical == null && select.columnNames() != null && i < select.columnNames().size()) {
          canonical = select.columnNames().get(i);
        }
        if (canonical == null) {
          canonical = correlationColumns.get(i);
        }
        correlationCanonical.add(canonical);
      }
      Map<String, String> enrichedUnqualifiedMapping = enrichUnqualifiedMapping(normalizedUnqualifiedMapping,
          correlationCanonical, reader.schema());
      Map<String, Map<String, String>> correlationContext = CorrelationContextBuilder.build(queryQualifiers,
          correlationColumns, correlationCanonical, qualifierMapping, reader.schema());
      try {
        AggregateFunctions.AggregateResult result = AggregateFunctions.evaluate(reader, aggregatePlan,
            effectiveResidual, select.having(), select.orderBy(), subqueryExecutor, queryQualifiers, qualifierMapping,
            enrichedUnqualifiedMapping, correlationContext);
        DistinctAggregateRows distinct = distinctAggregateRows(result.rows(), result.sortKeys(), select.distinct());
        this.aggregateInferredMetadata = new AggregateResultSetMetaData(labels, result.sqlTypes(), tableName,
            tableSchema, tableCatalog, distinct.rows());
        this.aggregateRows = sliceAggregateRows(distinct.rows(), distinct.keys(), select);
      } catch (Exception e) {
        // Aggregate plans of nested shapes may carry private bindings; the
        // diagnostics renderer keeps them out of the reported message.
        throw SqlExceptions.wrap("Failed to compute aggregate query", e, SqlExceptions::describe);
      }
      this.columnOrder = labels;
      this.physicalColumnOrder = physical;
      this.canonicalColumnNames = canonicalLookup;
      this.unqualifiedColumnMapping = enrichedUnqualifiedMapping;
      this.qualifierColumnMapping = correlationContext;
      this.aggregateQuery = true;
      this.aggregateOnRow = false;
      this.aggregateRowIndex = -1;
      this.qp = null;
      this.current = null;
      this.rowNum = 0;
      this.windowState = WindowState.empty();
      return;
    }

    this.columnOrder = labels;
    this.physicalColumnOrder = physical;
    this.canonicalColumnNames = canonicalLookup;
    this.aggregateQuery = false;
    this.aggregateRows = null;
    this.aggregateInferredMetadata = null;
    this.windowState = WindowState.empty();

    WindowPlan windowPlan = WindowFunctions.planSelect(select);
    Map<String, Expression> orderByExpressions = extractOrderByExpressions(select, physicalColumnOrder);

    try {
      GenericRecord first = reader.read();
      if (first == null) {
        // No rows emitted after pushdown; still build metadata if explicit
        // projection. The ordering keys are kept so invalid positional
        // references are validated against the reader schema even though no
        // record exists to sort.
        List<String> req = select.columns(); // e.g., ["id","value"] or ["*"]
        if (this.columnOrder.isEmpty() && !req.isEmpty() && !req.contains("*")) {
          this.columnOrder.addAll(req); // mutable, safe
        }
        List<String> correlationColumns = this.columnOrder.isEmpty() ? List.of() : List.copyOf(this.columnOrder);
        this.unqualifiedColumnMapping = enrichUnqualifiedMapping(normalizedUnqualifiedMapping, correlationColumns,
            reader.schema());
        this.qualifierColumnMapping = CorrelationContextBuilder.build(queryQualifiers, correlationColumns,
            correlationColumns, qualifierMapping, reader.schema());
        List<String> distinctProjection = resolveDistinctColumns(select);
        QueryProcessor.Options options = QueryProcessor.Options.builder().schema(reader.schema())
            .distinct(select.distinct()).distinctColumns(distinctProjection).distinctExpressions(select.expressions())
            .orderBy(select.orderBy()).fetchPercent(select.fetchPercent()).fetchWithTies(select.fetchWithTies())
            .limitCap(select.limitCap()).subqueryExecutor(subqueryExecutor).outerQualifiers(queryQualifiers)
            .qualifierColumnMapping(this.qualifierColumnMapping).unqualifiedColumnMapping(this.unqualifiedColumnMapping)
            .offset(select.offset()).windowPlan(windowPlan).orderByExpressions(orderByExpressions);
        List<String> projectionColumns = requestedColumns;
        if (projectionColumns == null || projectionColumns.isEmpty()) {
          projectionColumns = select.columns();
        }
        this.qp = new QueryProcessor(reader, projectionColumns, /* where */ effectiveResidual, select.limit(), options);
        this.current = null;
        this.rowNum = 0;
        this.windowState = qp.windowState();
        return;
      }

      var schema = first.getSchema();
      this.metadataSchema = schema;

      // Compute physical projection from schema; only add if we don’t already have
      // labels
      List<String> proj = QueryProcessor.computeProjection(requestedColumns, schema);
      if (this.columnOrder.isEmpty()) {
        this.columnOrder.addAll(proj);
      }
      Set<String> requiredColumns = new LinkedHashSet<>(proj);
      Predicate<String> schemaColumns = MaterializedNames.visibleColumns(schema);
      requiredColumns.addAll(ColumnsUsed.inWhere(effectiveResidual, schemaColumns));
      requiredColumns.addAll(ColumnsUsed.inWhere(select.having(), schemaColumns));
      requiredColumns.addAll(SqlParser.collectQualifiedColumns(effectiveResidual, queryQualifiers, schemaColumns));
      requiredColumns.addAll(SqlParser.collectQualifiedColumns(select.having(), queryQualifiers, schemaColumns));
      for (Expression expression : selectExpressions) {
        requiredColumns.addAll(SqlParser.collectQualifiedColumns(expression, queryQualifiers, schemaColumns));
      }
      if (select.orderBy() != null) {
        for (SqlParser.OrderKey orderKey : select.orderBy()) {
          if (orderKey != null && !OrderingUtil.isPosition(orderKey.column())) {
            requiredColumns.add(orderKey.column());
          }
        }
      }
      if (windowPlan != null) {
        for (Expression input : windowPlan.inputExpressions()) {
          requiredColumns.addAll(SqlParser.collectQualifiedColumns(input, queryQualifiers, schemaColumns));
        }
      }
      if (schema != null) {
        for (Schema.Field field : schema.getFields()) {
          requiredColumns.add(field.name());
        }
      }
      if (physicalColumnOrder != null && columnOrder != null && !physicalColumnOrder.isEmpty()
          && !columnOrder.isEmpty()) {
        Map<String, String> physicalToLabel = new LinkedHashMap<>();
        int limit = Math.min(physicalColumnOrder.size(), columnOrder.size());
        for (int i = 0; i < limit; i++) {
          String physicalName = physicalColumnOrder.get(i);
          String labelName = columnOrder.get(i);
          if (physicalName != null && labelName != null) {
            physicalToLabel.put(physicalName, labelName);
          }
        }
        Set<String> remapped = new LinkedHashSet<>();
        for (String column : requiredColumns) {
          String mapped = physicalToLabel.get(column);
          remapped.add(mapped == null ? column : mapped);
        }
        requiredColumns = remapped;
      }
      proj = new ArrayList<>(requiredColumns);
      List<String> correlationLabels = this.columnOrder.isEmpty()
          ? new ArrayList<>(proj)
          : new ArrayList<>(this.columnOrder);
      if (!proj.isEmpty()) {
        for (String column : proj) {
          if (column != null && !correlationLabels.contains(column)) {
            correlationLabels.add(column);
          }
        }
      }
      List<String> correlationColumns = buildCorrelationColumns(this.canonicalColumnNames, correlationLabels);
      this.unqualifiedColumnMapping = enrichUnqualifiedMapping(normalizedUnqualifiedMapping, correlationColumns,
          schema);
      this.qualifierColumnMapping = CorrelationContextBuilder.build(queryQualifiers, correlationLabels,
          correlationColumns, qualifierMapping, schema);

      var evaluator = new se.alipsa.jparq.engine.ExpressionEvaluator(schema, subqueryExecutor, queryQualifiers,
          this.qualifierColumnMapping, this.unqualifiedColumnMapping);
      final boolean match = effectiveResidual == null || evaluator.eval(effectiveResidual, first);

      var order = select.orderBy();
      // A FETCH window needs the full buffer to compute its cardinality or its
      // peers, so it always consumes the prefetched first row through the
      // processor instead of emitting it directly.
      boolean fetchWindow = select.fetchPercent() != null || select.fetchWithTies();
      // Window processing buffers the first row too, so consume it through the
      // processor exactly once.
      boolean usePrefetchedAsCurrent = match && select.limit() != 0 && select.offset() == 0
          && (windowPlan == null || windowPlan.isEmpty());
      if ((order == null || order.isEmpty()) && !fetchWindow) {
        int initialEmitted = usePrefetchedAsCurrent ? 1 : 0;
        List<String> distinctProjection = resolveDistinctColumns(select);
        QueryProcessor.Options options = QueryProcessor.Options.builder().schema(schema).initialEmitted(initialEmitted)
            .distinct(select.distinct()).distinctColumns(distinctProjection).distinctExpressions(select.expressions())
            .firstAlreadyRead(first).subqueryExecutor(subqueryExecutor).outerQualifiers(queryQualifiers)
            .qualifierColumnMapping(this.qualifierColumnMapping).unqualifiedColumnMapping(this.unqualifiedColumnMapping)
            .offset(select.offset()).windowPlan(windowPlan).orderByExpressions(orderByExpressions);
        this.qp = new QueryProcessor(reader, proj, effectiveResidual, select.limit(), options);
        this.current = usePrefetchedAsCurrent ? first : qp.nextMatching();
        this.windowState = qp.windowState();
      } else {
        List<String> distinctProjection = resolveDistinctColumns(select);
        QueryProcessor.Options options = QueryProcessor.Options.builder().schema(schema).distinct(select.distinct())
            .distinctColumns(distinctProjection).distinctExpressions(select.expressions()).orderBy(order)
            .fetchPercent(select.fetchPercent()).fetchWithTies(select.fetchWithTies()).limitCap(select.limitCap())
            .firstAlreadyRead(first).subqueryExecutor(subqueryExecutor).outerQualifiers(queryQualifiers)
            .qualifierColumnMapping(this.qualifierColumnMapping).unqualifiedColumnMapping(this.unqualifiedColumnMapping)
            .offset(select.offset()).windowPlan(windowPlan).orderByExpressions(orderByExpressions);
        this.qp = new QueryProcessor(reader, proj, effectiveResidual, select.limit(), options);
        this.current = qp.nextMatching();
        this.windowState = qp.windowState();
      }
      this.rowNum = 0;
    } catch (Exception e) {
      // A classified failure in the chain is a query-execution problem, such
      // as an invalid ORDER BY position, not a read failure.
      throw SqlExceptions.wrap("Failed to execute query", "Failed reading first parquet record", e);
    }
  }

  /**
   * Create a {@link JParqResultSet} from precomputed rows.
   *
   * @param tableName
   *          virtual table name to expose through metadata
   * @param tableSchema
   *          schema associated with the virtual table (may be {@code null})
   * @param tableCatalog
   *          catalog associated with the virtual table (may be {@code null})
   * @param columnLabels
   *          column labels returned to callers
   * @param sqlTypes
   *          SQL types corresponding to {@code columnLabels}
   * @param rows
   *          materialized row data backing the result set
   */
  JParqResultSet(String tableName, String tableSchema, String tableCatalog, List<String> columnLabels,
      List<Integer> sqlTypes, List<List<Object>> rows) {
    this.tableName = tableName;
    this.tableSchema = tableSchema;
    this.tableCatalog = tableCatalog;
    this.selectExpressions = List.of();
    this.subqueryExecutor = null;
    this.queryQualifiers = List.of();
    this.metadataSourceMappings = CorrelationMappings.of(List.of(), Map.of(), Map.of());
    this.qualifierColumnMapping = Map.of();
    this.unqualifiedColumnMapping = Map.of();
    this.columnOrder = new ArrayList<>(columnLabels);
    this.canonicalColumnNames = null;
    this.physicalColumnOrder = null;
    this.aggregateQuery = true;
    this.aggregateRows = rows == null ? new ArrayList<>() : new ArrayList<>(rows);
    this.aggregateInferredMetadata = new AggregateResultSetMetaData(columnLabels,
        sqlTypes == null ? List.of() : sqlTypes, tableName, tableSchema, tableCatalog, this.aggregateRows);
    this.aggregateOnRow = false;
    this.qp = null;
    this.current = null;
    this.projectionEvaluator = null;
    this.closed = false;
    this.rowNum = 0;
    this.lastWasNull = false;
    this.windowState = WindowState.empty();
  }

  /**
   * DISTINCT-filtered aggregate output with its ORDER BY key values.
   *
   * @param rows
   *          the surviving projected tuples in order
   * @param keys
   *          the surviving rows' ORDER BY key values, aligned with the rows
   */
  private record DistinctAggregateRows(List<List<Object>> rows, List<List<Object>> keys) {
  }

  /**
   * Applies DISTINCT to projected aggregate tuples and their ORDER BY key values
   * while preserving their ordering. The full output remains available for
   * metadata inference before row limits are applied.
   *
   * @param rows
   *          ordered aggregate output
   * @param keys
   *          the rows' ORDER BY key values, aligned with the rows; may be empty
   * @param distinct
   *          whether to remove duplicate projected tuples
   * @return the distinct rows and their aligned key values, or the original
   *         inputs without DISTINCT
   */
  private static DistinctAggregateRows distinctAggregateRows(List<List<Object>> rows, List<List<Object>> keys,
      boolean distinct) {
    if (!distinct) {
      return new DistinctAggregateRows(rows, keys);
    }
    List<List<Object>> output = new ArrayList<>();
    List<List<Object>> outputKeys = new ArrayList<>();
    Set<List<Object>> seen = new LinkedHashSet<>();
    for (int index = 0; index < rows.size(); index++) {
      if (seen.add(RelationalKeys.row(rows.get(index)))) {
        output.add(rows.get(index));
        outputKeys.add(index < keys.size() ? keys.get(index) : List.of());
      }
    }
    return new DistinctAggregateRows(output, outputKeys);
  }

  /**
   * Slices ordered distinct aggregate output using the 7.13 GR 6 and GR 7 row
   * limiting rules: the OFFSET removal runs first, the FETCH count or PERCENT
   * value bounds the window, WITH TIES retains the peers of the last retained row
   * under the sort specifications, and the non-standard LIMIT clause caps the
   * final window as a hard output limit.
   *
   * @param rows
   *          full ordered result after DISTINCT
   * @param sortKeys
   *          the rows' ORDER BY key values, aligned with the rows
   * @param select
   *          query supplying OFFSET, LIMIT, and the FETCH shape
   * @return a mutable list of the surviving rows
   */
  private static List<List<Object>> sliceAggregateRows(List<List<Object>> rows, List<List<Object>> sortKeys,
      SqlParser.Select select) {
    BiPredicate<List<Object>, List<Object>> peers = select.fetchWithTies() && !sortKeys.isEmpty()
        ? AggregateFunctions.peersPredicate(select.orderBy())
        : null;
    // The peer relation reads the ORDER BY key values, so the window scans the
    // aligned key list; the resulting bounds index the output rows.
    List<List<Object>> window = sortKeys.isEmpty() ? rows : sortKeys;
    FetchSlicer.Bounds bounds = FetchSlicer.bounds(window, select.offset(), select.limit(), select.limitCap(),
        select.fetchPercent(), select.fetchWithTies(), peers);
    return new ArrayList<>(rows.subList(bounds.start(), bounds.end()));
  }

  @Override
  public boolean next() throws SQLException {
    StatementTime.Scope timeScope = cancellation == null ? null : cancellation.statementTime().open();
    BoundParameters.Scope boundScope = BoundParameters.openFor(cancellation);
    try (timeScope; boundScope) {
      return nextRow();
    }
  }

  /**
   * Advances under the owning execution's datetime snapshot.
   *
   * @return whether a row is available
   * @throws SQLException
   *           if reading fails
   */
  private boolean nextRow() throws SQLException {
    ensureOpen();
    if (aggregateQuery) {
      if (aggregateRows == null || aggregateRows.isEmpty()) {
        aggregateOnRow = false;
        return false;
      }
      if (aggregateRowIndex + 1 >= aggregateRows.size()) {
        aggregateOnRow = false;
        return false;
      }
      aggregateRowIndex++;
      aggregateOnRow = true;
      rowNum = aggregateRowIndex + 1;
      return true;
    }
    try {
      if (rowNum == 0) {
        if (current == null) {
          return false;
        }
        rowNum = 1;
        return true;
      }
      current = qp.nextMatching();
      ensureOpen();
      if (current == null) {
        return false;
      }
      rowNum++;
      return true;
    } catch (Exception e) {
      try {
        close();
      } catch (SQLException closeException) {
        e.addSuppressed(closeException);
      }
      var canceledFailure = QueryCancellation.findCancellation(e);
      if (canceled || canceledFailure.isPresent()) {
        canceled = true;
        SQLException failure;
        if (canceledFailure.isPresent()) {
          failure = canceledFailure.get();
          if (failure != e) {
            for (Throwable suppressed : e.getSuppressed()) {
              failure.addSuppressed(suppressed);
            }
          }
        } else {
          failure = QueryCancellation.canceledException();
          failure.addSuppressed(e);
        }
        throw failure;
      }
      if (SqlExceptions.findSqlStateFailure(e) != null) {
        throw SqlExceptions.wrap(e.getMessage(), e);
      }
      if (e instanceof SQLException sqlException) {
        throw sqlException;
      }
      throw new SQLException(e);
    }
  }

  /**
   * Rejects access after closure or statement cancellation.
   *
   * @throws SQLException
   *           if the result set is closed or was canceled
   */
  private void ensureOpen() throws SQLException {
    if (cancellation != null) {
      try {
        cancellation.checkCanceled();
      } catch (SQLException exception) {
        close();
        throw exception;
      }
    }
    if (canceled) {
      throw QueryCancellation.canceledException();
    }
    if (closed) {
      throw new SQLException("ResultSet closed");
    }
  }

  /**
   * Transfers execution context ownership to this result.
   *
   * @param cancellation
   *          shared query cancellation state
   * @param context
   *          handle belonging to this result's function context
   */
  void setExecutionContext(QueryCancellation cancellation, SystemFunctions.ContextScope context) {
    this.cancellation = cancellation;
    this.systemContext = context;
  }

  /**
   * Cancels this result and shared nested queries before closing its input. An
   * in-flight next() throws when its current read returns, even if that read
   * reports no row.
   *
   * @throws SQLException
   *           if closing fails
   */
  public void cancel() throws SQLException {
    canceled = true;
    try {
      if (cancellation != null) {
        cancellation.cancel();
      }
    } finally {
      close();
    }
  }

  /**
   * Evaluates a projection while preserving SQLStates and diagnostic context.
   *
   * @param expression
   *          the projection to evaluate
   * @return the computed value, or null without an evaluator
   * @throws SQLException
   *           if projection evaluation fails
   */
  private Object evaluateProjection(Expression expression) throws SQLException {
    try {
      return projectionEvaluator == null ? null : projectionEvaluator.eval(expression, current);
    } catch (RuntimeException exception) {
      // Projections of correlated subqueries may carry private bindings,
      // rendered by the diagnostics below.
      throw SqlExceptions.wrap("Failed to evaluate projection " + expression + ": " + exception.getMessage(), exception,
          SqlExceptions::describe);
    }
  }

  /**
   * Converts grouped projections using their original declarations, before
   * aggregate operands were replaced with untyped evaluation slots.
   *
   * @param projected
   *          metadata derived from original expressions and source schema
   * @throws SQLException
   *           if a value cannot be represented by its declared type
   */
  private void coerceAggregateNumericValues(JParqResultSetMetaData projected) throws SQLException {
    List<NumericType> numericTypes = new ArrayList<>();
    for (int column = 1; column <= columnOrder.size(); column++) {
      numericTypes.add(projected.numericType(column));
    }
    for (int index = 0; index < aggregateRows.size(); index++) {
      List<Object> row = new ArrayList<>(aggregateRows.get(index));
      for (int column = 0; column < row.size(); column++) {
        NumericType numeric = numericTypes.get(column);
        if (numeric != null) {
          row.set(column, NumericExpressionTypes.convert(numeric, row.get(column)));
        }
      }
      aggregateRows.set(index, row);
    }
  }

  /**
   * Reads a value while preserving classified data errors at the JDBC boundary,
   * decoding stored fields with the scalar JDBC semantics.
   *
   * @param idx
   *          one-based column index
   * @return the projected value
   * @throws SQLException
   *           if reading or decoding fails
   */
  private Object value(int idx) throws SQLException {
    return value(idx, AvroCoercions::unwrap);
  }

  /**
   * Reads a value while preserving classified data errors at the JDBC boundary,
   * decoding stored fields with the supplied schema-aware decoder.
   *
   * @param idx
   *          one-based column index
   * @param decoder
   *          stored-field decoder applied to raw column values; evaluated
   *          projection expressions keep their engine evaluation semantics
   * @return the projected value
   * @throws SQLException
   *           if reading or decoding fails
   */
  private Object value(int idx, BiFunction<Object, Schema, Object> decoder) throws SQLException {
    StatementTime.Scope timeScope = cancellation == null ? null : cancellation.statementTime().open();
    BoundParameters.Scope boundScope = BoundParameters.openFor(cancellation);
    try (timeScope; boundScope) {
      Object value = readValue(idx, decoder);
      if (value instanceof TemporalInterval interval) {
        Optional<Schema> cached = intervalOutputSchemas.get(idx);
        if (cached == null) {
          Schema schema = getMetaData() instanceof AvroColumnMetadata metadata ? metadata.columnValueSchema(idx) : null;
          cached = Optional.ofNullable(schema);
          intervalOutputSchemas.put(idx, cached);
        }
        Schema declaration = cached.orElse(null);
        if (IntervalType.matches(declaration)) {
          return IntervalType.project(interval, declaration);
        }
      }
      return value;
    } catch (RuntimeException exception) {
      throw SqlExceptions.wrap("Failed to read column " + idx, exception);
    }
  }

  /**
   * Reads a projected value; the caller translates runtime conversion failures
   * into classified JDBC exceptions.
   *
   * @param idx
   *          one-based column index
   * @param decoder
   *          stored-field decoder applied to raw column values
   * @return the projected value
   * @throws SQLException
   *           if the column cannot be read
   */
  private Object readValue(int idx, BiFunction<Object, Schema, Object> decoder) throws SQLException {
    if (aggregateQuery) {
      if (!aggregateOnRow || aggregateRowIndex < 0) {
        throw new SQLException("Call next() before getting values");
      }
      List<List<Object>> rows = aggregateRows == null ? List.of() : aggregateRows;
      if (rows.isEmpty() || aggregateRowIndex >= rows.size()) {
        throw new SQLException("No aggregate rows available");
      }
      List<Object> row = rows.get(aggregateRowIndex);
      if (idx < 1 || idx > row.size()) {
        throw new SQLException("Unknown column index: " + idx);
      }
      Object v = row.get(idx - 1);

      lastWasNull = (v == null);
      return v;
    }
    if (current == null) {
      throw new SQLException("Call next() before getting values");
    }

    Expression projectionExpr = projectionExpression(idx);
    if (projectionExpr != null && !(projectionExpr instanceof Column)) {
      ensureProjectionEvaluator(current);
      Object computed = evaluateProjection(projectionExpr);

      lastWasNull = (computed == null);
      return computed;
    }

    Optional<Schema.Field> binding = materializedColumnBindings.get(idx);
    if (binding != null) {
      return readMaterializedColumn(binding.orElse(null), decoder);
    }

    // projection name (may be an alias/label)
    String projectedName = columnOrder.get(idx - 1);
    String canonical = canonicalColumnName(idx);
    String lookupName = canonical != null ? canonical : projectedName;
    var field = lookupName == null ? null : current.getSchema().getField(lookupName);

    // If the canonical name was not found, try the projected alias as a fallback
    if (field == null && projectedName != null && !projectedName.equals(lookupName)) {
      lookupName = projectedName;
      field = current.getSchema().getField(lookupName);
    }

    if (field == null) {
      if (projectionExpr instanceof Column columnExpr) {
        ensureProjectionEvaluator(current);
        Object computed = evaluateProjection(columnExpr);

        lastWasNull = (computed == null);
        return computed;
      }
      throw new SQLException("Unknown column in current schema: " + projectedName);
    }

    if (projectionExpr instanceof Column && field.getProp(MaterializedNames.SQL_LABEL) != null) {
      ensureProjectionEvaluator(current);
      try {
        String resolved = projectionEvaluator.resolveColumnName((Column) projectionExpr);
        Schema.Field bound = resolved == null ? null : current.getSchema().getField(resolved);
        materializedColumnBindings.put(idx, Optional.ofNullable(bound));
        return readMaterializedColumn(bound, decoder);
      } catch (RuntimeException exception) {
        throw SqlExceptions.wrap("Failed to bind projection " + projectionExpr + ": " + exception.getMessage(),
            exception);
      }
    }
    Object rawValue = current.get(lookupName);
    Object raw = decoder.apply(rawValue, field.schema());
    lastWasNull = (raw == null);
    return raw;
  }

  /**
   * Reads a previously validated column from the current materialized row.
   *
   * @param field
   *          bound field, or null for a hidden or unknown reference
   * @param decoder
   *          stored-field decoder applied to the raw field value
   * @return decoded current-row value, or null
   */
  private Object readMaterializedColumn(Schema.Field field, BiFunction<Object, Schema, Object> decoder) {
    Object decoded = field == null ? null : decoder.apply(current.get(field.pos()), field.schema());
    lastWasNull = decoded == null;
    return decoded;
  }

  /**
   * Reads a column retaining stored wall-clock fields inside ARRAY and MAP
   * values, for materialization into derived tables and CTEs so logical values
   * re-encode without host-zone normalization. Public JDBC access is unaffected
   * and keeps returning JDBC values inside containers.
   *
   * @param columnIndex
   *          one-based output column
   * @return decoded value, or null for SQL NULL
   * @throws SQLException
   *           if the column cannot be read
   */
  Object getObjectRetainingLocalFields(int columnIndex) throws SQLException {
    return readObject(columnIndex, RETAINING_DECODER);
  }

  /**
   * Reads a column with the supplied stored-field decoder, normalizing list
   * values the same way for every decoder.
   *
   * @param columnIndex
   *          one-based output column
   * @param decoder
   *          stored-field decoder applied to raw column values
   * @return decoded value, or null for SQL NULL
   * @throws SQLException
   *           if the column cannot be read
   */
  private Object readObject(int columnIndex, BiFunction<Object, Schema, Object> decoder) throws SQLException {
    Object value = value(columnIndex, decoder);
    return value instanceof List<?> ? JParqUtil.normalizeArrayValue(value) : value;
  }

  private Expression projectionExpression(int idx) {
    if (selectExpressions.isEmpty()) {
      return null;
    }
    int i = idx - 1;
    if (i >= 0 && i < selectExpressions.size()) {
      return selectExpressions.get(i);
    }
    return null;
  }

  /**
   * Translate projection column names to the canonical field names emitted by an
   * {@link JoinRecordReader} when joining multiple tables.
   *
   * @param select
   *          parsed SELECT statement supplying the projection expressions
   * @param physicalColumnOrder
   *          physical column names recorded during parsing (may be {@code null}
   *          or empty)
   * @param qualifierMapping
   *          mapping from qualifier to canonical column names provided by the
   *          join reader
   * @param unqualifiedMapping
   *          mapping for unqualified column references that remain unique across
   *          the join
   * @return a list containing canonical column names when available; otherwise
   *         the original {@code physicalColumnOrder}
   */
  private static List<String> canonicalizeProjection(SqlParser.Select select, List<String> physicalColumnOrder,
      Map<String, Map<String, String>> qualifierMapping, Map<String, String> unqualifiedMapping) {
    if (physicalColumnOrder == null || physicalColumnOrder.isEmpty()) {
      return physicalColumnOrder;
    }
    if ((qualifierMapping == null || qualifierMapping.isEmpty())
        && (unqualifiedMapping == null || unqualifiedMapping.isEmpty())) {
      return physicalColumnOrder;
    }
    List<String> canonical = new ArrayList<>(physicalColumnOrder);
    List<Expression> expressions = select.expressions();
    List<String> labels = select.labels();
    int expressionCount = expressions == null ? 0 : expressions.size();
    int limit = Math.min(canonical.size(), expressionCount);
    for (int i = 0; i < limit; i++) {
      Expression expr = expressions.get(i);
      if (expr instanceof Column column) {
        canonical.set(i, canonicalColumnName(column, canonical.get(i), qualifierMapping, unqualifiedMapping));
      }
      if (canonical.get(i) == null) {
        String fallback = null;
        if (labels != null && i < labels.size()) {
          fallback = labels.get(i);
        }
        if (fallback == null && expr != null) {
          fallback = expr.toString();
        }
        canonical.set(i, fallback);
      }
    }
    for (int i = 0; i < canonical.size(); i++) {
      if (canonical.get(i) == null && labels != null && i < labels.size()) {
        canonical.set(i, labels.get(i));
      }
      if (canonical.get(i) == null) {
        canonical.set(i, "column_" + i);
      }
    }
    return Collections.unmodifiableList(canonical);
  }

  /**
   * Build the list of columns participating in correlation lookups, extending any
   * available canonical names with projection labels to ensure aliases remain
   * addressable.
   *
   * <p>
   * Positions without a canonical name fall back to the label at the same
   * position: the labels list already carries the physical names appended for
   * residual evaluation, so the positional zip keeps every appended name bound to
   * itself. Deriving the fallback from a separately built physical column list
   * would misalign labels and canonical names whenever repeated projection labels
   * collapse in that list, corrupting source WHERE name binding (#353).
   * </p>
   *
   * @param canonicalColumns
   *          canonical column names if available, otherwise {@code null}
   * @param labels
   *          projection labels in display order
   * @return ordered list of correlation columns aligned with the projection
   */
  private static List<String> buildCorrelationColumns(List<String> canonicalColumns, List<String> labels) {
    if (labels != null && !labels.isEmpty()) {
      List<String> correlation = new ArrayList<>(labels.size());
      for (int i = 0; i < labels.size(); i++) {
        String canonical = canonicalColumns != null && i < canonicalColumns.size() ? canonicalColumns.get(i) : null;
        if (canonical == null || canonical.isBlank()) {
          canonical = labels.get(i);
        }
        correlation.add(canonical);
      }
      return correlation;
    }
    return canonicalColumns == null ? new ArrayList<>() : new ArrayList<>(canonicalColumns);
  }

  /**
   * Extends the unqualified mapping with projected correlation columns. Physical
   * names are registered under their declared schema key so quoted mixed-case
   * columns cannot claim the folded key of an unrelated lowercase column.
   *
   * @param baseMapping
   *          normalized unqualified mapping provided by the reader, or null
   * @param correlationColumns
   *          projected labels and physical names to make addressable, or null
   * @param schema
   *          source schema used to resolve declared lookup keys, or null
   * @return the enriched unqualified mapping
   */
  private static Map<String, String> enrichUnqualifiedMapping(Map<String, String> baseMapping,
      List<String> correlationColumns, Schema schema) {
    if (correlationColumns == null || correlationColumns.isEmpty()) {
      return baseMapping == null ? Map.of() : baseMapping;
    }
    Map<String, String> enriched = new HashMap<>();
    if (baseMapping != null) {
      enriched.putAll(baseMapping);
    }
    for (String column : correlationColumns) {
      if (column == null || column.isBlank()) {
        continue;
      }
      String folded = Identifier.lookupKey(column);
      Schema.Field field = schema == null ? null : schema.getField(column);
      if (field != null) {
        String declared = MaterializedNames.lookupKey(field);
        enriched.putIfAbsent(declared, column);
        // A quoted mixed-case name such as "X" (Q:X) must not claim the folded
        // key U:x of an unrelated lowercase column; a quoted lowercase name may
        // keep its folded key for correlated lookups.
        if (folded != null && !folded.equals(declared)
            && !declared.equals(ColumnMappingUtil.alternativeColumnKey(folded))) {
          continue;
        }
      }
      if (folded != null) {
        enriched.putIfAbsent(folded, column);
      }
    }
    return Map.copyOf(enriched);
  }

  /**
   * Resolve the canonical column name for a single projection entry.
   *
   * @param column
   *          the column expression containing optional qualifier metadata
   * @param currentValue
   *          the existing physical column name discovered during parsing
   * @param qualifierMapping
   *          mapping from qualifier to canonical column names
   * @param unqualifiedMapping
   *          mapping for columns that remain unique without a qualifier
   * @return the canonical column name if available, otherwise the best known
   *         fallback
   */
  private static String canonicalColumnName(Column column, String currentValue,
      Map<String, Map<String, String>> qualifierMapping, Map<String, String> unqualifiedMapping) {
    String columnName = column.getColumnName();
    return ColumnMappingUtil.canonicalOrderColumn(columnName, resolveQualifier(column), qualifierMapping,
        unqualifiedMapping, currentValue == null ? columnName : currentValue);
  }

  /**
   * Resolve the canonical column name used internally for schema lookups.
   *
   * @param index
   *          1-based column index requested by the caller
   * @return the canonical column name when known, otherwise {@code null}
   */
  private String canonicalColumnName(int index) {
    return ColumnNameLookup.canonicalName(canonicalColumnNames, physicalColumnOrder, columnOrder, index);
  }

  /**
   * Determine the columns participating in DISTINCT evaluation for the supplied
   * select statement.
   *
   * @param select
   *          select statement to inspect
   * @return list of column names or {@code null} when DISTINCT should consider
   *         the full projection
   */
  private static List<String> resolveDistinctColumns(SqlParser.Select select) {
    if (select == null) {
      return null;
    }
    List<String> columns = select.columnNames();
    if (columns == null || columns.isEmpty()) {
      return null;
    }
    if (columns.size() == 1 && "*".equals(columns.getFirst())) {
      return null;
    }
    return columns;
  }

  /**
   * Extract expressions from the SELECT list that may be referenced by ORDER BY
   * aliases.
   *
   * <p>
   * All projection expressions are captured so aliases that simply rename a
   * column are treated the same way as aliases referencing computed expressions.
   * This allows ORDER BY clauses to consistently evaluate aliases even when the
   * underlying column name changes after canonicalization (e.g. within joins).
   * The associated physical column name is also registered to provide a fallback
   * for parser stages that rewrite the ORDER BY reference to the original column.
   * </p>
   *
   * @param select
   *          select statement providing projection labels and expressions
   * @param physicalColumnOrder
   *          physical column names corresponding to the projection entries;
   *          {@code null} when unavailable
   * @return mapping of projection label to the corresponding expression; empty
   *         when no computed expressions are present
   */
  private static Map<String, Expression> extractOrderByExpressions(SqlParser.Select select,
      List<String> physicalColumnOrder) {
    if (select == null || select.expressions() == null || select.expressions().isEmpty()) {
      return Map.of();
    }
    List<Expression> expressions = select.expressions();
    List<String> labels = select.labels();
    int size = Math.min(expressions.size(), labels.size());
    Map<String, Expression> mapping = new HashMap<>();
    for (int i = 0; i < size; i++) {
      Expression expression = expressions.get(i);
      String label = labels.get(i);
      final String physical = getPhysicalColumnName(physicalColumnOrder, i);
      if (expression == null) {
        continue;
      }
      if (label == null || label.isBlank()) {
        label = null;
      }
      if (label != null) {
        mapping.putIfAbsent(label, expression);
      }
      if (physical != null && !physical.isBlank()) {
        mapping.putIfAbsent(physical, expression);
      }
    }
    return mapping.isEmpty() ? Map.of() : Map.copyOf(mapping);
  }

  /**
   * Retrieves the physical column name at the specified index from the order
   * list.
   *
   * @param order
   *          list of physical column names; may be {@code null}
   * @param index
   *          the zero-based index of the column to retrieve
   * @return the physical column name at the given index, or {@code null} if the
   *         order list is {@code null}, empty, or the index is out of bounds
   */
  private static String getPhysicalColumnName(List<String> order, int index) {
    if (order == null || order.isEmpty() || index >= order.size()) {
      return null;
    }
    return order.get(index);
  }

  /**
   * Remove predicates that reference qualifiers not available to the current
   * query scope.
   *
   * @param expression
   *          the predicate expression to prune (may be {@code null})
   * @param availableQualifiers
   *          qualifiers that remain valid for the current reader
   * @return the pruned expression or {@code null} if no predicates remain
   */
  private static Expression pruneUnavailableQualifiers(Expression expression, Set<String> availableQualifiers) {
    if (expression == null) {
      return null;
    }
    Set<String> qualifiers = (availableQualifiers == null) ? Set.of() : availableQualifiers;
    return pruneExpression(expression, qualifiers);
  }

  /**
   * Recursively prune predicates referencing unavailable qualifiers while
   * preserving the structure of AND/parenthesized expressions when possible.
   *
   * @param expression
   *          expression to inspect
   * @param availableQualifiers
   *          normalized qualifiers that remain accessible
   * @return pruned expression or {@code null} when the predicate cannot be
   *         satisfied
   */
  private static Expression pruneExpression(Expression expression, Set<String> availableQualifiers) {
    switch (expression) {
      case null -> {
        return null;
      }
      case AndExpression andExpression -> {
        Expression left = pruneExpression(andExpression.getLeftExpression(), availableQualifiers);
        Expression right = pruneExpression(andExpression.getRightExpression(), availableQualifiers);
        if (left == null) {
          return right;
        }
        if (right == null) {
          return left;
        }
        andExpression.setLeftExpression(left);
        andExpression.setRightExpression(right);
        return andExpression;
      }
      case ParenthesedExpressionList<?> parenthesizedExpressionList -> {
        if (parenthesizedExpressionList.size() == 1) {
          Expression inner = pruneExpression((Expression) parenthesizedExpressionList.getFirst(), availableQualifiers);
          if (inner == null) {
            return null;
          }
          ParenthesedExpressionList<Expression> rewritten = new ParenthesedExpressionList<>();
          rewritten.add(inner);
          return rewritten;
        }
      }
      default -> {
      }
    }
    if (LegacyParenthesisSupport.isLegacyParenthesis(expression)) {
      Expression inner = LegacyParenthesisSupport.extract(expression);
      if (inner == null) {
        return null;
      }
      Expression pruned = pruneExpression(inner, availableQualifiers);
      if (pruned == null) {
        return null;
      }
      LegacyParenthesisSupport.replace(expression, pruned);
      return expression;
    }
    Set<String> qualifiersInExpression = collectQualifiers(expression);
    if (qualifiersInExpression.isEmpty()) {
      return expression;
    }
    for (String qualifier : qualifiersInExpression) {
      String alternative = ColumnMappingUtil.alternativeColumnKey(qualifier);
      if (!availableQualifiers.contains(qualifier)
          && (alternative == null || !availableQualifiers.contains(alternative))) {
        return null;
      }
    }
    return expression;
  }

  /**
   * Collect qualifiers referenced by the supplied expression.
   *
   * @param expression
   *          expression to analyse
   * @return set of normalized qualifiers referenced within the expression
   */
  private static Set<String> collectQualifiers(Expression expression) {
    if (expression == null) {
      return Set.of();
    }
    Set<String> qualifiers = new LinkedHashSet<>();
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Column column, S context) {
        String qualifier = resolveQualifier(column);
        if (qualifier != null) {
          String normalized = Identifier.lookupKey(qualifier);
          if (normalized != null) {
            qualifiers.add(normalized);
          }
        }
        return super.visit(column, context);
      }
    });
    return qualifiers;
  }

  /**
   * Extract the effective qualifier for a {@link Column}, preferring an explicit
   * alias over the table name when available.
   *
   * @param column
   *          column expression to inspect
   * @return the qualifier string or {@code null} if none exists
   */
  private static String resolveQualifier(Column column) {
    Table table = column.getTable();
    if (table == null) {
      return null;
    }
    if (table.getAlias() != null && table.getAlias().getName() != null && !table.getAlias().getName().isBlank()) {
      return table.getAlias().getName();
    }
    if (table.getName() != null && !table.getName().isBlank()) {
      return table.getName();
    }
    return null;
  }

  private void ensureProjectionEvaluator(GenericRecord record) {
    if (projectionEvaluator == null && record != null && !selectExpressions.isEmpty()) {
      CorrelationMappings mappings = new CorrelationMappings(queryQualifiers, qualifierColumnMapping,
          unqualifiedColumnMapping, qualifierColumnMapping);
      projectionEvaluator = new ValueExpressionEvaluator(record.getSchema(), subqueryExecutor, mappings, windowState);
    }
  }

  @Override
  public int findColumn(String label) throws SQLException {
    Map<String, Integer> index = new LinkedHashMap<>();
    int columnCount = columnOrder.size();
    for (int i = 0; i < columnCount; i++) {
      addIndexKey(index, valueAt(canonicalColumnNames, i), i + 1);
      addIndexKey(index, valueAt(physicalColumnOrder, i), i + 1);
      addIndexKey(index, valueAt(columnOrder, i), i + 1);
    }
    String normalized = Identifier.lookupKey(label);
    if (normalized != null) {
      Integer mapped = index.get(normalized);
      if (mapped != null) {
        return mapped;
      }
    }
    Identifier labelId = Identifier.of(label);
    String labelText = labelId == null ? label : labelId.text();
    for (int i = 0; i < columnOrder.size(); i++) {
      String candidate = columnOrder.get(i);
      Schema.Field field = metadataSchema == null || !selectExpressions.isEmpty()
          ? null
          : metadataSchema.getField(candidate);
      if (field != null) {
        candidate = MaterializedNames.sqlLabel(field);
      }
      Identifier candidateId = Identifier.of(candidate);
      String candidateText = candidateId == null ? candidate : candidateId.text();
      if (candidate.equals(label) || candidateText.equals(labelText)) {
        return i + 1;
      }
    }
    throw new SQLException("Unknown column: " + label);
  }

  private void addIndexKey(Map<String, Integer> index, String name, int position) {
    if (name == null || name.isBlank()) {
      return;
    }
    String key = lookupKeyFromSchema(name);
    if (key == null || key.isEmpty()) {
      key = Identifier.lookupKey(name);
    }
    if (key != null && !key.isEmpty()) {
      index.putIfAbsent(key, position);
    }
  }

  private String lookupKeyFromSchema(String name) {
    if (current == null || name == null || name.isBlank()) {
      return null;
    }
    Schema schema = current.getSchema();
    if (schema == null || schema.getFields() == null) {
      return null;
    }
    Schema.Field field = schema.getField(name);
    if (field == null) {
      return null;
    }
    String key = field.getProp(MaterializedNames.LOOKUP_KEY);
    if (key == null || key.isBlank()) {
      return null;
    }
    return key;
  }

  private static String valueAt(List<String> values, int index) {
    if (values == null || index < 0 || index >= values.size()) {
      return null;
    }
    String value = values.get(index);
    if (value == null || value.isBlank()) {
      return null;
    }
    return value;
  }

  /**
   * Supplies the planned schema when no record was available to establish
   * metadata, including wildcard column labels for empty results.
   *
   * @param schema
   *          the source schema, including for empty results
   * @throws SQLException
   *           if a grouped value cannot be represented by its declared type
   */
  void setMetadataSchema(Schema schema) throws SQLException {
    if (metadataSchema == null) {
      metadataSchema = schema;
    }
    if (aggregateQuery) {
      coerceAggregateNumericValues(new JParqResultSetMetaData(metadataSchema, columnOrder, physicalColumnOrder,
          canonicalColumnNames, tableName, tableSchema, tableCatalog, selectExpressions, metadataSourceMappings)
          .withScalarProjectionSchemas(subqueryExecutor::projectionSchema)
          .withScalarResultSchemas(subqueryExecutor::projectionResultSchema)
          .withScalarNumericTypes(subqueryExecutor::projectionNumericType));
      aggregateMetadata = null;
    }
    if (!aggregateQuery && columnOrder.isEmpty() && selectExpressions.isEmpty() && schema != null) {
      for (Schema.Field field : schema.getFields()) {
        if (MaterializedNames.isVisible(field)) {
          columnOrder.add(field.name());
        }
      }
    }
  }

  @Override
  public ResultSetMetaData getMetaData() throws SQLException {
    if (aggregateQuery) {
      if (aggregateMetadata == null) {
        aggregateMetadata = new AggregateResultSetMetaData(aggregateInferredMetadata);
        aggregateMetadata
            .retainExpressionTypes(new JParqResultSetMetaData(metadataSchema, columnOrder, physicalColumnOrder,
                canonicalColumnNames, tableName, tableSchema, tableCatalog, selectExpressions, metadataSourceMappings)
                .withScalarProjectionSchemas(subqueryExecutor::projectionSchema)
                .withScalarResultSchemas(subqueryExecutor::projectionResultSchema)
                .withScalarNumericTypes(subqueryExecutor::projectionNumericType));
      }
      return aggregateMetadata;
    }
    var normalized = ParquetSchemas.normalizeStringTypes(metadataSchema);
    return new JParqResultSetMetaData(normalized, columnOrder, physicalColumnOrder, canonicalColumnNames, tableName,
        tableSchema, tableCatalog, selectExpressions, metadataSourceMappings)
        .withScalarProjectionSchemas(subqueryExecutor::projectionSchema)
        .withScalarResultSchemas(subqueryExecutor::projectionResultSchema)
        .withScalarNumericTypes(subqueryExecutor::projectionNumericType);
  }

  @SuppressWarnings("PMD.EmptyCatchBlock")
  @Override
  public void close() throws SQLException {
    closed = true;
    if (!resourcesClosed.compareAndSet(false, true)) {
      return;
    }
    var context = systemContext;
    try (context; subqueryExecutor) {
      if (qp != null) {
        qp.close();
      }
    } catch (Exception ignore) {
      // intentionally ignored
    }
  }

  @Override
  public boolean wasNull() {
    return lastWasNull;
  }

  @Override
  public String getString(int columnIndex) throws SQLException {
    Object v = value(columnIndex);
    switch (v) {
      case null -> {
        return null;
      }
      case byte[] bytes -> {
        return sqlText(bytes);
      }
      case Object[] objects -> {
        return sqlText(objects);
      }
      case OffsetDateTime timestamp -> {
        return SqlText.cast(timestamp);
      }
      case OffsetTime time -> {
        return SqlText.cast(time);
      }
      case Time time -> {
        return SqlText.cast(time);
      }
      case LocalTime local -> {
        return SqlText.cast(local);
      }
      case List<?> values -> {
        return sqlText(values);
      }
      case ByteBuffer buffer -> {
        return sqlText(buffer);
      }
      default -> {
      }
    }
    return v.toString();
  }

  @Override
  public String getString(String columnLabel) throws SQLException {
    return getString(findColumn(columnLabel));
  }

  /**
   * Renders an ARRAY through the shared SQL text form, converting invalid binary
   * elements into the SQLDataException (SQLState 22021) a JDBC getter must throw.
   *
   * @param value
   *          array elements
   * @return bracketed element text
   * @throws SQLException
   *           if an element is not valid UTF-8, with SQLState 22021
   */
  private static String sqlText(Object value) throws SQLException {
    try {
      return SqlText.cast(value);
    } catch (IllegalArgumentException failure) {
      if (failure.getCause() instanceof SQLException sql) {
        throw sql;
      }
      throw failure;
    }
  }

  /**
   * Returns the column value as a boolean, converting booleans, numbers, and
   * boolean text using the shared CAST rules plus the JDBC '1' and '0' forms.
   *
   * @param columnIndex
   *          one-based column index
   * @return true for TRUE, non-zero numbers, and the true text forms ('t', 'yes',
   *         'y', '1', 'true' ignoring case and leading or trailing characters
   *         with code point U+0020 or below); false for FALSE, zero numbers,
   *         blank text, the false text forms ('f', 'no', 'n', '0', 'false'
   *         ignoring case and the same characters), and SQL NULL, with
   *         {@code wasNull()} returning true
   * @throws SQLException
   *           if column access fails or the value cannot be converted, with
   *           SQLState 22018
   */
  @Override
  public boolean getBoolean(int columnIndex) throws SQLException {
    Object v = value(columnIndex);
    if (v == null) {
      return false;
    }
    try {
      return JdbcConversions.jdbcBoolean(v);
    } catch (IllegalArgumentException exception) {
      throw SqlExceptions.wrap(
          "Cannot read column " + columnIndex + " ('" + conversionColumnLabel(columnIndex) + "') as BOOLEAN",
          exception);
    }
  }

  @Override
  public boolean getBoolean(String columnLabel) throws SQLException {
    return getBoolean(findColumn(columnLabel));
  }

  @Override
  public byte getByte(int columnIndex) throws SQLException {
    Number number = numericValue(columnIndex, NumericCastTarget.TINYINT);
    return number == null ? 0 : number.byteValue();
  }

  @Override
  public byte getByte(String columnLabel) throws SQLException {
    return getByte(findColumn(columnLabel));
  }

  @Override
  public short getShort(int columnIndex) throws SQLException {
    Number number = numericValue(columnIndex, NumericCastTarget.SMALLINT);
    return number == null ? 0 : number.shortValue();
  }

  @Override
  public short getShort(String columnLabel) throws SQLException {
    return getShort(findColumn(columnLabel));
  }

  @Override
  public int getInt(int columnIndex) throws SQLException {
    Number number = numericValue(columnIndex, NumericCastTarget.INTEGER);
    return number == null ? 0 : number.intValue();
  }

  @Override
  public int getInt(String columnLabel) throws SQLException {
    return getInt(findColumn(columnLabel));
  }

  @Override
  public long getLong(int columnIndex) throws SQLException {
    Number number = numericValue(columnIndex, NumericCastTarget.BIGINT);
    return number == null ? 0 : number.longValue();
  }

  @Override
  public long getLong(String columnLabel) throws SQLException {
    return getLong(findColumn(columnLabel));
  }

  @Override
  public float getFloat(int columnIndex) throws SQLException {
    Number number = numericValue(columnIndex, NumericCastTarget.REAL);
    return number == null ? 0f : number.floatValue();
  }

  @Override
  public float getFloat(String columnLabel) throws SQLException {
    return getFloat(findColumn(columnLabel));
  }

  @Override
  public double getDouble(int columnIndex) throws SQLException {
    Number number = numericValue(columnIndex, NumericCastTarget.DOUBLE);
    return number == null ? 0d : number.doubleValue();
  }

  @Override
  public double getDouble(String columnLabel) throws SQLException {
    return getDouble(findColumn(columnLabel));
  }

  /**
   * Converts numbers, booleans, and numeric text using CAST rules, applying the
   * shared range checks to native numbers as well as to text.
   *
   * @param columnIndex
   *          the one-based column index
   * @param target
   *          the requested numeric type
   * @return the native or converted number, or null for SQL NULL
   * @throws SQLException
   *           if column access fails, conversion is invalid (22018), or the value
   *           exceeds the target range (22003)
   */
  private Number numericValue(int columnIndex, NumericCastTarget target) throws SQLException {
    Object input = value(columnIndex);
    if (input == null) {
      return null;
    }
    try {
      if (input instanceof Number number) {
        return JdbcConversions.jdbcNumeric(number, target);
      }
      return NumericCasts.convert(input, target, target.name());
    } catch (IllegalArgumentException exception) {
      throw SqlExceptions.wrap(
          "Cannot read column " + columnIndex + " ('" + conversionColumnLabel(columnIndex) + "') as " + target,
          exception);
    }
  }

  /**
   * Looks up a bounded, redacted metadata label without hiding a conversion
   * error.
   *
   * @param columnIndex
   *          the one-based column index
   * @return the diagnostic label, or "?" if metadata cannot supply one
   */
  private String conversionColumnLabel(int columnIndex) {
    try {
      ResultSetMetaData metadata = getMetaData();
      String label = columnIndex > 0 && columnIndex <= metadata.getColumnCount()
          ? metadata.getColumnLabel(columnIndex)
          : "?";
      return SqlExceptions.diagnosticValue(SqlExceptions.describe(label));
    } catch (SQLException | RuntimeException exception) {
      return "?";
    }
  }

  /**
   * Returns the column value as a decimal, converting numbers, booleans, and
   * numeric text using the shared CAST rules.
   *
   * @param columnIndex
   *          one-based column index
   * @return the decimal value, with booleans represented as zero or one, or null
   *         for SQL NULL
   * @throws SQLException
   *           if column access fails or the value is not numeric, with SQLState
   *           22018
   */
  @Override
  public BigDecimal getBigDecimal(int columnIndex) throws SQLException {
    Object v = value(columnIndex);
    if (v == null) {
      return null;
    }
    if (v instanceof BigDecimal decimal) {
      return decimal;
    }
    try {
      return NumericCasts.toBigDecimal(v);
    } catch (IllegalArgumentException exception) {
      throw SqlExceptions.wrap(
          "Cannot read column " + columnIndex + " ('" + conversionColumnLabel(columnIndex) + "') as DECIMAL",
          exception);
    }
  }

  @Override
  public BigDecimal getBigDecimal(String columnLabel) throws SQLException {
    return getBigDecimal(findColumn(columnLabel));
  }

  /**
   * Returns a detached BLOB containing the column's binary bytes.
   *
   * @param columnIndex
   *          one-based column position
   * @return independent BLOB, or null for SQL NULL
   * @throws SQLException
   *           if the column is unavailable or is not binary (22005)
   */
  @Override
  public Blob getBlob(int columnIndex) throws SQLException {
    Object raw = value(columnIndex);
    if (raw == null) {
      return null;
    }
    if (raw instanceof byte[] bytes) {
      return new SerialBlob(bytes);
    }
    throw new SQLDataException("Cannot convert nonbinary column to BLOB", "22005");
  }

  /**
   * Returns a detached BLOB by its SQL column label.
   *
   * @param columnLabel
   *          SQL column label
   * @return independent BLOB, or null for SQL NULL
   * @throws SQLException
   *           if the column is unavailable or is not binary (22005)
   */
  @Override
  public Blob getBlob(String columnLabel) throws SQLException {
    return getBlob(findColumn(columnLabel));
  }

  @Override
  public byte[] getBytes(String columnLabel) throws SQLException {
    return getBytes(findColumn(columnLabel));
  }

  /**
   * Returns the column's binary bytes, converting text to UTF-8 bytes.
   *
   * @param columnIndex
   *          one-based column index
   * @return the binary bytes, or null for SQL NULL
   * @throws SQLException
   *           if column access fails or the value cannot be converted to binary,
   *           with SQLState 22018
   */
  @Override
  public byte[] getBytes(int columnIndex) throws SQLException {
    Object v = value(columnIndex);
    if (v == null) {
      return null;
    }
    if (v instanceof byte[] bytes) {
      return bytes;
    }
    try {
      return JdbcConversions.toBytes(v);
    } catch (IllegalArgumentException exception) {
      throw SqlExceptions.wrap(
          "Cannot read column " + columnIndex + " ('" + conversionColumnLabel(columnIndex) + "') as BINARY", exception);
    }
  }

  /**
   * Returns the JVM-local date, converting offset timestamp instants first.
   *
   * @param columnIndex
   *          one-based column index
   * @return JDBC date, or null for SQL NULL
   * @throws SQLException
   *           if the value is unavailable or cannot be converted to DATE, with
   *           SQLState 22007 for an invalid format or 22008 for out-of-range
   *           fields
   */
  @Override
  public Date getDate(int columnIndex) throws SQLException {
    return convertDate(value(columnIndex), columnIndex);
  }

  /**
   * Returns the date by column label, delegating to the index-based getter.
   *
   * @param columnLabel
   *          the SQL label of the column
   * @return JDBC date, or null for SQL NULL
   * @throws SQLException
   *           if the label is not a column of this result set or the value cannot
   *           be converted to DATE
   */
  @Override
  public Date getDate(String columnLabel) throws SQLException {
    return getDate(findColumn(columnLabel));
  }

  /**
   * Returns the date constructed in the supplied calendar's time zone, as the
   * JDBC specification requires when the stored value carries no time zone
   * information (#356): only the calendar's time zone applies, its calendar
   * system and leniency are ignored, so a Buddhist or Japanese calendar in UTC
   * behaves like a Gregorian one. Values that carry a time of day, such as
   * TIMESTAMP columns, contribute only their calendar date, so the result is
   * always anchored at midnight in the target zone through the legacy calendar
   * classes, and a null or default-time-zone calendar reproduces the plain getter
   * exactly for DATE columns, including dates before the Gregorian cutover and BC
   * dates. Values that carry their own time zone, such as TIMESTAMP WITH TIME
   * ZONE, are returned unchanged because the calendar only applies to values that
   * store no time zone information.
   *
   * @param columnIndex
   *          one-based column index
   * @param cal
   *          the calendar supplying the time zone, or {@code null} for the JVM
   *          default time zone
   * @return JDBC date, or null for SQL NULL
   * @throws SQLException
   *           if the value is unavailable or cannot be converted to DATE
   */
  @Override
  public Date getDate(int columnIndex, Calendar cal) throws SQLException {
    Object v = value(columnIndex);
    if (v == null) {
      return null;
    }
    if (carriesTimeZone(v)) {
      return convertDate(v, columnIndex);
    }
    return new Date(reanchor(convertDate(v, columnIndex), cal, REANCHOR_DATE_FIELDS));
  }

  /**
   * Returns the date by column label, constructed in the supplied calendar's time
   * zone, delegating to the index-based getter (#356).
   *
   * @param columnLabel
   *          the SQL label of the column
   * @param cal
   *          the calendar supplying the time zone, or {@code null} for the JVM
   *          default time zone
   * @return JDBC date, or null for SQL NULL
   * @throws SQLException
   *           if the label is not a column of this result set or the value cannot
   *           be converted to DATE
   */
  @Override
  public Date getDate(String columnLabel, Calendar cal) throws SQLException {
    return getDate(findColumn(columnLabel), cal);
  }

  /**
   * Returns the value as JDBC TIME anchored at 1970-01-01; timestamp, local
   * timestamp, local time, string and numeric values contribute their clock
   * fields as-is. Offset timestamps and offset times are converted at the same
   * instant to the current SQL session displacement, like CAST(... AS TIME) and
   * getObject(..., Time.class), before their clock fields are read (#357). The
   * conversion runs under the owning execution's datetime snapshot, so changing
   * the JVM default zone after execution cannot shift the displacement used for
   * the conversion.
   *
   * @param columnIndex
   *          one-based column index
   * @return JDBC time, or null for SQL NULL
   * @throws SQLException
   *           if the value is unavailable or cannot be converted to TIME, with
   *           SQLState 22007 for an invalid format or 22008 for out-of-range
   *           fields
   */
  @Override
  public Time getTime(int columnIndex) throws SQLException {
    StatementTime.Scope timeScope = cancellation == null ? null : cancellation.statementTime().open();
    BoundParameters.Scope boundScope = BoundParameters.openFor(cancellation);
    try (timeScope; boundScope) {
      return convertTime(value(columnIndex), columnIndex);
    }
  }

  /**
   * Returns the time by column label, delegating to the index-based getter.
   *
   * @param columnLabel
   *          the SQL label of the column
   * @return JDBC time, or null for SQL NULL
   * @throws SQLException
   *           if the label is not a column of this result set or the value cannot
   *           be converted to TIME
   */
  @Override
  public Time getTime(String columnLabel) throws SQLException {
    return getTime(findColumn(columnLabel));
  }

  /**
   * Returns the time whose millisecond value is constructed in the supplied
   * calendar's time zone, as the JDBC specification requires when the stored
   * value carries no time zone information (#356): only the calendar's time zone
   * applies, its calendar system and leniency are ignored, so a Buddhist or
   * Japanese calendar in UTC behaves like a Gregorian one. The clock fields and
   * milliseconds are those of {@link #getTime(int)}, anchored at 1970-01-01 in
   * the target zone through the legacy calendar classes, so a null or
   * default-time-zone calendar reproduces the plain getter exactly. Values that
   * carry their own time zone, such as TIME WITH TIME ZONE, are converted exactly
   * as by {@link #getTime(int)}; the calendar is ignored because it only applies
   * to values that store no time zone information.
   *
   * @param columnIndex
   *          one-based column index
   * @param cal
   *          the calendar supplying the time zone, or {@code null} for the JVM
   *          default time zone
   * @return JDBC time, or null for SQL NULL
   * @throws SQLException
   *           if the value is unavailable or cannot be converted to TIME
   */
  @Override
  public Time getTime(int columnIndex, Calendar cal) throws SQLException {
    StatementTime.Scope timeScope = cancellation == null ? null : cancellation.statementTime().open();
    BoundParameters.Scope boundScope = BoundParameters.openFor(cancellation);
    try (timeScope; boundScope) {
      Object v = value(columnIndex);
      if (v == null) {
        return null;
      }
      if (carriesTimeZone(v)) {
        return convertTime(v, columnIndex);
      }
      return new Time(reanchor(convertTime(v, columnIndex), cal, REANCHOR_TEMPORAL_FIELDS));
    }
  }

  /**
   * Returns the time by column label, constructed in the supplied calendar's time
   * zone, delegating to the index-based getter (#356).
   *
   * @param columnLabel
   *          the SQL label of the column
   * @param cal
   *          the calendar supplying the time zone, or {@code null} for the JVM
   *          default time zone
   * @return JDBC time, or null for SQL NULL
   * @throws SQLException
   *           if the label is not a column of this result set or the value cannot
   *           be converted to TIME
   */
  @Override
  public Time getTime(String columnLabel, Calendar cal) throws SQLException {
    return getTime(findColumn(columnLabel), cal);
  }

  /**
   * Returns the JVM-local timestamp, converting offset timestamp instants first.
   *
   * @param columnIndex
   *          one-based column index
   * @return JDBC timestamp, or null for SQL NULL
   * @throws SQLException
   *           if the value is unavailable or cannot be converted to TIMESTAMP,
   *           with SQLState 22007 for an invalid format or 22008 for out-of-range
   *           fields
   */
  @Override
  public Timestamp getTimestamp(int columnIndex) throws SQLException {
    return convertTimestamp(value(columnIndex), columnIndex);
  }

  /**
   * Returns the timestamp by column label, delegating to the index-based getter.
   *
   * @param columnLabel
   *          the SQL label of the column
   * @return JDBC timestamp, or null for SQL NULL
   * @throws SQLException
   *           if the label is not a column of this result set or the value cannot
   *           be converted to TIMESTAMP
   */
  @Override
  public Timestamp getTimestamp(String columnLabel) throws SQLException {
    return getTimestamp(findColumn(columnLabel));
  }

  /**
   * Returns the timestamp whose instant is constructed in the supplied calendar's
   * time zone, as the JDBC specification requires when the stored value carries
   * no time zone information (#356): only the calendar's time zone applies, its
   * calendar system and leniency are ignored, so a Buddhist or Japanese calendar
   * in UTC behaves like a Gregorian one and a strict calendar does not raise an
   * unchecked exception in a DST gap. The timestamp fields and nanoseconds are
   * those of {@link #getTimestamp(int)}, re-anchored in the target zone through
   * the legacy calendar classes, so a null or default-time-zone calendar
   * reproduces the plain getter exactly, including dates before the Gregorian
   * cutover and BC timestamps. When a wall-clock time occurs twice during a DST
   * fall-back transition, the ambiguity resolves to the later instant in standard
   * time, for example 2024-11-03 01:30:00 in a New York calendar becomes 06:30Z
   * (EST) rather than 05:30Z (EDT). Values that carry their own time zone, such
   * as TIMESTAMP WITH TIME ZONE, are returned unchanged because the calendar only
   * applies to values that store no time zone information.
   *
   * @param columnIndex
   *          one-based column index
   * @param cal
   *          the calendar supplying the time zone, or {@code null} for the JVM
   *          default time zone
   * @return JDBC timestamp, or null for SQL NULL
   * @throws SQLException
   *           if the value is unavailable or cannot be converted to TIMESTAMP
   */
  @Override
  public Timestamp getTimestamp(int columnIndex, Calendar cal) throws SQLException {
    Object v = value(columnIndex);
    if (v == null) {
      return null;
    }
    if (carriesTimeZone(v)) {
      return convertTimestamp(v, columnIndex);
    }
    Timestamp plain = convertTimestamp(v, columnIndex);
    Timestamp adjusted = new Timestamp(reanchor(plain, cal, REANCHOR_TEMPORAL_FIELDS));
    adjusted.setNanos(plain.getNanos());
    return adjusted;
  }

  /**
   * Returns the timestamp by column label, constructed in the supplied calendar's
   * time zone, delegating to the index-based getter (#356).
   *
   * @param columnLabel
   *          the SQL label of the column
   * @param cal
   *          the calendar supplying the time zone, or {@code null} for the JVM
   *          default time zone
   * @return JDBC timestamp, or null for SQL NULL
   * @throws SQLException
   *           if the label is not a column of this result set or the value cannot
   *           be converted to TIMESTAMP
   */
  @Override
  public Timestamp getTimestamp(String columnLabel, Calendar cal) throws SQLException {
    return getTimestamp(findColumn(columnLabel), cal);
  }

  /**
   * Converts a raw column value to JDBC DATE without applying any calendar,
   * shared by the plain getter and the Calendar overload so the value is read and
   * converted exactly once per call (#356).
   *
   * @param raw
   *          the raw column value, possibly {@code null}
   * @param columnIndex
   *          one-based column index, used for error messages
   * @return JDBC date, or null for SQL NULL
   * @throws SQLException
   *           if the value cannot be converted to DATE
   */
  private static Date convertDate(Object raw, int columnIndex) throws SQLException {
    if (raw == null) {
      return null;
    }
    Object v = raw;
    if (v instanceof OffsetDateTime timestamp) {
      v = new Date(timestamp.toInstant().toEpochMilli());
    }
    if (!(v instanceof Date || v instanceof Timestamp || v instanceof String || v instanceof Long || v instanceof Double
        || v instanceof LocalDateTime || v instanceof LocalDate)) {
      throw new SQLException("Unsupported date type: " + v.getClass().getName());
    }
    try {
      return DateTimeFunctions.toDate(v);
    } catch (RuntimeException exception) {
      throw SqlExceptions.wrap("Failed to convert column " + columnIndex + " to DATE", exception);
    }
  }

  /**
   * Converts a raw column value to JDBC TIME without applying any calendar,
   * shared by the plain getter and the Calendar overload so the value is read and
   * converted exactly once per call (#356). Every supported type, including
   * offset timestamps, is converted by {@link DateTimeFunctions#toTime}, which
   * converts offset values at the same instant to the current SQL session
   * displacement (#357).
   *
   * @param raw
   *          the raw column value, possibly {@code null}
   * @param columnIndex
   *          one-based column index, used for error messages
   * @return JDBC time, or null for SQL NULL
   * @throws SQLException
   *           if the value cannot be converted to TIME
   */
  private static Time convertTime(Object raw, int columnIndex) throws SQLException {
    if (raw == null) {
      return null;
    }
    if (!(raw instanceof Timestamp || raw instanceof Time || raw instanceof LocalTime || raw instanceof LocalDateTime
        || raw instanceof OffsetTime || raw instanceof OffsetDateTime || raw instanceof String || raw instanceof Long
        || raw instanceof Double)) {
      throw new SQLException("Unsupported time type: " + raw.getClass().getName());
    }
    try {
      return DateTimeFunctions.toTime(raw);
    } catch (RuntimeException exception) {
      throw SqlExceptions.wrap("Failed to convert column " + columnIndex + " to TIME", exception);
    }
  }

  /**
   * Converts a raw column value to JDBC TIMESTAMP without applying any calendar,
   * shared by the plain getter and the Calendar overload so the value is read and
   * converted exactly once per call (#356).
   *
   * @param raw
   *          the raw column value, possibly {@code null}
   * @param columnIndex
   *          one-based column index, used for error messages
   * @return JDBC timestamp, or null for SQL NULL
   * @throws SQLException
   *           if the value cannot be converted to TIMESTAMP
   */
  private static Timestamp convertTimestamp(Object raw, int columnIndex) throws SQLException {
    if (raw == null) {
      return null;
    }
    Object v = raw;
    if (v instanceof OffsetDateTime timestamp) {
      v = Timestamp.from(timestamp.toInstant());
    }
    if (!(v instanceof Timestamp || v instanceof Date || v instanceof String || v instanceof Long || v instanceof Double
        || v instanceof LocalDateTime)) {
      throw new SQLException("Unsupported timestamp type: " + v.getClass().getName());
    }
    try {
      return DateTimeFunctions.toTimestamp(v);
    } catch (RuntimeException exception) {
      throw SqlExceptions.wrap("Failed to convert column " + columnIndex + " to TIMESTAMP", exception);
    }
  }

  /**
   * Returns true when a raw column value carries its own time zone offset, so
   * that the Calendar overloads must not re-anchor it: TIMESTAMP WITH TIME ZONE
   * and TIME WITH TIME ZONE values arrive as OffsetDateTime and OffsetTime
   * (#356).
   *
   * @param value
   *          the raw column value, possibly {@code null}
   * @return true if the value carries time zone information
   */
  private static boolean carriesTimeZone(Object value) {
    return value instanceof OffsetDateTime || value instanceof OffsetTime;
  }

  /**
   * Returns the time-zone-adjusted millisecond value of a plain JDBC temporal
   * value, as the JDBC specification requires when the stored value carries no
   * time zone information (#356): only the supplied calendar's time zone is
   * applied, never its calendar system or leniency, so a Buddhist or Japanese
   * calendar behaves like a Gregorian one and a strict calendar cannot raise an
   * unchecked exception in a DST gap. The listed calendar fields of the plain
   * value are read through a {@link GregorianCalendar} in the JVM default time
   * zone and copied into a new lenient Gregorian calendar in the target zone,
   * which keeps the Julian/Gregorian cutover and the historical zone offsets of
   * the legacy date classes, so a null or default-time-zone calendar reproduces
   * the plain getter exactly, including BC dates. When a wall-clock time occurs
   * twice during a DST fall-back transition, the legacy calendar classes resolve
   * the ambiguity to the later instant in standard time.
   *
   * @param plain
   *          the value returned by the corresponding plain getter, never
   *          {@code null}
   * @param cal
   *          the calendar supplying the time zone, possibly {@code null}
   * @param fields
   *          the calendar fields to copy, date fields only for the date getters,
   *          era, date and clock for the time and timestamp getters
   * @return the re-anchored milliseconds
   */
  private static long reanchor(java.util.Date plain, Calendar cal, int[] fields) {
    GregorianCalendar source = new GregorianCalendar();
    source.setTime(plain);
    GregorianCalendar target = new GregorianCalendar(cal == null ? TimeZone.getDefault() : cal.getTimeZone());
    target.clear();
    for (int field : fields) {
      target.set(field, source.get(field));
    }
    return target.getTimeInMillis();
  }

  @Override
  public Object getObject(int columnIndex) throws SQLException {
    return readObject(columnIndex, AvroCoercions::unwrap);
  }

  @Override
  public Object getObject(String columnLabel) throws SQLException {
    return getObject(findColumn(columnLabel));
  }

  /**
   * Converts a value to a requested JDBC or java.time representation.
   *
   * @param columnIndex
   *          one-based output column
   * @param type
   *          requested Java class
   * @param <T>
   *          requested value type
   * @return the typed value or null for SQL NULL
   * @throws SQLException
   *           if the value cannot be read or converted to the requested type
   */
  @Override
  public <T> T getObject(int columnIndex, Class<T> type) throws SQLException {
    if (type == String.class) {
      return type.cast(getString(columnIndex));
    }
    if (type == Array.class || type == JParqArray.class) {
      return type.cast(getArray(columnIndex));
    }
    StatementTime.Scope timeScope = cancellation == null ? null : cancellation.statementTime().open();
    BoundParameters.Scope boundScope = BoundParameters.openFor(cancellation);
    try (timeScope; boundScope) {
      return JdbcConversions.convert(getObject(columnIndex), type);
    }
  }

  /** {@inheritDoc} */
  @Override
  public <T> T getObject(String columnLabel, Class<T> type) throws SQLException {
    return getObject(findColumn(columnLabel), type);
  }

  /**
   * Returns the value using the standard mapping; the type map only governs
   * custom STRUCT mappings, which are not supported.
   *
   * <p>
   * Avro MAP columns are reported with the STRUCT SQL type, so a map naming
   * STRUCT also rejects MAP columns.
   * </p>
   *
   * @param columnIndex
   *          one-based output column
   * @param map
   *          SQL type name to Java class mappings, or null for the standard
   *          mapping
   * @return the column value using the standard mapping
   * @throws SQLException
   *           if the column cannot be read or the map names the STRUCT type of
   *           the column
   */
  @Override
  public Object getObject(int columnIndex, Map<String, Class<?>> map) throws SQLException {
    Object value = getObject(columnIndex);
    if (map != null && !map.isEmpty()) {
      ColumnTypeInfo info = columnTypeInfo(columnIndex);
      JdbcTypeMapper.rejectUnsupportedTypeMap(map, info.sqlType(), info.typeName(), info.declaration());
    }
    return value;
  }

  /**
   * Returns the value using the standard mapping; the type map only governs
   * custom STRUCT mappings, which are not supported.
   *
   * @param columnLabel
   *          output column label
   * @param map
   *          SQL type name to Java class mappings, or null for the standard
   *          mapping
   * @return the column value using the standard mapping
   * @throws SQLException
   *           if the column cannot be read or the map names the STRUCT type of
   *           the column
   */
  @Override
  public Object getObject(String columnLabel, Map<String, Class<?>> map) throws SQLException {
    return getObject(findColumn(columnLabel), map);
  }

  /**
   * Resolves and caches the metadata facts needed to evaluate a type map for a
   * column, avoiding repeated metadata construction on every call.
   *
   * @param columnIndex
   *          one-based output column
   * @return the cached column type facts
   * @throws SQLException
   *           if the column is unknown or its declaration is invalid
   */
  private ColumnTypeInfo columnTypeInfo(int columnIndex) throws SQLException {
    ColumnTypeInfo cached = columnTypeInfos.get(columnIndex);
    if (cached != null) {
      return cached;
    }
    ResultSetMetaData metaData = getMetaData();
    int sqlType = metaData.getColumnType(columnIndex);
    String typeName = null;
    Schema declaration = null;
    if (sqlType == Types.STRUCT) {
      typeName = metaData.getColumnTypeName(columnIndex);
      if (metaData instanceof AvroColumnMetadata avro) {
        try {
          declaration = JdbcTypeMapper.nonNullSchema(avro.columnValueSchema(columnIndex));
        } catch (RuntimeException failure) {
          throw SqlExceptions.wrap("Invalid STRUCT declaration for column " + columnIndex, failure);
        }
      }
    }
    cached = new ColumnTypeInfo(sqlType, typeName, declaration);
    columnTypeInfos.put(columnIndex, cached);
    return cached;
  }

  /**
   * Metadata facts about one column used to evaluate type maps.
   *
   * @param sqlType
   *          JDBC type of the column
   * @param typeName
   *          SQL type name, or null for non-STRUCT columns
   * @param declaration
   *          Avro declaration, or null when unavailable
   */
  private record ColumnTypeInfo(int sqlType, String typeName, Schema declaration) {
  }

  /**
   * Returns a detached JDBC array containing the decoded column elements.
   *
   * @param columnIndex
   *          one-based output column index
   * @return the array, or null for SQL NULL
   * @throws SQLException
   *           if the result is closed, the column is invalid, or its value is not
   *           an array
   */
  @Override
  public Array getArray(int columnIndex) throws SQLException {
    ensureOpen();
    Object value = getObject(columnIndex);
    if (value == null) {
      return null;
    }
    if (!(value instanceof Object[] elements)) {
      throw new SQLDataException("Column " + columnIndex + " is not an ARRAY", "22005");
    }
    Optional<Schema> cached = arrayElementSchemas.get(columnIndex);
    if (cached == null) {
      Schema declaration;
      try {
        declaration = getMetaData() instanceof AvroColumnMetadata metadata
            ? JdbcTypeMapper.nonNullSchema(metadata.columnValueSchema(columnIndex))
            : null;
      } catch (RuntimeException failure) {
        throw SqlExceptions.wrap("Invalid ARRAY declaration for column " + columnIndex, failure);
      }
      Schema elementSchema = declaration != null && declaration.getType() == Schema.Type.ARRAY
          ? declaration.getElementType()
          : null;
      cached = Optional.ofNullable(elementSchema);
      arrayElementSchemas.put(columnIndex, cached);
    }
    return new JParqArray(elements, cached.orElse(null));
  }

  /** {@inheritDoc} */
  @Override
  public Array getArray(String columnLabel) throws SQLException {
    ensureOpen();
    return getArray(findColumn(columnLabel));
  }

  @Override
  public boolean isBeforeFirst() {
    return rowNum == 0;
  }

  @Override
  public boolean isFirst() {
    return rowNum == 1;
  }

  @Override
  public int getRow() {
    return rowNum;
  }

  @Override
  public int getFetchDirection() {
    return FETCH_FORWARD;
  }

  @Override
  public int getType() {
    return TYPE_FORWARD_ONLY;
  }

  @Override
  public int getConcurrency() {
    return CONCUR_READ_ONLY;
  }

  @Override
  public boolean isClosed() throws SQLException {
    return closed;
  }
}
