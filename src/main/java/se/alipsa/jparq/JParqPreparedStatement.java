package se.alipsa.jparq;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.BatchUpdateException;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.schema.Table;
import net.sf.jsqlparser.statement.select.OrderByElement;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.Schema.Field;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import se.alipsa.jparq.engine.ArrayExpressionSchemas;
import se.alipsa.jparq.engine.AvroCoercions;
import se.alipsa.jparq.engine.AvroProjections;
import se.alipsa.jparq.engine.BoundParameters;
import se.alipsa.jparq.engine.CastExpressions;
import se.alipsa.jparq.engine.ColumnMappingUtil;
import se.alipsa.jparq.engine.ColumnsUsed;
import se.alipsa.jparq.engine.CorrelatedBindings;
import se.alipsa.jparq.engine.CorrelatedSubqueryRewriter;
import se.alipsa.jparq.engine.CorrelationMappings;
import se.alipsa.jparq.engine.DecimalCasts;
import se.alipsa.jparq.engine.ExpressionEvaluator;
import se.alipsa.jparq.engine.FetchSlicer;
import se.alipsa.jparq.engine.HadoopConfigurations;
import se.alipsa.jparq.engine.Identifier;
import se.alipsa.jparq.engine.InMemoryRecordReader;
import se.alipsa.jparq.engine.IntervalCasts;
import se.alipsa.jparq.engine.IntervalExpressionTypes;
import se.alipsa.jparq.engine.JSqlParserSupport;
import se.alipsa.jparq.engine.JoinPredicatePlanner;
import se.alipsa.jparq.engine.JoinRecordReader;
import se.alipsa.jparq.engine.MaterializedNames;
import se.alipsa.jparq.engine.NumericExpressionTypes;
import se.alipsa.jparq.engine.OrderingUtil;
import se.alipsa.jparq.engine.ParquetFilterBuilder;
import se.alipsa.jparq.engine.ParquetTable;
import se.alipsa.jparq.engine.PredicateColumnRenamer;
import se.alipsa.jparq.engine.ProjectionFields;
import se.alipsa.jparq.engine.ProjectionSchemaProvider;
import se.alipsa.jparq.engine.QueryCancellation;
import se.alipsa.jparq.engine.RecordReader;
import se.alipsa.jparq.engine.RelationalKeys;
import se.alipsa.jparq.engine.RenamingRecordReader;
import se.alipsa.jparq.engine.SamplingRecordReader;
import se.alipsa.jparq.engine.ScalarExpressionSchemas;
import se.alipsa.jparq.engine.SqlComparisons;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SqlParser;
import se.alipsa.jparq.engine.SqlParser.QualifiedExpansionColumn;
import se.alipsa.jparq.engine.SqlParser.ValueTableDefinition;
import se.alipsa.jparq.engine.SubqueryDegreeValidation;
import se.alipsa.jparq.engine.SubqueryExecutor;
import se.alipsa.jparq.engine.TableNotFoundException;
import se.alipsa.jparq.engine.TemporalOperands;
import se.alipsa.jparq.engine.UnnestTableBuilder;
import se.alipsa.jparq.engine.ValueExpressionEvaluator;
import se.alipsa.jparq.engine.function.AggregateFunctions;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.engine.function.StructArrayTypes;
import se.alipsa.jparq.engine.function.SystemFunctions;
import se.alipsa.jparq.engine.window.WindowFunctions;
import se.alipsa.jparq.engine.window.WindowPlan;
import se.alipsa.jparq.engine.window.WindowState;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.IntervalType;
import se.alipsa.jparq.helper.JParqUtil;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.LiteralConverter;
import se.alipsa.jparq.helper.SqlTextScanner;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.helper.TemporalValueType;
import se.alipsa.jparq.meta.InformationSchemaColumns;
import se.alipsa.jparq.meta.InformationSchemaTables;

/**
 * An implementation of the java.sql.PreparedStatement interface.
 *
 * <h2>Prepared Statement Behavior</h2>
 *
 * <p>
 * This implementation uses a two-phase approach for parameterized queries:
 * </p>
 * <ul>
 * <li><b>Preparation phase</b>: Validates SQL syntax by parsing the query with
 * placeholders. This catches syntax errors and invalid table references early,
 * providing fail-fast behavior.</li>
 * <li><b>Execution phase</b>: Re-plans the query with bound parameter values to
 * enable optimizations like predicate pushdown to Parquet filters. This ensures
 * that WHERE clause conditions with parameters can be pushed down to the
 * storage layer for efficient filtering.</li>
 * </ul>
 *
 * <p>
 * This design trades some preparation-time overhead for correctness and
 * performance:
 * </p>
 * <ul>
 * <li><b>Early error detection</b>: Syntax and schema errors are caught at
 * {@code prepareStatement()} time rather than deferred to
 * {@code executeQuery()}.</li>
 * <li><b>Execution-time planning</b>: Query optimization with actual parameter
 * values enables Parquet filter pushdown, which can dramatically reduce I/O for
 * large datasets.</li>
 * <li><b>Parameter safety</b>: Parameters are bound through safe literal
 * rendering (escaping quotes, hex-encoding binary data) to prevent SQL
 * injection.</li>
 * </ul>
 *
 * <p>
 * Named parameters using the {@code :name} syntax are rewritten to JDBC
 * positional markers and can be bound via the dedicated setter overloads (for
 * example {@link #setString(String, String)}).
 * </p>
 *
 * @see #executeQuery()
 * @see #bindParameters()
 */
@SuppressWarnings({
    "checkstyle:AbbreviationAsWordInName", "checkstyle:OverloadMethodsDeclarationOrder",
    "PMD.AvoidCatchingGenericException"
})
public class JParqPreparedStatement implements PreparedStatement, ProjectionSchemaProvider {
  private static final Logger LOG = LoggerFactory.getLogger(JParqPreparedStatement.class);
  private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ISO_LOCAL_DATE;
  private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ISO_LOCAL_TIME;
  private static final DateTimeFormatter TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSSSSS",
      Locale.ROOT);
  private final JParqStatement stmt;
  private final String originalSql;

  // --- Query Plan Fields (calculated in constructor) ---
  private SqlParser.Select parsedSelect;
  private final SqlParser.SetQuery parsedSetQuery;
  private final Configuration conf;
  private final Optional<FilterPredicate> parquetPredicate;
  private final Expression residualExpression;
  private final Schema fileAvroSchema;
  private final Schema renamingSourceSchema;
  private final PushdownInfo pushdownInfo;
  private final Map<Integer, FilterPredicate> joinPredicates;
  private final String tableSchema;
  private final String tableCatalog;
  private final JParqConnection.TableLocation baseTableLocation;
  // Validation belongs to this prepared plan, never to a connection-wide cache.
  private final Map<JParqConnection.TableLocation, ParquetTable> validatedTables = new LinkedHashMap<>();
  private final boolean joinQuery;
  private final List<SqlParser.TableReference> tableReferences;
  private final boolean setOperationQuery;
  private final Map<Identifier, CteResult> cteResults;
  private final Map<Identifier, CteResult> valueTableResults;
  private final CteResult baseCteResult;
  private final Map<Identifier, CteResult> inheritedCteContext;
  private final int parameterCount;
  private final Map<String, List<Integer>> namedParameterIndexes;
  private final boolean hasParameters;
  /**
   * Set for bound parameter re-plans, whose SQL renders substituted parameter
   * literals: the pre-substitution SQL already passed interval operand
   * validation, and substituted values classify by their evaluated type at
   * execution.
   */
  private final boolean operandsPreValidated;
  /**
   * Defers full planning for datetime-dependent statements until execution.
   * Preparation validates syntax only; table and column validation and detailed
   * pushdown information are deferred, as for parameterized statements. Issue
   * #407 tracks separating schema validation from materialization so preparation
   * can validate inputs without reading their rows.
   */
  private final boolean deferredTimePlanning;
  private Map<Integer, String> rowCountParameterClauses = Map.of();
  private CteResult informationSchemaTablesResult;
  private CteResult informationSchemaColumnsResult;
  private final Map<Integer, Object> parameterValues = new LinkedHashMap<>();
  private final List<Map<Integer, Object>> batchedParameters = new ArrayList<>();
  private final boolean ownsStatement;
  private JParqPreparedStatement boundStatement;
  private boolean boundStatementStale;
  private boolean closed = false;
  private final boolean nested;
  private QueryCancellation inheritedCancellation;
  private final SubqueryExecutor.ExecutionPlans reusablePlan;
  private SubqueryExecutor.ExecutionPlans executionPlans;

  // Metadata inspection closes each nested statement immediately. Retaining this
  // declaration-only executor across executions shares its resolved shapes across
  // type lookups.
  private SubqueryExecutor declarationExecutor;

  // Declaration caches shared by the statement's own executors, so each subquery
  // shape is prepared for metadata once per statement instead of once per
  // execution. Entries are plain schemas read before their statements close, so
  // they stay valid for the statement's lifetime; the caches are discarded with
  // the statement on close.
  private final SubqueryExecutor.SharedDeclarations sharedDeclarations = new SubqueryExecutor.SharedDeclarations();

  // Cached VALUES declarations are keyed by the parsed definition alone. The
  // resolving scope only matters for live correlated Column references; literals
  // and casts resolve identically under any scope, and execution rewrites
  // correlated references to outer-value bindings before materializing rows, so
  // the materialization lookup (column -> null) and the metadata lookup (the
  // enclosing or preceding scope) yield the same declarations. Whichever call
  // site populates an entry first therefore does not change the result. The
  // entries are plain schemas that stay valid for the statement's lifetime and
  // are cleared only on close.
  private final Map<ValueTableDefinition, List<Schema>> valueDeclarations = new IdentityHashMap<>();

  JParqPreparedStatement(JParqStatement stmt, String sql) throws SQLException {
    this(stmt, sql, Map.of(), false);
  }

  JParqPreparedStatement(JParqStatement stmt, String sql, boolean ownsStatement) throws SQLException {
    this(stmt, sql, Map.of(), ownsStatement);
  }

  JParqPreparedStatement(JParqStatement stmt, String sql, Map<Identifier, CteResult> inheritedCtes,
      boolean ownsStatement) throws SQLException {
    this(stmt, sql, inheritedCtes, ownsStatement, null, false, false);
  }

  /**
   * Instantiates a parsed shape with fresh row-dependent materializations.
   *
   * @param stmt
   *          owning statement
   * @param sql
   *          stable SQL for this shape
   * @param inheritedCtes
   *          current inherited CTE values
   * @param ownsStatement
   *          whether closing this wrapper closes the statement
   * @param reusablePlan
   *          execution-local parsed and validated shape, or null
   * @param nested
   *          whether this is a generated nested shape whose SQL may carry private
   *          correlated bindings
   * @param operandsPreValidated
   *          whether interval operand validation already ran on the
   *          pre-parameter-substitution SQL of this shape
   * @throws SQLException
   *           if planning or materialization fails
   */
  private JParqPreparedStatement(JParqStatement stmt, String sql, Map<Identifier, CteResult> inheritedCtes,
      boolean ownsStatement, SubqueryExecutor.ExecutionPlans reusablePlan, boolean nested, boolean operandsPreValidated)
      throws SQLException {
    this.stmt = stmt;
    this.reusablePlan = reusablePlan;
    this.executionPlans = reusablePlan;
    this.ownsStatement = ownsStatement;
    this.nested = nested;
    ParameterParseResult parseResult = parseParameters(sql);
    this.originalSql = parseResult.sql();
    this.parameterCount = parseResult.parameterCount();
    this.namedParameterIndexes = parseResult.namedParameterIndexes();
    this.hasParameters = parameterCount > 0;
    this.operandsPreValidated = operandsPreValidated;
    // Preparation validates the statement's clause scopes, including the
    // rejection of window functions the SQL standard does not permit. A
    // reusable plan is only passed for the parameterless nested shapes, so
    // preparation stays non-null whenever hasParameters or ownsStatement, the
    // two cases that dereference it below; the parameterless nested shapes skip
    // preparation because the parent statement already validated the scope they
    // came from.
    SqlParser.PreparedQuery preparation;
    try {
      preparation = reusablePlan != null && !hasParameters
          ? null
          : SqlParser.prepareQuery(originalSql, operandsPreValidated);
    } catch (RuntimeException exception) {
      throw SqlExceptions.wrap("Failed to prepare query: " + sql, exception, preparationDiagnostics());
    }
    this.deferredTimePlanning = ownsStatement && preparation.timeDependent();
    this.inheritedCteContext = inheritedCtes == null ? Map.of() : Map.copyOf(inheritedCtes);

    SqlParser.Select tmpSelect = null;
    SqlParser.SetQuery tmpSetQuery = null;
    boolean tmpSetOperation;
    List<SqlParser.TableReference> tmpTableRefs;
    boolean tmpJoinQuery;
    Configuration tmpConf = null;
    Schema tmpFileAvro = null;
    Schema tmpRenamingSource = null;
    Optional<FilterPredicate> tmpPredicate = Optional.empty();
    Expression tmpResidual = null;
    JParqConnection.TableLocation tmpBaseLocation = null;
    String tmpSchemaName = null;
    CteResult tmpBaseCteResult = null;
    Map<Identifier, CteResult> tmpCteResults;
    Map<Identifier, CteResult> tmpValueTables = new LinkedHashMap<>();

    // --- QUERY PLANNING PHASE (Expensive CPU Work) ---
    try {
      if (hasParameters || deferredTimePlanning) {
        // Validate syntax now, but defer full planning until execution supplies
        // parameter values and the datetime snapshot. Preparation must not build
        // materialized inputs whose datetime values would immediately be stale.
        rowCountParameterClauses = preparation.rowCountParameters();
        tmpSetOperation = false;
        tmpTableRefs = List.of();
        tmpJoinQuery = false;
        tmpCteResults = this.inheritedCteContext;
        validateSetOperationDegrees(preparation == null ? null : preparation.statement(), this.inheritedCteContext);
      } else {
        SqlParser.Query query = preparation != null ? preparation.query() : reusablePlan.query(originalSql);

        Map<Identifier, CteResult> mutableCtes = new LinkedHashMap<>();
        if (inheritedCtes != null && !inheritedCtes.isEmpty()) {
          for (Map.Entry<Identifier, CteResult> entry : inheritedCtes.entrySet()) {
            Identifier key = entry.getKey();
            if (key != null && entry.getValue() != null) {
              mutableCtes.put(key, entry.getValue());
            }
          }
        }
        validateSetOperationDegrees(preparation == null ? null : preparation.statement(), this.inheritedCteContext);
        evaluateCommonTableExpressions(query.commonTableExpressions(), mutableCtes);
        tmpCteResults = Map.copyOf(mutableCtes);

        if (query instanceof SqlParser.SetQuery setQuery) {
          tmpSetQuery = setQuery;
          tmpSetOperation = true;
          tmpTableRefs = List.of();
          tmpJoinQuery = false;
        } else {
          tmpSelect = (SqlParser.Select) query;
          validateSubqueryDegrees(tmpSelect, tmpCteResults);
          tmpSetOperation = false;
          tmpTableRefs = tmpSelect.tableReferences();
          SqlParser.TableReference baseRef = tmpTableRefs.isEmpty() ? null : tmpTableRefs.getFirst();
          boolean baseIsDerivedTable = baseRef != null && baseRef.isDerivedTable();
          tmpJoinQuery = tmpSelect.hasMultipleTables();

          boolean baseIsCte = baseRef != null && !baseIsDerivedTable && (baseRef.commonTableExpression() != null
              || resolveCteResultByName(baseRef.tableName(), tmpCteResults) != null);
          boolean baseIsInformationSchemaTables = baseRef != null
              && InformationSchemaTables.matchesTableReference(baseRef.tableName());
          boolean baseIsInformationSchemaColumns = baseRef != null
              && InformationSchemaColumns.matchesTableReference(baseRef.tableName());

          AggregateFunctions.AggregatePlan aggregatePlan = null;

          if (tmpJoinQuery) {
            tmpConf = HadoopConfigurations.create();
            configureParquetFiltering(tmpConf);
            tmpResidual = tmpSelect.where();
          } else if (baseRef != null && baseRef.valueTable() != null) {
            CteResult resolved = materializeValueTable(baseRef.valueTable(), deriveValueTableName(baseRef));
            tmpBaseCteResult = resolved;
            tmpFileAvro = resolved.schema();
            registerValueTableResult(baseRef, resolved, tmpValueTables);
            if (!tmpSelect.qualifiedWildcards().isEmpty()) {
              Map<String, List<QualifiedExpansionColumn>> qualifierColumns = buildQualifierColumnsForSchema(tmpSelect,
                  baseRef, tmpFileAvro);
              tmpSelect = SqlParser.expandQualifiedWildcards(tmpSelect, qualifierColumns);
            }
            tmpSelect = SqlParser.resolveInputOrdering(tmpSelect, tmpFileAvro, null);
            aggregatePlan = AggregateFunctions.plan(tmpSelect, tmpFileAvro);
            tmpResidual = tmpSelect.where();
            tmpPredicate = Optional.empty();
          } else if (baseIsCte) {
            CteResult resolved = baseRef.commonTableExpression() != null
                ? resolveCteResult(baseRef.commonTableExpression(), tmpCteResults)
                : resolveCteResultByName(baseRef.tableName(), tmpCteResults);
            if (resolved == null) {
              throw new SQLException("CTE result not available for table '" + baseRef.tableName() + "'");
            }
            resolved = applyColumnAliases(resolved, baseRef);
            tmpBaseCteResult = resolved;
            tmpFileAvro = resolved.schema();
            if (!tmpSelect.qualifiedWildcards().isEmpty()) {
              Map<String, List<QualifiedExpansionColumn>> qualifierColumns = buildQualifierColumnsForSchema(tmpSelect,
                  baseRef, tmpFileAvro);
              tmpSelect = SqlParser.expandQualifiedWildcards(tmpSelect, qualifierColumns);
            }
            tmpSelect = SqlParser.resolveInputOrdering(tmpSelect, tmpFileAvro, null);
            aggregatePlan = AggregateFunctions.plan(tmpSelect, tmpFileAvro);
            tmpResidual = tmpSelect.where();
            tmpPredicate = Optional.empty();
          } else if (baseIsDerivedTable) {
            List<String> fieldNames = new ArrayList<>();
            List<Schema> valueSchemas = new ArrayList<>();
            SubqueryTableData data = executeSubquery(baseRef.subquerySql(), baseRef, null, fieldNames, valueSchemas,
                tmpCteResults);
            tmpBaseCteResult = new CteResult(data.schema(), data.rows());
            tmpFileAvro = data.schema();
            if (!tmpSelect.qualifiedWildcards().isEmpty()) {
              tmpSelect = SqlParser.expandQualifiedWildcards(tmpSelect,
                  buildQualifierColumnsForSchema(tmpSelect, baseRef, tmpFileAvro));
            }
            tmpSelect = SqlParser.resolveInputOrdering(tmpSelect, tmpFileAvro, null);
            aggregatePlan = AggregateFunctions.plan(tmpSelect, tmpFileAvro);
            tmpResidual = tmpSelect.where();
            tmpPredicate = Optional.empty();
          } else if (baseRef != null && baseRef.unnest() != null) {
            CteResult resolved = materializeUnnestTable(baseRef, tmpCteResults);
            tmpBaseCteResult = resolved;
            tmpFileAvro = resolved.schema();
            if (!tmpSelect.qualifiedWildcards().isEmpty()) {
              Map<String, List<QualifiedExpansionColumn>> qualifierColumns = buildQualifierColumnsForSchema(tmpSelect,
                  baseRef, tmpFileAvro);
              tmpSelect = SqlParser.expandQualifiedWildcards(tmpSelect, qualifierColumns);
            }
            tmpSelect = SqlParser.resolveInputOrdering(tmpSelect, tmpFileAvro, null);
            aggregatePlan = AggregateFunctions.plan(tmpSelect, tmpFileAvro);
            tmpResidual = tmpSelect.where();
            tmpPredicate = Optional.empty();
          } else if (baseIsInformationSchemaTables || baseIsInformationSchemaColumns) {
            rejectTableColumnAliases(baseRef);
            CteResult resolved = baseIsInformationSchemaTables
                ? materializeInformationSchemaTables()
                : materializeInformationSchemaColumns();
            tmpBaseCteResult = resolved;
            tmpFileAvro = resolved.schema();
            if (!tmpSelect.qualifiedWildcards().isEmpty()) {
              Map<String, List<QualifiedExpansionColumn>> qualifierColumns = buildQualifierColumnsForSchema(tmpSelect,
                  baseRef, tmpFileAvro);
              tmpSelect = SqlParser.expandQualifiedWildcards(tmpSelect, qualifierColumns);
            }
            tmpSchemaName = formatSchemaForMetadata("information_schema");
            tmpSelect = SqlParser.resolveInputOrdering(tmpSelect, tmpFileAvro, null);
            aggregatePlan = AggregateFunctions.plan(tmpSelect, tmpFileAvro);
            tmpResidual = tmpSelect.where();
            tmpPredicate = Optional.empty();
          } else {
            tmpConf = HadoopConfigurations.create();
            configureParquetFiltering(tmpConf);

            String targetTable = baseRef != null ? baseRef.tableName() : tmpSelect.table();
            String targetSchema = baseRef != null ? baseRef.schemaName() : null;
            tmpBaseLocation = stmt.getConn().resolveTable(targetSchema, targetTable);
            tmpSchemaName = formatSchemaForMetadata(tmpBaseLocation.schemaName());
            ParquetTable input = validatedTable(tmpBaseLocation, tmpConf);
            Schema avro = input.schema();

            if (baseRef != null && !baseRef.columnAliases().isEmpty()) {
              // Positional column aliases rename only the exposed schema at
              // preparation time; records are renamed lazily when the query
              // executes so a reused statement observes current data. Pushdown
              // planning resolves alias names against the renamed schema and
              // maps them back to the physical columns, since the binding is
              // purely positional.
              tmpFileAvro = applyColumnAliases(new CteResult(avro, List.of()), baseRef).schema();
              tmpRenamingSource = avro;
              final Schema pushdownSchema = aliasedPushdownSchema(avro, tmpFileAvro);
              final Map<String, String> physicalNames = physicalColumnNames(avro, tmpFileAvro);
              if (!tmpSelect.qualifiedWildcards().isEmpty()) {
                Map<String, List<QualifiedExpansionColumn>> qualifierColumns = buildQualifierColumnsForSchema(tmpSelect,
                    baseRef, tmpFileAvro);
                tmpSelect = SqlParser.expandQualifiedWildcards(tmpSelect, qualifierColumns);
              }
              tmpSelect = SqlParser.resolveInputOrdering(tmpSelect, tmpFileAvro, null);
              aggregatePlan = AggregateFunctions.plan(tmpSelect, tmpFileAvro);
              validateArrayDeclarations(tmpSelect, tmpFileAvro, tmpSchemaName, tmpCteResults, tmpConf);
              configureProjectionPushdown(tmpSelect, pushdownSchema, aggregatePlan, tmpConf, tmpCteResults);
              if (stmt.getConn().isPredicatePushdown() && baseRef.tableSample() == null && tmpSelect.where() != null) {
                var split = ParquetFilterBuilder.split(tmpFileAvro, tmpSelect.where());
                tmpPredicate = split.predicate().map(p -> PredicateColumnRenamer.rename(p, physicalNames));
                tmpResidual = split.residual();
              } else {
                tmpPredicate = Optional.empty();
                tmpResidual = tmpSelect.where();
              }
            } else {
              tmpFileAvro = avro;

              if (!tmpSelect.qualifiedWildcards().isEmpty()) {
                Map<String, List<QualifiedExpansionColumn>> qualifierColumns = buildQualifierColumnsForSchema(tmpSelect,
                    baseRef, tmpFileAvro);
                tmpSelect = SqlParser.expandQualifiedWildcards(tmpSelect, qualifierColumns);
              }

              tmpSelect = SqlParser.resolveInputOrdering(tmpSelect, tmpFileAvro, null);
              aggregatePlan = AggregateFunctions.plan(tmpSelect, tmpFileAvro);
              validateArrayDeclarations(tmpSelect, tmpFileAvro, tmpSchemaName, tmpCteResults, tmpConf);
              configureProjectionPushdown(tmpSelect, tmpFileAvro, aggregatePlan, tmpConf, tmpCteResults);

              if (stmt.getConn().isPredicatePushdown() && (baseRef == null || baseRef.tableSample() == null)
                  && tmpSelect.where() != null) {
                var split = ParquetFilterBuilder.split(tmpFileAvro, tmpSelect.where());
                tmpPredicate = split.predicate();
                tmpResidual = split.residual();
              } else {
                tmpPredicate = Optional.empty();
                tmpResidual = tmpSelect.where();
              }
            }

          }
          // Physical inputs already validated declarations before projection pushdown.
          if (tmpBaseLocation == null) {
            validateArrayDeclarations(tmpSelect, tmpFileAvro, tmpSchemaName, tmpCteResults, tmpConf);
          }
          if (tmpBaseCteResult != null) {
            validateSelectColumns(tmpSelect, tmpFileAvro, aggregatePlan, tmpCteResults, tmpConf);
          }
        }
      }
    } catch (Exception e) {
      throw SqlExceptions.wrap("Failed to prepare query: " + sql, e, preparationDiagnostics());
    }

    this.parsedSelect = tmpSelect;
    this.parsedSetQuery = tmpSetQuery;
    this.setOperationQuery = tmpSetOperation;
    this.tableReferences = tmpTableRefs;
    this.joinQuery = tmpJoinQuery;
    this.conf = tmpConf;
    this.parquetPredicate = tmpPredicate;
    this.residualExpression = tmpResidual;
    this.fileAvroSchema = tmpFileAvro;
    this.renamingSourceSchema = tmpRenamingSource;
    this.cteResults = tmpCteResults;
    try {
      this.joinPredicates = tmpJoinQuery ? planJoinPredicates() : Map.of();
    } catch (RuntimeException exception) {
      throw SqlExceptions.wrap("Failed to prepare query: " + sql, exception, preparationDiagnostics());
    }
    PushdownInfo plannedPushdown = determinePushdownInfo(hasParameters || deferredTimePlanning, tmpSetOperation,
        tmpJoinQuery, tmpBaseCteResult, tmpConf, tmpSelect, tmpPredicate, tmpResidual);
    this.pushdownInfo = stmt.getConn().isProjectionPushdown()
        ? plannedPushdown
        : new PushdownInfo(plannedPushdown.parquetPredicateAttached(), plannedPushdown.residualFilterPresent(),
            plannedPushdown.statisticsFilteringEnabled(), plannedPushdown.columnIndexFilteringEnabled(),
            plannedPushdown.dictionaryFilteringEnabled(), plannedPushdown.bloomFilteringEnabled(),
            plannedPushdown.message() + " Projection pushdown disabled by connection property.",
            plannedPushdown.parquetPredicateSummary(), plannedPushdown.residualExpressionSummary());
    this.tableSchema = tmpSchemaName;
    this.tableCatalog = stmt.getConn().getCatalog();
    this.baseTableLocation = tmpBaseLocation;
    this.valueTableResults = tmpValueTables;
    this.baseCteResult = tmpBaseCteResult;
    logPushdownInfo(this.pushdownInfo);
  }

  /**
   * Selects the renderer for the preparation prefix of preparation-failure
   * diagnostics. Generated nested shapes carry private correlated bindings; their
   * prefix renders without exposing the tokens. Only the preparation prefix of
   * top-level user SQL is kept verbatim; expression-level diagnostics are always
   * redacted at their engine sites.
   *
   * @return the private-binding redactor for generated nested shapes and the
   *         identity for top-level user SQL
   */
  private UnaryOperator<String> preparationDiagnostics() {
    return nested ? SqlExceptions::describe : UnaryOperator.identity();
  }

  /**
   * Executes the query using the pre-calculated plan. This method only focuses on
   * I/O (building and reading the ParquetReader).
   */
  @SuppressWarnings("PMD.CloseResource")
  @Override
  public JParqResultSet executeQuery() throws SQLException {
    try (JParqStatement.ExecutionScope execution = stmt.beginExecution(inheritedCancellation)) {
      var cancellation = execution.cancellation();
      cancellation.checkCanceled();
      try {
        return executeQuery(cancellation);
      } catch (SQLException | RuntimeException exception) {
        cancellation.checkCanceled();
        if (SqlExceptions.findSqlStateFailure(exception) != null) {
          throw SqlExceptions.wrap(exception.getMessage(), exception);
        }
        throw exception;
      }
    }
  }

  /**
   * Executes under the cancellation state shared by all nested query work.
   *
   * @param cancellation
   *          execution cancellation state
   * @return completed or streaming result
   * @throws SQLException
   *           if the bound parameters are invalid, or execution fails or is
   *           canceled
   */
  // The context handle must outlive this call when ownership passes to the
  // result.
  @SuppressWarnings("PMD.UseTryWithResources")
  private JParqResultSet executeQuery(QueryCancellation cancellation) throws SQLException {
    // Validate on every execution, including the marker-free fast path below,
    // so a value bound to a statement without markers is rejected instead of
    // ignored.
    validateParameterBindings(parameterValues);
    if (hasParameters) {
      // Bound values are rendered as literals of their Java type and JParq
      // does not derive a parameter type yet (#751), so this execution keeps
      // the pre-#375 promotion rules for bound temporal values instead of
      // rejecting mixed-field operands (#375).
      cancellation.markBoundParameters();
    }
    // Rebuild plans that depend on bound parameters or the execution's datetime.
    // Moving all materialization out of preparation is tracked in #407. The
    // scope keeps the bound-parameter relaxation active while the rendered
    // statement is prepared, because prepare-time evaluation such as inline
    // VALUES rows would otherwise run with the relaxation off.
    if (hasParameters || deferredTimePlanning) {
      BoundParameters.Scope boundScope = BoundParameters.openFor(cancellation);
      try (boundScope) {
        return executeReplannedQuery();
      }
    }
    if (reusablePlan == null) {
      executionPlans = new SubqueryExecutor.ExecutionPlans(validatedTables, operandsPreValidated);
    }
    Connection conn = getConnection();
    JParqDatabaseMetaData metaData = (JParqDatabaseMetaData) conn.getMetaData();
    var context = SystemFunctions.openContext(conn.getCatalog(), metaData.getUserName());
    boolean transferred = false;
    try {
      if (setOperationQuery) {
        JParqResultSet rs;
        try {
          rs = executeSetOperation();
        } catch (SQLException e) {
          throw e;
        } catch (Exception e) {
          // A classified failure in the chain is a query-execution problem,
          // such as an invalid ORDER BY position, not a set operation
          // assembly failure.
          throw SqlExceptions.wrap("Failed to execute query", "Failed to execute set operation", e);
        }
        publishResult(rs, cancellation, context);
        transferred = true;
        return rs;
      }
      RecordReader reader;
      String resultTableName;
      String resultSchema = tableSchema;
      Schema resultMetadata;
      SqlParser.TableReference baseRef = (tableReferences == null || tableReferences.isEmpty())
          ? null
          : tableReferences.getFirst();
      try {
        if (joinQuery) {
          reader = buildJoinReader(cancellation);
          resultTableName = buildJoinTableName();
          resultSchema = null;
        } else if (baseCteResult != null) {
          resultTableName = parsedSelect.tableAlias() != null ? parsedSelect.tableAlias() : parsedSelect.table();
          if ((resultTableName == null || resultTableName.isBlank()) && baseRef != null && baseRef.tableName() != null
              && !baseRef.tableName().isBlank()) {
            resultTableName = baseRef.tableName();
          }
          reader = new InMemoryRecordReader(baseCteResult.rows(), baseCteResult.schema(), resultTableName);
        } else {
          FilterPredicate predicate = parquetPredicate.orElse(null);
          if (reusablePlan != null && stmt.getConn().isPredicatePushdown()
              && (baseRef == null || (baseRef.tableSample() == null && baseRef.columnAliases().isEmpty()))) {
            predicate = ParquetFilterBuilder.withCorrelatedBindings(
                () -> ParquetFilterBuilder.split(fileAvroSchema, parsedSelect.where()).predicate().orElse(null));
          }
          reader = validatedTable(baseTableLocation, conf).open(conf, predicate);
          if (baseRef != null && !baseRef.columnAliases().isEmpty()) {
            reader = new RenamingRecordReader(reader, renamingSourceSchema, fileAvroSchema, renamingQualifier(baseRef));
          }
          resultTableName = baseTableLocation.tableName();
        }
        resultMetadata = reader instanceof JoinRecordReader joinReader ? joinReader.schema() : fileAvroSchema;
        reader = cancellation.track(reader);
        if (!joinQuery) {
          RecordReader sampled = applyTableSample(baseRef == null ? null : baseRef.tableSample(), reader);
          if (sampled != reader) {
            reader = cancellation.track(sampled);
          }
        }
      } catch (SQLException e) {
        throw e;
      } catch (Exception e) {
        // A classified failure in the chain is a query-execution problem, not
        // an I/O problem opening the source.
        throw SqlExceptions.wrap("Failed to execute query", "Failed to open query data source", e);
      }

      // Derive label/physical lists from the parsed SELECT
      // Convention from SqlParser: labels() empty => SELECT *
      final List<String> labels = parsedSelect.labels().isEmpty() ? null : parsedSelect.labels();
      final List<String> physical = parsedSelect.labels().isEmpty() ? null : parsedSelect.columnNames();
      // Create the result set, passing reader, select plan, residual filter,
      // plus projection labels and physical names (for metadata & value lookups)
      SubqueryExecutor subqueryExecutor = createSubqueryExecutor(cancellation);
      JParqResultSet rs;
      try {
        rs = new JParqResultSet(reader, parsedSelect, resultTableName, resultSchema, tableCatalog, residualExpression,
            labels, physical, subqueryExecutor, operandsPreValidated);
        rs.setMetadataSchema(resultMetadata);
      } catch (SQLException | RuntimeException exception) {
        try {
          subqueryExecutor.close();
        } catch (SQLException closeException) {
          exception.addSuppressed(closeException);
        }
        try {
          reader.close();
        } catch (IOException closeException) {
          exception.addSuppressed(closeException);
        }
        throw exception;
      }

      publishResult(rs, cancellation, context);
      transferred = true;
      return rs;
    } finally {
      if (!transferred) {
        context.close();
      }
    }
  }

  @Override
  public ResultSet executeQuery(String sql) throws SQLException {
    throw new SQLFeatureNotSupportedException(
        "A PreparedStatement cannot execute a new query string. Use the no-arg executeQuery().");
  }

  /**
   * Attaches execution ownership before exposing a result to the statement.
   *
   * @param result
   *          completed result
   * @param cancellation
   *          execution cancellation state
   * @param context
   *          this execution's function context
   * @throws SQLException
   *           if cancellation raced result construction
   */
  private void publishResult(JParqResultSet result, QueryCancellation cancellation,
      SystemFunctions.ContextScope context) throws SQLException {
    result.setExecutionContext(cancellation, context);
    try {
      cancellation.checkCanceled();
      if (!nested) {
        stmt.setCurrentRs(result);
      }
    } catch (SQLException exception) {
      result.close();
      throw exception;
    }
  }

  /**
   * Identifies nested physical-table plans without binding-dependent input data.
   * Derived inputs, joins, CTEs, and set operations must rebuild their current
   * materializations while reusing their parsed and validated shapes.
   *
   * @return whether this statement can execute again with new outer bindings
   */
  public boolean isReusableSubqueryShape() {
    // joinPredicates captures current bindings; join statements must never be
    // cached.
    // See planJoinPredicates, which runs during construction for each outer row.
    return nested && !hasParameters && !setOperationQuery && !joinQuery && baseCteResult == null && cteResults.isEmpty()
        && inheritedCteContext.isEmpty();
  }

  /**
   * Reports whether this nested statement's inputs are fixed for its owning
   * execution, so a statement prepared for metadata may be retained and reused by
   * row execution of the same shape within that execution. The caller must only
   * apply this to shapes without outer references; materialized VALUES, CTE, and
   * derived inputs then capture nothing row-specific. Unlike
   * {@link #isReusableSubqueryShape()}, non-reusable stable shapes are retained
   * too: row execution reuses the statement, and a retained statement whose shape
   * is never executed stays open until the owning executor closes.
   *
   * @return whether the statement is stable for its owning execution
   */
  public boolean isStableSubqueryShape() {
    return nested && !hasParameters;
  }

  /**
   * Resolves the first projection's declared value schema against this
   * statement's own input columns, independently of any outer query scope. Set
   * operations combine their branches, and nested scalar subqueries resolve to
   * their own full projection schema.
   *
   * @return the first projection's schema, or null when it cannot be established
   * @throws SQLException
   *           if an input schema cannot be inspected
   */
  public Schema firstProjectionSchema() throws SQLException {
    try {
      if (setOperationQuery && parsedSetQuery != null) {
        return setOperationFirstProjectionSchema();
      }
      if (parsedSelect == null || parsedSelect.expressions().isEmpty()) {
        return null;
      }
      Expression first = parsedSelect.expressions().getFirst();
      if (ExpressionEvaluator.unwrapParenthesis(first) instanceof NullValue) {
        return Schema.create(Schema.Type.NULL);
      }
      // A placeholder without a declared schema would downgrade common-type
      // operands to untyped and could report a wrong type; unknown is safer.
      if (CorrelatedBindings.hasUntypedReference(first)) {
        return null;
      }
      Function<Column, Schema> columnSchemas = freshColumnSchemas();
      Function<Select, Schema> scalarSchemas = projectionResultSchemas();
      return ArrayExpressionSchemas.resolve(first, columnSchemas, scalarSchemas);
    } catch (IllegalArgumentException incompatible) {
      return null;
    }
  }

  /**
   * Resolves numeric projection declarations without evaluating any rows. Before
   * execution initializes its plans, declaration inspection uses an isolated
   * cache.
   *
   * @return first projection's numeric type, or null when nonnumeric or unknown
   * @throws SQLException
   *           if an input declaration cannot be inspected
   */
  public NumericType firstProjectionNumericType() throws SQLException {
    try {
      if (setOperationQuery && parsedSetQuery != null) {
        NumericType common = null;
        for (SqlParser.SetComponent component : parsedSetQuery.components()) {
          try (JParqPreparedStatement branch = prepareSubqueryStatement(component.sql(), cteResults)) {
            NumericType type = branch.firstProjectionNumericType();
            if (type == null) {
              Schema schema = branch.firstProjectionSchema();
              if (schema != null && schema.getType() == Schema.Type.NULL) {
                continue;
              }
              return null;
            }
            common = NumericExpressionTypes.common(common, type);
          }
        }
        return common;
      }
      if (parsedSelect == null || parsedSelect.expressions().isEmpty()) {
        return null;
      }
      Expression first = parsedSelect.expressions().getFirst();
      if (CorrelatedBindings.hasUntypedReference(first)) {
        return null;
      }
      Function<Column, Schema> columns = freshColumnSchemas();
      var executor = declarationExecutor();
      return NumericExpressionTypes.resolve(first, column -> NumericExpressionTypes.numeric(columns.apply(column)),
          executor::projectionResultSchema, executor::projectionNumericType);
    } catch (IllegalArgumentException incompatible) {
      return null;
    }
  }

  /**
   * Combines the first projection's schema across every set operation branch so a
   * UNION or INTERSECT subquery reports the branches' common type.
   *
   * @return the branches' common first-projection schema, or null when unknown
   * @throws SQLException
   *           if a branch cannot be prepared
   */
  private Schema setOperationFirstProjectionSchema() throws SQLException {
    Schema common = null;
    for (SqlParser.SetComponent component : parsedSetQuery.components()) {
      try (JParqPreparedStatement branch = prepareSubqueryStatement(component.sql(), cteResults)) {
        Schema branchSchema = branch.firstProjectionSchema();
        if (branchSchema == null) {
          return null;
        }
        common = common == null ? branchSchema : StructArrayTypes.common(common, branchSchema);
      }
    }
    return common;
  }

  /**
   * Creates a column schema resolver backed by this statement's inputs with a
   * fresh per-call cache.
   *
   * @return column schema resolver
   */
  private Function<Column, Schema> freshColumnSchemas() {
    return projectionColumnSchemas(new HashMap<>());
  }

  /**
   * Resolves the full first-projection value schema of nested scalar subqueries,
   * preparing each independently scoped subquery once.
   *
   * @return full first-projection schema resolver for nested subqueries
   */
  private Function<Select, Schema> projectionResultSchemas() {
    return declarationExecutor()::projectionResultSchema;
  }

  /**
   * Resolves the first projection's interval or datetime declaration without
   * reading rows.
   *
   * @return the declared schema, or null when its type cannot be established
   * @throws SQLException
   *           if an input schema cannot be inspected
   */
  public Schema declaredProjectionSchema() throws SQLException {
    if (!setOperationQuery && (parsedSelect == null || parsedSelect.expressions().size() != 1)) {
      return null;
    }
    return declaredProjectionSchema(1);
  }

  /**
   * Resolves one projection column's interval or datetime declaration without
   * reading rows, combining set operation branches into their common type.
   * Resolves all columns at once so each set operation branch is prepared only
   * once per lookup.
   *
   * @param column
   *          one-based projection column index
   * @return the declared schema, or null when its type cannot be established
   * @throws SQLException
   *           if an input schema cannot be inspected
   */
  Schema declaredProjectionSchema(int column) throws SQLException {
    List<Schema> schemas = declaredProjectionSchemas();
    return column >= 1 && column <= schemas.size() ? schemas.get(column - 1) : null;
  }

  /**
   * Resolves every projection column's interval or datetime declaration without
   * reading rows, preparing each set operation branch only once. Exposed to the
   * engine through {@link ProjectionSchemaProvider} for subquery execution; not
   * part of the JDBC API.
   *
   * @return declared schemas in projection order, empty when the statement has no
   *         resolvable select list
   * @throws SQLException
   *           if an input schema cannot be inspected
   */
  @Override
  public List<Schema> declaredProjectionSchemas() throws SQLException {
    if (setOperationQuery && parsedSetQuery != null) {
      List<Schema> common = null;
      for (SqlParser.SetComponent component : parsedSetQuery.components()) {
        try (JParqPreparedStatement branch = prepareSubqueryStatement(component.sql(), cteResults)) {
          List<Schema> declarations = branch.declaredProjectionSchemas();
          common = common == null ? declarations : combineDeclarations(common, declarations);
        }
      }
      return common == null ? List.of() : common;
    }
    if (parsedSelect == null) {
      return List.of();
    }
    Function<Column, Schema> columnSchemas = freshColumnSchemas();
    Function<Select, Schema> scalarSchemas = projectionScalarSchemas();
    List<Schema> schemas = new ArrayList<>(parsedSelect.expressions().size());
    for (Expression expression : parsedSelect.expressions()) {
      try {
        Schema interval = IntervalExpressionTypes.resolve(expression, columnSchemas, scalarSchemas);
        schemas.add(interval != null
            ? interval
            : IntervalExpressionTypes.resolveTemporal(expression, columnSchemas, scalarSchemas));
      } catch (IllegalArgumentException incompatible) {
        // Optional declarations must leave incompatible conditional fields to
        // runtime datetime validation, which reports the original SQL types.
        schemas.add(null);
      }
    }
    return schemas;
  }

  /**
   * Combines per-column branch declarations into their common type.
   *
   * @param common
   *          declarations combined so far
   * @param declarations
   *          declarations of the next branch
   * @return per-column common declarations up to the shorter select list
   */
  private static List<Schema> combineDeclarations(List<Schema> common, List<Schema> declarations) {
    int columns = Math.min(common.size(), declarations.size());
    List<Schema> combined = new ArrayList<>(columns);
    for (int i = 0; i < columns; i++) {
      Schema first = common.get(i);
      Schema second = declarations.get(i);
      combined.add(IntervalType.matches(second) || IntervalType.matches(first)
          ? IntervalType.common(first, second)
          : IntervalExpressionTypes.commonTemporal(first, second));
    }
    return combined;
  }

  /**
   * Resolves input column declarations for projection metadata lookups.
   *
   * @param cache
   *          per-statement resolution cache
   * @return column schema resolver backed by this statement's inputs
   */
  private Function<Column, Schema> projectionColumnSchemas(Map<Column, Schema> cache) {
    return column -> cache.computeIfAbsent(column, reference -> {
      try {
        Schema schema = inputColumnSchema(tableReferences, reference, unresolved -> null, null, null);
        if (schema == null && !joinQuery) {
          Schema.Field field = findFieldByIdentifier(fileAvroSchema, Identifier.of(reference.getColumnName()));
          return field == null ? null : field.schema();
        }
        return schema;
      } catch (SQLException exception) {
        return null;
      }
    });
  }

  /**
   * Resolves a column against each visible input's own declaration. LATERAL
   * projections may also use declarations from preceding inputs. Inputs that
   * reference a visible CTE from the supplied WITH list resolve against that
   * CTE's declared output rather than any physical table or enclosing CTE with
   * the same name; a CTE body only sees siblings declared before it.
   *
   * @param inputs
   *          inputs in SQL visibility order
   * @param column
   *          qualified or unqualified reference
   * @param outer
   *          declarations visible to a lateral input
   * @param ctes
   *          CTEs visible to these inputs in declaration order, or null outside a
   *          WITH body
   * @param memo
   *          shared memo for CTE output schemas, or null outside a WITH body
   * @return column schema, or null when unknown or ambiguous
   * @throws SQLException
   *           if a physical input cannot be inspected
   */
  private Schema inputColumnSchema(List<SqlParser.TableReference> inputs, Column column, Function<Column, Schema> outer,
      List<SqlParser.CommonTableExpression> ctes, CteMemo memo) throws SQLException {
    Identifier qualifier = column.getTable() == null ? null : Identifier.of(column.getTable().getName());
    Schema result = null;
    for (int index = 0; index < inputs.size(); index++) {
      var input = inputs.get(index);
      Identifier visible = Identifier.of(input.tableAlias() == null ? input.tableName() : input.tableAlias());
      if (qualifier != null && (visible == null || !qualifier.matches(visible))) {
        continue;
      }
      Schema schema;
      if (input.isDerivedTable()) {
        List<SqlParser.TableReference> preceding = inputs.subList(0, index);
        Function<Column, Schema> lateral = input.lateral()
            ? reference -> uncheckedInputColumnSchema(preceding, reference, outer, ctes, memo)
            : reference -> null;
        schema = derivedColumnSchema(input, column.getColumnName(), lateral, ctes, memo);
      } else if (input.valueTable() != null) {
        List<SqlParser.TableReference> preceding = inputs.subList(0, index);
        Function<Column, Schema> valuesOuter = input.lateral()
            ? reference -> uncheckedInputColumnSchema(preceding, reference, outer, ctes, memo)
            : outer;
        schema = valueColumnSchema(input.valueTable(), column.getColumnName(), valuesOuter);
      } else {
        Schema source;
        SqlParser.CommonTableExpression cte = localCteReference(ctes, input);
        if (cte != null) {
          source = cteOutputSchema(ctes, cte, outer, memo);
        } else {
          source = schemaForTableReference(input);
        }
        if (source != null) {
          source = applyColumnAliases(new CteResult(source, List.of()), input).schema();
        }
        Schema.Field field = findFieldByIdentifier(source, Identifier.of(column.getColumnName()));
        schema = field == null ? null : field.schema();
      }
      if (qualifier != null) {
        return schema;
      }
      if (schema != null) {
        if (result != null) {
          if (!input.naturalJoin() && input.usingColumns().stream()
              .noneMatch(name -> Identifier.of(name).matches(Identifier.of(column.getColumnName())))) {
            return null;
          }
          result = commonInputSchemas(result, schema);
        } else {
          result = schema;
        }
      }
    }
    return result == null ? outer.apply(column) : result;
  }

  /**
   * Combines declared input types while treating untyped NULL as neutral.
   *
   * @param first
   *          known input declaration
   * @param second
   *          next known input declaration
   * @return the common declaration
   * @throws IllegalArgumentException
   *           if the non-NULL declarations are incompatible
   */
  private static Schema commonInputSchemas(Schema first, Schema second) {
    if (first.getType() == Schema.Type.NULL) {
      return second;
    }
    return second.getType() == Schema.Type.NULL ? first : StructArrayTypes.common(first, second);
  }

  /**
   * Adapts input declaration lookup to expression resolvers.
   *
   * @param inputs
   *          locally visible inputs
   * @param column
   *          requested column
   * @param outer
   *          enclosing lateral scope
   * @param ctes
   *          CTEs visible to these inputs in declaration order, or null outside a
   *          WITH body
   * @param memo
   *          shared memo for CTE output schemas, or null outside a WITH body
   * @return column declaration, or null when inspection fails
   */
  private Schema uncheckedInputColumnSchema(List<SqlParser.TableReference> inputs, Column column,
      Function<Column, Schema> outer, List<SqlParser.CommonTableExpression> ctes, CteMemo memo) {
    try {
      return inputColumnSchema(inputs, column, outer, ctes, memo);
    } catch (SQLException exception) {
      return null;
    }
  }

  /**
   * Resolves a VALUES column from its expressions without evaluating any rows.
   * All columns share one cached declaration pass per parsed definition. The
   * cache is keyed by the definition alone; see the {@link #valueDeclarations}
   * field for why the {@code columns} scope does not invalidate an entry.
   *
   * @param values
   *          row constructor and exported column names
   * @param name
   *          exported column name
   * @param columns
   *          enclosing declarations, including preceding LATERAL inputs
   * @return the column declaration, or null when unknown
   */
  private Schema valueColumnSchema(ValueTableDefinition values, String name, Function<Column, Schema> columns) {
    List<Schema> declarations = valueDeclarations.computeIfAbsent(values, definition -> {
      List<Schema> schemas = new ArrayList<>(definition.columnNames().size());
      for (int index = 0; index < definition.columnNames().size(); index++) {
        Schema common = null;
        boolean unknown = false;
        try {
          for (List<Expression> row : definition.rows()) {
            Expression expression = row.get(index);
            Schema schema = ArrayExpressionSchemas.resolve(expression, columns,
                select -> declarationExecutor().projectionResultSchema(select));
            if (schema == null && !(ExpressionEvaluator.unwrapParenthesis(expression) instanceof NullValue)) {
              unknown = true;
            }
            if (schema != null) {
              common = common == null ? schema : commonInputSchemas(common, schema);
            }
          }
        } catch (IllegalArgumentException incompatible) {
          // Declarations are optional; execution validates the actual row values.
          unknown = true;
        }
        schemas.add(unknown ? null : common == null ? Schema.create(Schema.Type.NULL) : common);
      }
      return schemas;
    });
    for (int index = 0; index < values.columnNames().size(); index++) {
      if (Identifier.of(name).matches(Identifier.of(values.columnNames().get(index)))) {
        return declarations.get(index);
      }
    }
    return null;
  }

  /**
   * Resolves an exported derived column without evaluating its projection. The
   * body keeps the CTEs visible to the enclosing query, so a CTE body can use a
   * preceding sibling through a derived table of its own.
   *
   * @param input
   *          derived input, including positional column aliases
   * @param name
   *          exported column name
   * @param outer
   *          preceding input declarations for LATERAL
   * @param ctes
   *          CTEs visible to the enclosing query in declaration order, or null
   * @param memo
   *          shared memo for CTE output schemas, or null outside a WITH body
   * @return exported declaration, or null when unknown
   * @throws SQLException
   *           if a nested declaration resolver cannot be closed
   */
  private Schema derivedColumnSchema(SqlParser.TableReference input, String name, Function<Column, Schema> outer,
      List<SqlParser.CommonTableExpression> ctes, CteMemo memo) throws SQLException {
    SqlParser.Query query = input.subquery() == null
        ? SqlParser.parseQuery(input.subquerySql(), true, operandsPreValidated)
        : input.subquery();
    return queryColumnSchema(query, name, input.columnAliases(), outer, ctes, memo == null ? CteMemo.fresh() : memo);
  }

  /**
   * Resolves a named output using a query's own projection scope. A WITH list in
   * the query body is resolved before its table references, so a CTE shadows any
   * physical table or enclosing CTE with the same name, while a CTE body only
   * sees the CTEs declared before it. Recursive CTEs and CTE bodies that cannot
   * be resolved statically leave the declaration unknown.
   *
   * @param query
   *          independently scoped query
   * @param name
   *          exported column name
   * @param aliases
   *          positional output aliases, empty when absent
   * @param outer
   *          enclosing LATERAL declarations
   * @param ctes
   *          CTEs visible to this query from an enclosing WITH list in
   *          declaration order, or null
   * @param memo
   *          shared memo for CTE output schemas during this resolution
   * @return output declaration, or null when unknown
   * @throws SQLException
   *           if a nested resolver cannot be closed
   */
  private Schema queryColumnSchema(SqlParser.Query query, String name, List<String> aliases,
      Function<Column, Schema> outer, List<SqlParser.CommonTableExpression> ctes, CteMemo memo) throws SQLException {
    List<SqlParser.CommonTableExpression> scope = combineCteScope(ctes, query.commonTableExpressions());
    if (query instanceof SqlParser.SetQuery set) {
      Schema common = null;
      List<String> names = aliases.isEmpty() ? queryLabels(set.components().getFirst().query()) : aliases;
      for (var component : set.components()) {
        Schema schema = queryColumnSchema(component.query(), name, names, outer, scope, memo);
        if (schema == null) {
          return null;
        }
        common = common == null ? schema : commonInputSchemas(common, schema);
      }
      return common;
    }
    var select = (SqlParser.Select) query;
    Function<Column, Schema> columns = column -> uncheckedInputColumnSchema(select.tableReferences(), column, outer,
        scope, memo);
    List<String> labels = aliases.isEmpty() ? select.labels() : aliases;
    for (int index = 0; index < labels.size() && index < select.expressions().size(); index++) {
      if (Identifier.of(name).matches(Identifier.of(labels.get(index)))) {
        Expression expression = select.expressions().get(index);
        if (ExpressionEvaluator.unwrapParenthesis(expression) instanceof NullValue) {
          return Schema.create(Schema.Type.NULL);
        }
        var plans = executionPlans == null
            ? new SubqueryExecutor.ExecutionPlans(validatedTables, operandsPreValidated)
            : executionPlans;
        try (var executor = new SubqueryExecutor(stmt.getConn(),
            sql -> prepareSubqueryStatement(sql, cteResults, inheritedCancellation, plans), this::subqueryTableColumns,
            plans, reference -> columns.apply(correlatedColumn(reference)), null, true, this::subqueryTableSchema)) {
          return ArrayExpressionSchemas.resolve(expression, columns, executor::projectionResultSchema);
        }
      }
    }
    return select.columns().contains("*") ? columns.apply(new Column(name)) : null;
  }

  /**
   * Reads the positional output names of a SELECT or set operation.
   *
   * @param query
   *          query whose first branch determines its output names
   * @return exported names in projection order
   */
  private static List<String> queryLabels(SqlParser.Query query) {
    return query instanceof SqlParser.Select select
        ? select.labels()
        : queryLabels(((SqlParser.SetQuery) query).components().getFirst().query());
  }

  /**
   * Combines an enclosing WITH list with a query's own declarations in
   * declaration order, so each CTE body can be limited to the CTEs declared
   * before it. A query's own CTEs shadow enclosing declarations with the same
   * name.
   *
   * @param inherited
   *          CTEs visible from an enclosing WITH list in declaration order, or
   *          null
   * @param local
   *          the query's own CTE declarations
   * @return the CTEs visible to the query's body, in declaration order
   */
  private static List<SqlParser.CommonTableExpression> combineCteScope(List<SqlParser.CommonTableExpression> inherited,
      List<SqlParser.CommonTableExpression> local) {
    if ((inherited == null || inherited.isEmpty()) && (local == null || local.isEmpty())) {
      return List.of();
    }
    List<SqlParser.CommonTableExpression> combined = new ArrayList<>(
        (inherited == null ? 0 : inherited.size()) + (local == null ? 0 : local.size()));
    if (inherited != null) {
      combined.addAll(inherited);
    }
    if (local != null) {
      for (SqlParser.CommonTableExpression cte : local) {
        if (cte != null && cte.name() != null) {
          combined.add(cte);
        }
      }
    }
    return combined;
  }

  /**
   * Finds the CTE that a table reference names, if any. Later declarations shadow
   * earlier ones with the same name, matching SQL resolution.
   *
   * @param ctes
   *          CTEs visible to the reference in declaration order, or null
   * @param input
   *          table reference to resolve
   * @return the referenced CTE, or null when the input names no visible CTE
   */
  private static SqlParser.CommonTableExpression localCteReference(List<SqlParser.CommonTableExpression> ctes,
      SqlParser.TableReference input) {
    if (ctes == null || ctes.isEmpty() || input == null) {
      return null;
    }
    if (input.commonTableExpression() != null && input.commonTableExpression().name() != null) {
      for (int index = ctes.size() - 1; index >= 0; index--) {
        SqlParser.CommonTableExpression cte = ctes.get(index);
        if (cte != null && cte.name() != null && cte.name().equals(input.commonTableExpression().name())) {
          return cte;
        }
      }
    }
    Identifier name = Identifier.of(input.tableName());
    if (name == null) {
      return null;
    }
    for (int index = ctes.size() - 1; index >= 0; index--) {
      SqlParser.CommonTableExpression cte = ctes.get(index);
      if (cte != null && cte.name() != null && name.resolve(Map.of(cte.name(), cte)) != null) {
        return cte;
      }
    }
    return null;
  }

  /**
   * Builds a CTE's declared output schema from its body without executing it.
   * Sibling CTE references in the body resolve only against the siblings declared
   * before the CTE. Recursive CTEs and bodies with an unresolvable column leave
   * the output unknown.
   *
   * @param ctes
   *          CTEs visible to the query that declares the CTE, in declaration
   *          order
   * @param cte
   *          the CTE to describe
   * @param outer
   *          enclosing LATERAL declarations
   * @param memo
   *          shared memo for CTE output schemas
   * @return the CTE's output record schema, or null when unknown
   * @throws SQLException
   *           if the CTE's body cannot be inspected
   */
  private Schema cteOutputSchema(List<SqlParser.CommonTableExpression> ctes, SqlParser.CommonTableExpression cte,
      Function<Column, Schema> outer, CteMemo memo) throws SQLException {
    if (cte == null || cte.name() == null || cte.query() == null) {
      return null;
    }
    Optional<Schema> cached = memo.schemas().get(cte);
    if (cached != null) {
      return cached.orElse(null);
    }
    if (!memo.inProgress().add(cte)) {
      return null;
    }
    try {
      Schema output = buildCteOutputSchema(cte, cteBodyScope(ctes, cte), outer, memo);
      memo.schemas().put(cte, Optional.ofNullable(output));
      return output;
    } finally {
      memo.inProgress().remove(cte);
    }
  }

  /**
   * Returns the CTEs visible to a CTE's own body: the enclosing scope plus the
   * siblings declared before it, in declaration order.
   *
   * @param ctes
   *          CTEs visible to the query that declares the CTE, in declaration
   *          order, or null
   * @param cte
   *          the CTE whose body is resolved
   * @return CTEs visible to the CTE's body, in declaration order
   */
  private static List<SqlParser.CommonTableExpression> cteBodyScope(List<SqlParser.CommonTableExpression> ctes,
      SqlParser.CommonTableExpression cte) {
    if (ctes == null) {
      return List.of();
    }
    for (int index = 0; index < ctes.size(); index++) {
      if (ctes.get(index) == cte) {
        return ctes.subList(0, index);
      }
    }
    return List.of();
  }

  /**
   * Computes a CTE's output record schema, assuming it is not already in
   * progress.
   *
   * @param cte
   *          the CTE to describe
   * @param ctes
   *          CTEs visible to the CTE's body, in declaration order
   * @param outer
   *          enclosing LATERAL declarations
   * @param memo
   *          shared memo for CTE output schemas
   * @return the CTE's output record schema, or null when unknown
   * @throws SQLException
   *           if the CTE's body cannot be inspected
   */
  private Schema buildCteOutputSchema(SqlParser.CommonTableExpression cte, List<SqlParser.CommonTableExpression> ctes,
      Function<Column, Schema> outer, CteMemo memo) throws SQLException {
    if (cte.selfReferenced()) {
      return null;
    }
    List<String> names = cte.columnAliases().isEmpty() ? queryLabels(cte.query()) : cte.columnAliases();
    if (names.isEmpty()) {
      return null;
    }
    List<Field> fields = new ArrayList<>(names.size());
    Set<String> used = new LinkedHashSet<>();
    for (String name : names) {
      Schema column = queryColumnSchema(cte.query(), name, cte.columnAliases(), outer, ctes, memo);
      if (column == null) {
        return null;
      }
      // A declared column carries no row value here, so the field is created
      // without a default rather than a null default an inner type rejects.
      Field field = new Field(MaterializedNames.allocate(name, used), column, null);
      field.addProp(MaterializedNames.SQL_LABEL, name);
      field.addProp(MaterializedNames.LOOKUP_KEY, Identifier.lookupKey(name));
      fields.add(field);
    }
    Schema record = Schema.createRecord(MaterializedNames.recordName("cte_" + cte.name().text()), null, null, false);
    record.setFields(fields);
    return record;
  }

  /**
   * Memoizes CTE output schemas during one metadata resolution so sibling and
   * nested WITH references are computed once and recursive CTEs terminate.
   *
   * @param schemas
   *          CTE definitions mapped to their resolved output schema, or absent
   * @param inProgress
   *          CTE definitions currently being resolved
   */
  private record CteMemo(Map<SqlParser.CommonTableExpression, Optional<Schema>> schemas,
      Set<SqlParser.CommonTableExpression> inProgress) {
    /**
     * Creates an empty memo.
     *
     * @return fresh memo
     */
    static CteMemo fresh() {
      return new CteMemo(new IdentityHashMap<>(), Collections.newSetFromMap(new IdentityHashMap<>()));
    }
  }

  /**
   * Resolves scalar subquery declarations for projection metadata lookups.
   *
   * @return scalar declaration resolver preparing independent nested plans
   */
  private Function<Select, Schema> projectionScalarSchemas() {
    return declarationExecutor()::projectionSchema;
  }

  /**
   * Shares nested declaration inspection across temporal, value, and numeric
   * lookups and across executions of this statement. The executor is retained
   * until {@link #close()} so re-executed statements do not re-derive scalar
   * subquery declarations.
   *
   * @return the statement's declaration-only resolver
   */
  private SubqueryExecutor declarationExecutor() {
    if (declarationExecutor == null) {
      // The executor outlives single executions, so it keeps its own plan
      // cache instead of adopting a per-execution cache that each executeQuery
      // may replace. Resolved subquery declarations still land in the shared
      // statement caches used by execution-time executors.
      // It never executes rows, so it does not retain the statements it
      // prepares for metadata.
      declarationExecutor = createSubqueryExecutor(inheritedCancellation,
          new SubqueryExecutor.ExecutionPlans(validatedTables, operandsPreValidated), false);
    }
    return declarationExecutor;
  }

  /**
   * Closes bound execution and declaration work owned by this statement.
   *
   * @throws SQLException
   *           if a bound statement or declaration executor cannot be closed
   */
  @Override
  public void close() throws SQLException {
    SubqueryExecutor executor = declarationExecutor;
    JParqPreparedStatement bound = boundStatement;
    JParqStatement owner = ownsStatement ? stmt : null;
    declarationExecutor = null;
    boundStatement = null;
    try (owner; executor; bound) {
      valueDeclarations.clear();
    } finally {
      executionPlans = null;
      closed = true;
    }
  }

  /**
   * Creates an executor that keeps its plan cache after a temporary statement
   * wrapper is closed by Statement.executeQuery. This execution path requires an
   * initialized plan cache; declaration-only inspection supplies its own cache.
   *
   * @param cancellation
   *          owning execution's cancellation state
   * @return executor owned by the result or join materialization
   */
  private SubqueryExecutor createSubqueryExecutor(QueryCancellation cancellation) {
    return createSubqueryExecutor(cancellation, executionPlans, true);
  }

  /**
   * Creates an executor with the supplied execution or isolated declaration
   * plans.
   *
   * @param cancellation
   *          owning cancellation state
   * @param plans
   *          execution plans, or an isolated cache for declaration-only
   *          inspection
   * @param executesRows
   *          whether the executor runs subquery rows and may therefore reuse
   *          statements it prepared for metadata; false for declaration-only
   *          inspection
   * @return executor sharing the supplied plans
   */
  private SubqueryExecutor createSubqueryExecutor(QueryCancellation cancellation, SubqueryExecutor.ExecutionPlans plans,
      boolean executesRows) {
    return new SubqueryExecutor(stmt.getConn(), sql -> prepareSubqueryStatement(sql, cteResults, cancellation, plans),
        this::subqueryTableColumns, plans, this::resolveOuterReference, sharedDeclarations, executesRows,
        this::subqueryTableSchema);
  }

  /**
   * Resolves one correlated outer reference against this statement's own scope,
   * so an alias, CTE, or derived table that shadows a physical table contributes
   * its visible schema rather than the shadowed table's.
   *
   * @param reference
   *          qualified outer column, with the qualifier in lookup-key form and
   *          the column in raw text form
   * @return the referenced column's declared schema, or null when unknown
   */
  Schema resolveOuterReference(CorrelatedSubqueryRewriter.QualifiedColumn reference) {
    if (Identifier.of(reference.column()) == null) {
      return null;
    }
    try {
      Column column = correlatedColumn(reference);
      Schema schema = inputColumnSchema(tableReferences, column, unresolved -> null, null, null);
      if (schema == null && !joinQuery) {
        Schema.Field field = findFieldByIdentifier(fileAvroSchema, Identifier.of(reference.column()));
        schema = field == null ? null : field.schema();
      }
      return JdbcTypeMapper.nonNullSchema(schema);
    } catch (SQLException exception) {
      if (QueryCancellation.findCancellation(exception).isPresent()) {
        throw new IllegalStateException("Canceled while resolving outer column declarations", exception);
      }
      return null;
    }
  }

  /**
   * Restores SQL identifier quoting on a discovered correlated reference.
   *
   * @param reference
   *          reference with its qualifier encoded as a lookup key
   * @return column usable by ordinary scoped declaration lookup
   */
  private static Column correlatedColumn(CorrelatedSubqueryRewriter.QualifiedColumn reference) {
    Identifier qualifier = Identifier.fromLookupKey(reference.qualifier());
    String name = qualifier == null ? null : qualifier.text();
    if (qualifier != null && qualifier.quoted()) {
      name = "\"" + name.replace("\"", "\"\"") + "\"";
    }
    return new Column(name == null ? null : new Table(name), reference.column());
  }

  /**
   * Finds a field by identifier semantics: lookup-key equality first, then a
   * normalized comparison limited to unquoted names so a quoted mixed-case
   * reference never matches a field differing only in case.
   *
   * @param source
   *          table declaration
   * @param column
   *          referenced column identifier
   * @return the matching field, or null when absent
   */
  private static Schema.Field findFieldByIdentifier(Schema source, Identifier column) {
    if (source == null) {
      return null;
    }
    String key = column.lookupKey();
    for (Schema.Field field : source.getFields()) {
      if (key.equals(Identifier.lookupKey(field.name()))) {
        return field;
      }
    }
    for (Schema.Field field : source.getFields()) {
      if (field.name().equals(column.text())) {
        return field;
      }
    }
    if (column.quoted()) {
      return null;
    }
    for (Schema.Field field : source.getFields()) {
      Identifier fieldId = Identifier.of(field.name());
      if (fieldId != null && !fieldId.quoted() && column.normalized().equals(fieldId.normalized())) {
        return field;
      }
    }
    return null;
  }

  private JParqPreparedStatement prepareSubqueryStatement(String sql, Map<Identifier, CteResult> cteContext)
      throws SQLException {
    return prepareSubqueryStatement(sql, cteContext, inheritedCancellation);
  }

  /**
   * Prepares nested work without publishing its private result on the outer
   * statement.
   *
   * @param sql
   *          nested SQL
   * @param cteContext
   *          inherited CTE values
   * @param cancellation
   *          outer execution state, including during result iteration
   * @return nested prepared statement
   * @throws SQLException
   *           if preparation fails or execution is canceled
   */
  private JParqPreparedStatement prepareSubqueryStatement(String sql, Map<Identifier, CteResult> cteContext,
      QueryCancellation cancellation) throws SQLException {
    return prepareSubqueryStatement(sql, cteContext, cancellation, executionPlans);
  }

  /**
   * Prepares nested work using an explicitly retained execution-local cache.
   *
   * @param sql
   *          nested SQL
   * @param cteContext
   *          current inherited CTE values
   * @param cancellation
   *          owning cancellation state
   * @param plans
   *          retained parent shapes, or null during ordinary preparation
   * @return nested statement
   * @throws SQLException
   *           if preparation fails or execution is canceled
   */
  private JParqPreparedStatement prepareSubqueryStatement(String sql, Map<Identifier, CteResult> cteContext,
      QueryCancellation cancellation, SubqueryExecutor.ExecutionPlans plans) throws SQLException {
    Map<Identifier, CteResult> inherited = cteContext == null ? Map.of() : cteContext;
    try (var execution = stmt.beginExecution(cancellation)) {
      execution.cancellation().checkCanceled();
      var shape = plans == null ? null : plans.child(sql);
      // The nested SQL is a fragment of this statement's SQL, so it inherits
      // this statement's interval operand validation state.
      var prepared = new JParqPreparedStatement(stmt, sql, inherited, false, shape, true, operandsPreValidated);
      prepared.inheritedCancellation = execution.cancellation();
      return prepared;
    }
  }

  private RecordReader applyTableSample(SqlParser.TableSampleDefinition sample, RecordReader reader)
      throws SQLException {
    if (sample == null || reader == null) {
      return reader;
    }
    try {
      return SamplingRecordReader.wrap(reader, sample);
    } catch (IOException e) {
      throw new SQLException("Failed to apply TABLESAMPLE", e);
    }
  }

  private String formatSchemaForMetadata(String schemaName) {
    if (schemaName == null) {
      return null;
    }
    return stmt.getConn().isCaseSensitive() ? schemaName : schemaName.toUpperCase(Locale.ROOT);
  }

  /**
   * Execute a SQL set operation (UNION, UNION ALL, INTERSECT, INTERSECT ALL,
   * EXCEPT, EXCEPT ALL) by delegating to the individual component SELECT
   * statements and materializing the combined result.
   *
   * @return a {@link JParqResultSet} containing the materialized set operation
   *         result
   * @throws SQLException
   *           if executing any component fails or if set operation requirements
   *           are violated
   */
  private JParqResultSet executeSetOperation() throws SQLException {
    if (parsedSetQuery == null) {
      throw new SQLException("Set operation query not available for execution");
    }
    List<SqlParser.SetComponent> components = parsedSetQuery.components();
    if (components == null || components.isEmpty()) {
      throw new SQLException("Set operation query must contain at least one SELECT statement");
    }
    List<List<List<Object>>> componentRows = new ArrayList<>(components.size());
    List<List<NumericType>> componentTypes = new ArrayList<>(components.size());
    List<List<Schema>> componentSchemas = new ArrayList<>(components.size());
    List<String> labels = null;
    List<Integer> sqlTypes = null;
    List<Schema> sourceSchemas = new ArrayList<>();
    List<SetColumnFamily> declaredFamilies = new ArrayList<>();
    int columnCount = -1;
    for (SqlParser.SetComponent component : components) {
      List<List<Object>> componentData = new ArrayList<>();
      List<NumericType> normalizedTypes = new ArrayList<>();
      List<Schema> branchSchemas = new ArrayList<>();
      try (JParqPreparedStatement prepared = prepareSubqueryStatement(component.sql(), cteResults);
          ResultSet rs = prepared.executeQuery()) {
        ResultSetMetaData meta = rs.getMetaData();
        if (labels == null) {
          columnCount = meta.getColumnCount();
          labels = new ArrayList<>(columnCount);
          sqlTypes = new ArrayList<>(columnCount);
          for (int col = 1; col <= columnCount; col++) {
            labels.add(columnLabel(meta, col));
            sqlTypes.add(Types.NULL);
            sourceSchemas.add(null);
            declaredFamilies.add(SetColumnFamily.UNKNOWN);
          }
        } else if (meta.getColumnCount() != columnCount) {
          throw new SQLSyntaxErrorException("Set operation components must project the same number of columns: "
              + columnCount + " versus " + meta.getColumnCount(), "42000");
        }
        while (rs.next()) {
          List<Object> row = new ArrayList<>(columnCount);
          for (int col = 1; col <= columnCount; col++) {
            row.add(materializedValue(rs, col));
          }
          componentData.add(materializeRow(row));
        }
        for (int col = 1; col <= columnCount; col++) {
          int index = col - 1;
          final Supplier<List<Object>> values = new Supplier<>() {
            private List<Object> cached;

            /** {@inheritDoc} */
            @Override
            public List<Object> get() {
              if (cached == null) {
                cached = componentData.stream().map(row -> row.get(index)).toList();
              }
              return cached;
            }
          };
          int type = meta.getColumnType(col);
          Schema schema = sourceColumnSchema(meta, col);
          Expression expression = prepared.parsedSelect != null
              && prepared.parsedSelect.expressions().size() == columnCount
                  ? prepared.parsedSelect.expressions().get(index)
                  : null;
          Expression projection = ExpressionEvaluator.unwrapParenthesis(expression);
          CastExpression declaration = meta instanceof JParqResultSetMetaData projectedMetadata
              ? projectedMetadata.projectionCast(col)
              : CastExpressions.asCast(projection);
          if (declaration != null) {
            projection = declaration;
          }
          final var simpleDeclaration = projection instanceof CastExpression || projection instanceof SignedExpression
              || LiteralConverter.isLiteral(projection);
          if (schema != null && schema.getType() == Schema.Type.NULL) {
            type = Types.NULL;
          }
          SetColumnFamily declaredFamily = declaredSetColumnFamily(projection, type);
          validateSetColumnFamily(declaredFamilies, index, declaredFamily);
          Schema projected = type == Types.OTHER ? setExpressionSchema(projection, values, meta) : null;
          int projectedType = projected == null ? Types.NULL : JdbcTypeMapper.mapSchemaToJdbcType(projected);
          if (!IntervalType.matches(schema) && (type == Types.OTHER || projection instanceof NullValue)) {
            boolean unknown = type == Types.OTHER;
            schema = projected;
            type = projectedType;
            // Character LOBs use interim character storage; other unresolved
            // declarations must not acquire VARCHAR metadata from their values.
            if (unknown && declaredFamily != SetColumnFamily.CHARACTER && type != Types.NULL
                && NumericType.of(type, 0, 0) == null && type != Types.DATE && type != Types.TIME
                && type != Types.TIMESTAMP && type != Types.TIME_WITH_TIMEZONE
                && type != Types.TIMESTAMP_WITH_TIMEZONE) {
              type = Types.OTHER;
              schema = sourceColumnSchema(meta, col);
            }
          }
          boolean trustedBounds = projection instanceof Column
              || (projection instanceof CastExpression cast && DecimalCasts.declaredType(cast) != null);
          NumericType numeric = NumericType.of(type, meta.getPrecision(col), meta.getScale(col));
          if (numeric != null) {
            if ((meta.getPrecision(col) == 0 || simpleDeclaration) && schema != null
                && schema.getLogicalType() instanceof LogicalTypes.Decimal decimal) {
              numeric = NumericType.of(type, decimal.getPrecision(), decimal.getScale());
            }
            if ((type == Types.DECIMAL || type == Types.NUMERIC) && (!trustedBounds || meta.getPrecision(col) == 0)) {
              List<Object> returned = values.get();
              if (returned.stream().anyMatch(Objects::nonNull)) {
                LogicalTypes.Decimal bounds = DecimalTypeInference.infer(returned);
                numeric = numeric.common(NumericType.of(type, bounds.getPrecision(), bounds.getScale()));
              }
            }
            schema = numeric.schema();
          }
          NumericType declared = NumericType.of(meta.getColumnType(col), meta.getPrecision(col), meta.getScale(col));
          // Unknown aggregate values may still disagree with metadata (#289).
          // Only direct columns can bypass value normalization.
          normalizedTypes.add(projection instanceof Column && numeric != null
              && numeric.jdbcType() == meta.getColumnType(col) && numeric.equals(declared) ? numeric : null);
          branchSchemas.add(schema);
          Schema declaredTemporal = declaredTemporalSchema(prepared, projection, type, schema);
          mergeSetColumn(sqlTypes, sourceSchemas, index, type, schema, numeric, declaredTemporal);
        }
      }
      componentRows.add(componentData);
      componentTypes.add(normalizedTypes);
      componentSchemas.add(branchSchemas);
    }
    for (int index = 0; index < sqlTypes.size(); index++) {
      if (sqlTypes.get(index) == Types.NULL) {
        sourceSchemas.set(index, Schema.create(Schema.Type.NULL));
        sqlTypes.set(index, Types.OTHER);
      }
    }
    coerceSetRows(componentRows, componentTypes, componentSchemas, sqlTypes, sourceSchemas);
    List<List<Object>> combined = evaluateSetOperation(components, componentRows, setKeyFunction(sqlTypes));
    SetOrdering ordering = applySetOrdering(combined, labels, sqlTypes, sourceSchemas, parsedSetQuery.orderBy());
    List<List<Object>> sliced = applySetLimitOffset(ordering, parsedSetQuery.limit(), parsedSetQuery.limitCap(),
        parsedSetQuery.offset(), parsedSetQuery.fetchPercent(), parsedSetQuery.fetchWithTies());
    return JParqResultSet.materializedResult("set_operation_result", labels, sqlTypes, sliced, sourceSchemas);
  }

  /** Declared families used to validate unresolved set-operation projections. */
  private enum SetColumnFamily {
    /** An untyped NULL or an expression with an unresolved declaration. */
    UNKNOWN,
    /** Fixed, varying, and large-object character strings. */
    CHARACTER,
    /** Fixed, varying, and large-object binary strings. */
    BINARY,
    /** Other declared types whose compatibility is checked by the type merger. */
    OTHER
  }

  /**
   * Retains LOB and binary CAST families independently of evaluated values.
   * Unimplemented value conversions must not make declared binary strings appear
   * compatible with character strings or make typed NULLs untyped.
   *
   * @param expression
   *          branch projection, or null for materialized results
   * @param jdbcType
   *          branch metadata type
   * @return declared family, or UNKNOWN when no declaration is available
   */
  private SetColumnFamily declaredSetColumnFamily(Expression expression, int jdbcType) {
    int resolvedType = jdbcType;
    if (expression instanceof CastExpression cast && cast.getColDataType() != null) {
      JDBCType declared = ScalarExpressionSchemas.declaredJdbcType(cast.getColDataType().getDataType());
      if (declared != null) {
        resolvedType = declared.getVendorTypeNumber();
      }
    }
    if (JdbcTypeMapper.isCharacterType(resolvedType) || resolvedType == Types.CLOB || resolvedType == Types.NCLOB) {
      return SetColumnFamily.CHARACTER;
    }
    return switch (resolvedType) {
      case Types.BINARY, Types.VARBINARY, Types.BLOB -> SetColumnFamily.BINARY;
      case Types.NULL, Types.OTHER -> SetColumnFamily.UNKNOWN;
      default -> SetColumnFamily.OTHER;
    };
  }

  /**
   * Rejects incompatible declared families before value inference can erase them.
   *
   * @param families
   *          retained output families
   * @param index
   *          zero-based column position
   * @param family
   *          current branch family
   * @throws SQLException
   *           if two known families are incompatible
   */
  private void validateSetColumnFamily(List<SetColumnFamily> families, int index, SetColumnFamily family)
      throws SQLException {
    if (family == SetColumnFamily.UNKNOWN) {
      return;
    }
    SetColumnFamily previous = families.get(index);
    if (previous != SetColumnFamily.UNKNOWN && previous != family) {
      throw new SQLException("Set operation components must use compatible column types", "42000");
    }
    families.set(index, family);
  }

  /**
   * Resolves untyped set projections from simple declarations or returned values.
   * Declared numeric expressions use the shared expression type resolver;
   * temporal CASTs retain their declarations even when all values are NULL.
   *
   * @param expression
   *          projected expression, when available
   * @param values
   *          lazily supplied returned column values
   * @param metadata
   *          branch metadata providing source column declarations
   * @return inferred schema, or null for an untyped NULL
   * @throws SQLException
   *           if inferred datetime fields are incompatible
   */
  private Schema setExpressionSchema(Expression expression, Supplier<List<Object>> values, ResultSetMetaData metadata)
      throws SQLException {
    Expression projection = ExpressionEvaluator.unwrapParenthesis(expression);
    if (projection instanceof NullValue) {
      return null;
    }
    NumericType resolved = metadata instanceof JParqResultSetMetaData jparq
        ? jparq.numericExpressionType(projection)
        : NumericExpressionTypes.resolve(projection, column -> null);
    if (resolved != null) {
      Schema declared = resolved.schema();
      if (declared != null) {
        return declared;
      }
      // Unknown bounds do not erase a known decimal family. Empty or all-NULL
      // values use the decimal inference default of precision one, scale zero.
      return decimalSchemaForValues(values.get());
    }
    if (projection instanceof CastExpression cast && cast.getColDataType() != null) {
      ValueColumnType temporal = temporalCastType(cast.getColDataType().getDataType());
      if (temporal != null) {
        return schemaForColumnType(temporal, List.of());
      }
    }
    if (LiteralConverter.isLiteral(projection)) {
      Object literal = LiteralConverter.toLiteral(projection);
      return schemaForColumnType(classifyValueType(literal), List.of(literal));
    }
    List<Object> returned = values.get();
    // An unresolved CAST still declares a type, even for empty or NULL results.
    if (!(projection instanceof CastExpression) && returned.stream().allMatch(Objects::isNull)) {
      return null;
    }
    return schemaForColumnType(determineColumnType(returned), returned);
  }

  /**
   * Resolves a temporal CAST declaration while retaining its time-zone clause.
   * Precision is removed before normalization so it cannot hide a trailing WITH
   * or WITHOUT TIME ZONE clause. Evaluation keeps its existing normalizer.
   *
   * @param typeName
   *          declared CAST type
   * @return temporal family, or null for other declarations
   */
  private ValueColumnType temporalCastType(String typeName) {
    String normalized = ScalarExpressionSchemas.normalizeTypeName(typeName);
    return switch (normalized) {
      case "date" -> ValueColumnType.DATE;
      case "time", "timewithouttimezone" -> ValueColumnType.TIME;
      case "timestamp", "timestampwithouttimezone", "datetime" -> ValueColumnType.TIMESTAMP;
      case "timewithtimezone" -> ValueColumnType.OFFSET_TIME;
      case "timestampwithtimezone" -> ValueColumnType.OFFSET_TIMESTAMP;
      default -> null;
    };
  }

  /**
   * Resolves a set-operation branch projection's declared temporal schema so the
   * merge keeps each branch's declared fractional-second precision instead of
   * reading it from the branch's storage type: a TIME or TIME WITH TIME ZONE cast
   * declares its precision argument and a time literal declares its text fraction
   * (ISO/IEC 9075-2 6.13 GR 11 d). The projection resolves through the branch's
   * own statement and columns because the outer statement's FROM is the combined
   * derived table and cannot see the branch's inputs. Stored columns already
   * declare their storage type, and a branch whose source schema carries a
   * lossless temporal descriptor, such as LOCALTIME's LOCAL_TIME representation,
   * keeps that descriptor because it fixes the value representation and its own
   * digits.
   *
   * @param branch
   *          the branch's prepared statement, whose inputs resolve its columns
   * @param projection
   *          branch projection expression
   * @param type
   *          branch JDBC type
   * @param schema
   *          branch source schema
   * @return declared temporal schema, or null when the branch declares none
   */
  private Schema declaredTemporalSchema(JParqPreparedStatement branch, Expression projection, int type, Schema schema) {
    if (projection == null || (type != Types.TIME && type != Types.TIME_WITH_TIMEZONE)) {
      return null;
    }
    if (projection instanceof Column || TemporalValueType.fromSchema(JdbcTypeMapper.nonNullSchema(schema)) != null) {
      // A stored column declares its storage type already, and a lossless
      // temporal descriptor such as LOCALTIME's LOCAL_TIME representation
      // fixes the value representation and its own digits.
      return null;
    }
    try {
      Schema declared = ArrayExpressionSchemas.resolve(projection, branch.freshColumnSchemas(),
          branch.projectionScalarSchemas());
      if (declared == null) {
        return null;
      }
      int declaredType = JdbcTypeMapper.mapSchemaToJdbcType(declared);
      return declaredType == Types.TIME || declaredType == Types.TIME_WITH_TIMEZONE ? declared : null;
    } catch (IllegalArgumentException incompatible) {
      // An incompatible declaration leaves the merge to the branch's source
      // schema, which runtime datetime validation reports.
      return null;
    }
  }

  /**
   * Merges a branch column into the common set-operation declaration. Local
   * timestamp representations take precedence over UTC timestamp encodings,
   * independently of branch order. Two declarations of the same temporal family
   * keep the widest declared fractional-second precision, wall-clock TIME
   * declarations without a temporal descriptor combine through the shared
   * datetime rule, and mixing TIME with TIME WITH TIME ZONE keeps the widest
   * precision in the offset family (ISO/IEC 9075-2 9.5 SR 3 e). Temporal branches
   * merge through their declared schema when the branch declares one, so a cast
   * or literal keeps its declared precision instead of the storage type's.
   *
   * @param types
   *          common JDBC types
   * @param schemas
   *          common source schemas
   * @param index
   *          output position
   * @param type
   *          branch JDBC type
   * @param schema
   *          branch schema, or null
   * @param numeric
   *          branch numeric descriptor, or null
   * @param declared
   *          branch declared temporal schema, or null
   * @throws SQLException
   *           if branch types are incompatible
   */
  private void mergeSetColumn(List<Integer> types, List<Schema> schemas, int index, int type, Schema schema,
      NumericType numeric, Schema declared) throws SQLException {
    int previous = types.get(index);
    if (type == Types.NULL) {
      return;
    }
    Schema branch = declared != null ? declared : schema;
    if (previous == Types.NULL) {
      types.set(index, numeric == null ? type : numeric.jdbcType());
      schemas.set(index, branch);
      return;
    }
    Schema prior = schemas.get(index);
    NumericType previousNumeric = NumericType.of(previous, prior);
    if (IntervalType.matches(prior) && IntervalType.matches(branch)) {
      schemas.set(index, IntervalType.common(prior, branch));
    } else if (previousNumeric != null && numeric != null) {
      NumericType common = previousNumeric.common(numeric);
      types.set(index, common.jdbcType());
      schemas.set(index, common.schema());
    } else if ((previous == Types.TIME && type == Types.TIME_WITH_TIMEZONE)
        || (type == Types.TIME && previous == Types.TIME_WITH_TIMEZONE)) {
      types.set(index, Types.TIME_WITH_TIMEZONE);
      // The combined declaration has a time zone because one branch does and
      // keeps the widest declared precision (ISO/IEC 9075-2 9.5 SR 3 e).
      schemas.set(index, IntervalExpressionTypes.commonOffsetTime(prior, branch));
    } else if ((previous == Types.TIMESTAMP && type == Types.TIMESTAMP_WITH_TIMEZONE)
        || (type == Types.TIMESTAMP && previous == Types.TIMESTAMP_WITH_TIMEZONE)) {
      types.set(index, Types.TIMESTAMP_WITH_TIMEZONE);
      schemas.set(index, TemporalValueType.OFFSET_TIMESTAMP.schema());
    } else if (JdbcTypeMapper.isCharacterType(previous) && JdbcTypeMapper.isCharacterType(type) && previous != type) {
      JDBCType common = JdbcTypeMapper.commonCharacterType(previous, type);
      types.set(index, common.getVendorTypeNumber());
      schemas.set(index, JdbcTypeMapper.declaredSchema(common));
    } else if (JdbcTypeMapper.isBinaryType(previous) && JdbcTypeMapper.isBinaryType(type)) {
      JDBCType common = JdbcTypeMapper.commonBinaryType(previous, type);
      types.set(index, common.getVendorTypeNumber());
      schemas.set(index, JdbcTypeMapper.declaredSchema(common));
    } else if (previous != type) {
      throw new SQLException("Set operation components must use compatible column types", "42000");
    } else if (prior != null && branch != null
        && (previous == Types.TIMESTAMP || isTemporalArray(prior) && isTemporalArray(branch))) {
      schemas.set(index, StructArrayTypes.common(prior, branch));
    } else if (!Objects.equals(prior, branch)) {
      TemporalValueType temporal = TemporalValueType.fromSchema(prior);
      TemporalValueType branchTemporal = TemporalValueType.fromSchema(branch);
      if (temporal != null && temporal == branchTemporal && temporal.jdbcType() == type) {
        // Same-family temporal declarations combine through the shared
        // datetime rule so the widest declared fractional-second precision
        // survives and every branch's character text and JSON render the
        // same digit count.
        schemas.set(index, IntervalExpressionTypes.commonTemporal(prior, branch));
        return;
      }
      if (temporal == null && branchTemporal == null && prior != null && branch != null && type == Types.TIME) {
        // Wall-clock TIME declarations without a temporal descriptor combine
        // through the shared datetime rule like the TIMESTAMP branch above,
        // so stored logical types and declared precisions alike keep the
        // widest digits and every branch renders the same width. Declarations
        // that carry a descriptor keep their lossless representation below.
        schemas.set(index, IntervalExpressionTypes.commonTemporal(prior, branch));
        return;
      }
      if (temporal == null) {
        temporal = branchTemporal;
      } else if (temporal == TemporalValueType.UTC_TIMESTAMP && branchTemporal == TemporalValueType.LOCAL_TIMESTAMP) {
        temporal = TemporalValueType.LOCAL_TIMESTAMP;
      } else if (temporal == TemporalValueType.UTC_TIMESTAMP
          && branchTemporal == TemporalValueType.JDBC_LOCAL_TIMESTAMP) {
        temporal = TemporalValueType.JDBC_LOCAL_TIMESTAMP;
      } else if (temporal == TemporalValueType.JDBC_LOCAL_TIMESTAMP
          && branchTemporal == TemporalValueType.LOCAL_TIMESTAMP) {
        temporal = TemporalValueType.LOCAL_TIMESTAMP;
      }
      schemas.set(index, temporal != null && temporal.jdbcType() == type ? temporal.schema() : null);
    }
  }

  /**
   * Normalizes numeric and java.time branches before duplicate counting or
   * ordering. Already normalized numeric branches and unchanged rows retain their
   * snapshots.
   *
   * @param components
   *          rows of each branch
   * @param componentTypes
   *          normalized branch types, with null for unknown representations
   * @param componentSchemas
   *          source declarations of each branch's values
   * @param types
   *          resolved output types
   * @param schemas
   *          resolved source schemas
   * @throws SQLException
   *           if a numeric conversion loses data or temporal input is invalid
   */
  private void coerceSetRows(List<List<List<Object>>> components, List<List<NumericType>> componentTypes,
      List<List<Schema>> componentSchemas, List<Integer> types, List<Schema> schemas) throws SQLException {
    List<NumericType> numericTypes = new ArrayList<>(types.size());
    List<TemporalValueType> temporalTypes = new ArrayList<>(types.size());
    for (int col = 0; col < types.size(); col++) {
      numericTypes.add(NumericType.of(types.get(col), schemas.get(col)));
      temporalTypes.add(TemporalValueType.fromSchema(schemas.get(col)));
    }
    for (int component = 0; component < components.size(); component++) {
      List<Integer> conversions = new ArrayList<>();
      for (int col = 0; col < types.size(); col++) {
        if (temporalTypes.get(col) != null
            || isTemporalArray(schemas.get(col))
                && !Objects.equals(schemas.get(col), componentSchemas.get(component).get(col))
            || numericTypes.get(col) != null && !numericTypes.get(col).equals(componentTypes.get(component).get(col))) {
          conversions.add(col);
        }
      }
      if (conversions.isEmpty()) {
        continue;
      }
      List<List<Object>> rows = components.get(component);
      for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
        List<Object> original = rows.get(rowIndex);
        List<Object> converted = null;
        for (int col : conversions) {
          Object raw = original.get(col);
          Object value;
          try {
            value = raw == null
                ? null
                : temporalTypes.get(col) != null || isTemporalArray(schemas.get(col))
                    ? normalizeSetTemporal(raw, componentSchemas.get(component).get(col), schemas.get(col))
                    : numericTypes.get(col).convert(raw);
          } catch (DateTimeException e) {
            throw new SQLException("Invalid temporal value in set operation", "22007", e);
          }
          if (value != original.get(col)) {
            if (converted == null) {
              converted = new ArrayList<>(original);
            }
            converted.set(col, value);
          }
        }
        if (converted != null) {
          rows.set(rowIndex, materializeRow(converted));
        }
      }
    }
  }

  /**
   * Identifies datetime ARRAY declarations that retain source conversion
   * metadata.
   *
   * @param schema
   *          source or common declaration
   * @return whether ARRAY leaves are datetime values
   */
  private static boolean isTemporalArray(Schema schema) {
    Schema root = JdbcTypeMapper.nonNullSchema(schema);
    return root != null && root.getType() == Schema.Type.ARRAY && TemporalOperands.temporalElements(root);
  }

  /**
   * Converts set values from their source declaration into the common datetime
   * type.
   *
   * @param value
   *          branch value
   * @param source
   *          branch declaration, or null when unknown
   * @param target
   *          common declaration
   * @return converted scalar or nested ARRAY
   */
  private static Object normalizeSetTemporal(Object value, Schema source, Schema target) {
    if (value == null) {
      return null;
    }
    Schema from = JdbcTypeMapper.nonNullSchema(source);
    Schema to = JdbcTypeMapper.nonNullSchema(target);
    if (to.getType() == Schema.Type.ARRAY) {
      Iterable<?> elements = TemporalOperands.elementsOf(value);
      if (elements == null) {
        return value;
      }
      Schema elementSource = from != null && from.getType() == Schema.Type.ARRAY ? from.getElementType() : null;
      List<Object> result = new ArrayList<>();
      for (Object element : elements) {
        result.add(normalizeSetTemporal(element, elementSource, to.getElementType()));
      }
      return Collections.unmodifiableList(result);
    }
    TemporalValueType temporal = TemporalValueType.fromSchema(to);
    if (temporal == TemporalValueType.OFFSET_TIMESTAMP && value instanceof Timestamp timestamp && from != null
        && AvroCoercions.utcTimestamp(from)) {
      return timestamp.toInstant().atOffset(ZoneOffset.UTC);
    }
    return temporal == null ? value : temporal.normalize(value);
  }

  /**
   * Resolves key normalization once for the common set-operation output types.
   * Known numeric columns have already been coerced; OTHER columns may still
   * contain mixed Integer and Long values that must compare as one number.
   *
   * @param sqlTypes
   *          final output JDBC types
   * @return a key function retaining compatible scalar rows without copying
   */
  private UnaryOperator<List<Object>> setKeyFunction(List<Integer> sqlTypes) {
    if (!sqlTypes.contains(Types.OTHER)) {
      return row -> RelationalKeys.row(row, false);
    }
    boolean[] normalizeColumns = new boolean[sqlTypes.size()];
    for (int column = 0; column < sqlTypes.size(); column++) {
      normalizeColumns[column] = sqlTypes.get(column) == Types.OTHER;
    }
    return row -> RelationalKeys.row(row, normalizeColumns);
  }

  /**
   * Evaluate the list of set operation components honoring SQL operator
   * precedence (INTERSECT before UNION/UNION ALL/EXCEPT/EXCEPT ALL).
   *
   * @param components
   *          parsed set operation components in encounter order
   * @param rowsPerComponent
   *          materialized rows corresponding to each component
   * @param keyFunction
   *          key normalization policy for the final output column types
   * @return combined rows representing the full set operation result
   * @throws SQLException
   *           if an unsupported operator is encountered or if evaluation fails
   */
  private List<List<Object>> evaluateSetOperation(List<SqlParser.SetComponent> components,
      List<List<List<Object>>> rowsPerComponent, UnaryOperator<List<Object>> keyFunction) throws SQLException {
    if (components.isEmpty()) {
      return List.of();
    }
    List<List<List<Object>>> valueStack = new ArrayList<>();
    List<SqlParser.SetOperator> operatorStack = new ArrayList<>();
    valueStack.add(new ArrayList<>(rowsPerComponent.getFirst()));
    for (int i = 1; i < components.size(); i++) {
      SqlParser.SetOperator operator = components.get(i).operator();
      if (operator == SqlParser.SetOperator.FIRST) {
        throw new SQLException("Unexpected FIRST operator in set operation evaluation");
      }
      while (!operatorStack.isEmpty() && precedence(operatorStack.getLast()) >= precedence(operator)) {
        SqlParser.SetOperator top = operatorStack.removeLast();
        List<List<Object>> right = valueStack.removeLast();
        List<List<Object>> left = valueStack.removeLast();
        valueStack.add(applySetOperator(left, right, top, keyFunction));
      }
      operatorStack.add(operator);
      valueStack.add(new ArrayList<>(rowsPerComponent.get(i)));
    }
    while (!operatorStack.isEmpty()) {
      SqlParser.SetOperator top = operatorStack.removeLast();
      List<List<Object>> right = valueStack.removeLast();
      List<List<Object>> left = valueStack.removeLast();
      valueStack.add(applySetOperator(left, right, top, keyFunction));
    }
    return valueStack.isEmpty() ? List.<List<Object>>of() : valueStack.getFirst();
  }

  /**
   * Determine the evaluation precedence for a set operator. Higher numbers
   * represent higher precedence.
   *
   * @param operator
   *          set operator to evaluate
   * @return precedence rank used for evaluation ordering
   * @throws SQLException
   *           if an unsupported operator is encountered
   */
  private int precedence(SqlParser.SetOperator operator) throws SQLException {
    return switch (operator) {
      case INTERSECT, INTERSECT_ALL -> 2;
      case UNION, UNION_ALL, EXCEPT, EXCEPT_ALL -> 1;
      default -> throw new SQLException("Unsupported set operator: " + operator);
    };
  }

  /**
   * Apply a set operator to two operand result sets.
   *
   * @param left
   *          left operand rows
   * @param right
   *          right operand rows
   * @param operator
   *          operator describing how to combine the operands
   * @param keyFunction
   *          key normalization policy for the final output column types
   * @return combined rows representing the operator result
   * @throws SQLException
   *           if the operator is not supported
   */
  private List<List<Object>> applySetOperator(List<List<Object>> left, List<List<Object>> right,
      SqlParser.SetOperator operator, UnaryOperator<List<Object>> keyFunction) throws SQLException {
    return switch (operator) {
      case UNION -> mergeDistinct(left, right, keyFunction);
      case UNION_ALL -> {
        List<List<Object>> combined = new ArrayList<>(left.size() + right.size());
        combined.addAll(left);
        combined.addAll(right);
        yield combined;
      }
      case INTERSECT -> intersectDistinct(left, right, keyFunction);
      case INTERSECT_ALL -> intersectAll(left, right, keyFunction);
      case EXCEPT -> exceptDistinct(left, right, keyFunction);
      case EXCEPT_ALL -> exceptAll(left, right, keyFunction);
      default -> throw new SQLException("Unsupported set operator: " + operator);
    };
  }

  /**
   * Create an immutable snapshot of the provided row while permitting
   * {@code null} values.
   *
   * @param row
   *          mutable row populated from a {@link ResultSet}
   * @return an immutable copy of {@code row}
   */
  private List<Object> materializeRow(List<Object> row) {
    return Collections.unmodifiableList(new ArrayList<>(row));
  }

  /**
   * Apply set operation ORDER BY semantics to the materialized rows.
   *
   * @param rows
   *          materialized row data
   * @param labels
   *          column labels used for ORDER BY name resolution
   * @param sqlTypes
   *          common output JDBC types
   * @param valueSchemas
   *          retained output schemas, including interval types
   * @param orderBy
   *          order specification parsed from the set operation query
   * @return the ordered rows with their ORDER BY key values (or the original rows
   *         without keys when no ordering is requested)
   * @throws SQLException
   *           if an ORDER BY key carries neither position, label, nor expression
   * @throws IllegalArgumentException
   *           if a positional reference is outside the set result or an ORDER BY
   *           column cannot be resolved, even when the result is empty, with
   *           SQLState 42000
   */
  private SetOrdering applySetOrdering(List<List<Object>> rows, List<String> labels, List<Integer> sqlTypes,
      List<Schema> valueSchemas, List<SqlParser.SetOrder> orderBy) throws SQLException {
    if (orderBy == null || orderBy.isEmpty()) {
      return new SetOrdering(rows, List.of(), List.of());
    }
    // Resolve every key before the empty-result shortcut so invalid
    // positional references and unknown labels still fail on an empty result.
    Map<String, Integer> labelIndexes = new HashMap<>();
    for (int i = 0; i < labels.size(); i++) {
      String key = Identifier.lookupKey(labels.get(i));
      if (key != null) {
        labelIndexes.put(key, i);
      }
    }
    Predicate<String> schemaColumns = MaterializedNames.lookupKeys(labelIndexes.keySet());
    List<ResolvedSetOrder> resolved = new ArrayList<>(orderBy.size());
    boolean hasExpressions = false;
    for (SqlParser.SetOrder order : orderBy) {
      int index;
      if (order.ordinal() != null) {
        // The literal is range-checked as written, so diagnostics preserve
        // non-canonical forms such as 099.
        index = OrderingUtil.position(order.ordinal(), labels.size()) - 1;
      } else if (order.expression() == null) {
        if (order.columnLabel() == null) {
          throw new SQLException("Set operation ORDER BY requires column index, label, or expression");
        }
        String lookupKey = Identifier.lookupKey(order.columnLabel());
        Integer mapped = lookupKey == null ? null : labelIndexes.get(lookupKey);
        if (mapped == null && lookupKey != null) {
          // A quoted lowercase reference falls back to the unquoted label,
          // matching single-select ORDER BY resolution (#385).
          String alternative = ColumnMappingUtil.alternativeColumnKey(lookupKey);
          mapped = alternative == null ? null : labelIndexes.get(alternative);
        }
        if (mapped == null) {
          throw SqlExceptions.syntaxFailure("Unknown set operation ORDER BY column: " + order.columnLabel());
        }
        index = mapped;
      } else {
        Set<String> expressionColumns = ColumnsUsed.inWhere(order.expression(), schemaColumns);
        for (String column : expressionColumns) {
          if (column == null) {
            continue;
          }
          String lookupKey = Identifier.lookupKey(column);
          if (lookupKey == null || !labelIndexes.containsKey(lookupKey)) {
            throw SqlExceptions.syntaxFailure("Unknown set operation ORDER BY expression column: " + column);
          }
        }
        index = -1;
        hasExpressions = true;
      }
      resolved.add(new ResolvedSetOrder(index, order.asc(), order.expression(), order.nullOrdering()));
    }
    if (rows.isEmpty()) {
      return new SetOrdering(rows, List.of(), List.of());
    }
    ValueExpressionEvaluator evaluator = null;
    Schema setOrderSchema = null;
    if (hasExpressions) {
      setOrderSchema = buildSetOrderSchema(labels, sqlTypes, valueSchemas);
      CorrelationMappings mappings = new CorrelationMappings(List.of(), Map.of(), Map.of(), Map.of());
      evaluator = new ValueExpressionEvaluator(setOrderSchema, null, mappings, WindowState.empty());
    }

    List<SortableSetRow> sortableRows = new ArrayList<>(rows.size());
    for (List<Object> row : rows) {
      List<Object> keys = new ArrayList<>(resolved.size());
      for (ResolvedSetOrder order : resolved) {
        Object keyVal;
        if (order.expression() != null) {
          keyVal = evaluateSetOrderExpression(order.expression(), row, labels, setOrderSchema, evaluator);
        } else {
          keyVal = row.get(order.index());
        }
        keys.add(keyVal);
      }
      sortableRows.add(new SortableSetRow(row, keys));
    }

    sortableRows.sort((left, right) -> compareSetRows(left.keys(), right.keys(), resolved));
    List<List<Object>> sorted = new ArrayList<>(sortableRows.size());
    List<List<Object>> sortedKeys = new ArrayList<>(sortableRows.size());
    for (SortableSetRow sortableRow : sortableRows) {
      sorted.add(sortableRow.row());
      sortedKeys.add(sortableRow.keys());
    }
    return new SetOrdering(sorted, sortedKeys, resolved);
  }

  /**
   * Apply set operation OFFSET and FETCH processing to the provided rows using
   * the 7.13 GR 6 and GR 7 row limiting rules: the OFFSET removal runs first, the
   * FETCH count or PERCENT value bounds the window, WITH TIES retains the peers
   * of the last retained row under the set sort specifications, and the
   * non-standard LIMIT clause caps the final window as a hard output limit.
   *
   * @param ordering
   *          ordered rows with their ORDER BY key values
   * @param limit
   *          limit value (-1 to disable)
   * @param limitCap
   *          the original LIMIT clause value (-1 when absent), a hard cap on the
   *          final window
   * @param offset
   *          number of rows to skip before emitting results
   * @param percent
   *          the FETCH PERCENT value (GR 7 b ii), or {@code null} when the clause
   *          does not use PERCENT
   * @param withTies
   *          whether WITH TIES retains the peers of the last retained row
   * @return a view of {@code rows} honoring the requested limit/offset/fetch
   */
  private List<List<Object>> applySetLimitOffset(SetOrdering ordering, int limit, int limitCap, int offset,
      BigDecimal percent, boolean withTies) {
    List<List<Object>> rows = ordering.rows();
    if (rows.isEmpty()) {
      return rows;
    }
    BiPredicate<List<Object>, List<Object>> peers = null;
    if (withTies && !ordering.keys().isEmpty()) {
      List<ResolvedSetOrder> orders = ordering.orders();
      peers = (left, right) -> compareSetRows(left, right, orders) == 0;
    }
    // The peer relation reads the ORDER BY key values, so the window scans the
    // aligned key list; the resulting bounds index the output rows.
    List<List<Object>> window = ordering.keys().isEmpty() ? rows : ordering.keys();
    FetchSlicer.Bounds bounds = FetchSlicer.bounds(window, offset, limit, limitCap, percent, withTies, peers);
    return new ArrayList<>(rows.subList(bounds.start(), bounds.end()));
  }

  /**
   * Merge set operation components using DISTINCT semantics. Known scalar numeric
   * columns share the common set type; OTHER columns normalize mixed whole-number
   * representations as well as nested content. All duplicates present in the
   * accumulated rows or the incoming rows are removed while preserving the
   * original encounter order.
   *
   * @param accumulated
   *          rows previously materialized
   * @param incoming
   *          rows produced by the current component
   * @param keyFunction
   *          key normalization policy for the final output column types
   * @return a combined list containing only distinct rows
   */
  private List<List<Object>> mergeDistinct(List<List<Object>> accumulated, List<List<Object>> incoming,
      UnaryOperator<List<Object>> keyFunction) {
    LinkedHashSet<List<Object>> unique = new LinkedHashSet<>(accumulated.size() + incoming.size());
    List<List<Object>> result = new ArrayList<>(accumulated.size() + incoming.size());
    for (List<Object> row : accumulated) {
      List<Object> key = keyFunction.apply(row);
      if (unique.add(key)) {
        result.add(row);
      }
    }
    for (List<Object> row : incoming) {
      List<Object> key = keyFunction.apply(row);
      if (unique.add(key)) {
        result.add(row);
      }
    }
    return result;
  }

  /**
   * Compute the DISTINCT intersection between the accumulated rows and the
   * provided incoming rows while preserving the encounter order from the
   * accumulated input.
   *
   * @param accumulated
   *          rows previously materialized
   * @param incoming
   *          rows produced by the current set operation component
   * @param keyFunction
   *          key normalization policy for the final output column types
   * @return a list containing rows that appear in both inputs without duplicates
   */
  private List<List<Object>> intersectDistinct(List<List<Object>> accumulated, List<List<Object>> incoming,
      UnaryOperator<List<Object>> keyFunction) {
    if (accumulated.isEmpty() || incoming.isEmpty()) {
      return new ArrayList<>();
    }
    LinkedHashSet<List<Object>> incomingSet = new LinkedHashSet<>(incoming.stream().map(keyFunction).toList());
    LinkedHashSet<List<Object>> result = new LinkedHashSet<>();
    List<List<Object>> ordered = new ArrayList<>();
    for (List<Object> row : accumulated) {
      List<Object> key = keyFunction.apply(row);
      if (incomingSet.contains(key) && result.add(key)) {
        ordered.add(row);
      }
    }
    return new ArrayList<>(ordered);
  }

  /**
   * Compute the multiset intersection between the accumulated rows and the
   * provided incoming rows while preserving encounter order from the accumulated
   * input and respecting duplicate counts.
   *
   * @param accumulated
   *          rows previously materialized
   * @param incoming
   *          rows produced by the current set operation component
   * @param keyFunction
   *          key normalization policy for the final output column types
   * @return a list containing rows that appear in both inputs according to
   *         INTERSECT ALL semantics
   */
  private List<List<Object>> intersectAll(List<List<Object>> accumulated, List<List<Object>> incoming,
      UnaryOperator<List<Object>> keyFunction) {
    if (accumulated.isEmpty() || incoming.isEmpty()) {
      return new ArrayList<>();
    }
    Map<List<Object>, Integer> remaining = new HashMap<>();
    for (List<Object> row : incoming) {
      List<Object> key = keyFunction.apply(row);
      remaining.merge(key, 1, Integer::sum);
    }
    List<List<Object>> result = new ArrayList<>();
    for (List<Object> row : accumulated) {
      List<Object> key = keyFunction.apply(row);
      Integer count = remaining.get(key);
      if (count != null && count > 0) {
        result.add(row);
        if (count == 1) {
          remaining.remove(key);
        } else {
          remaining.put(key, count - 1);
        }
      }
    }
    return result;
  }

  /**
   * Compute the DISTINCT difference between the accumulated rows and the provided
   * incoming rows while preserving the encounter order from the accumulated
   * input.
   *
   * @param accumulated
   *          rows previously materialized
   * @param incoming
   *          rows produced by the current set operation component
   * @param keyFunction
   *          key normalization policy for the final output column types
   * @return a list containing rows that appear only in the left operand
   */
  private List<List<Object>> exceptDistinct(List<List<Object>> accumulated, List<List<Object>> incoming,
      UnaryOperator<List<Object>> keyFunction) {
    if (accumulated.isEmpty()) {
      return new ArrayList<>();
    }
    if (incoming.isEmpty()) {
      return mergeDistinct(accumulated, List.of(), keyFunction);
    }
    LinkedHashSet<List<Object>> incomingSet = new LinkedHashSet<>(incoming.stream().map(keyFunction).toList());
    LinkedHashSet<List<Object>> emitted = new LinkedHashSet<>();
    List<List<Object>> ordered = new ArrayList<>();
    for (List<Object> row : accumulated) {
      List<Object> key = keyFunction.apply(row);
      if (!incomingSet.contains(key) && emitted.add(key)) {
        ordered.add(row);
      }
    }
    return new ArrayList<>(ordered);
  }

  /**
   * Compute the multiset difference between the accumulated rows and the provided
   * incoming rows while preserving the encounter order from the left operand and
   * respecting duplicate counts.
   *
   * @param accumulated
   *          rows previously materialized
   * @param incoming
   *          rows produced by the current set operation component
   * @param keyFunction
   *          key normalization policy for the final output column types
   * @return a list containing rows that remain after applying EXCEPT ALL
   *         semantics
   */
  private List<List<Object>> exceptAll(List<List<Object>> accumulated, List<List<Object>> incoming,
      UnaryOperator<List<Object>> keyFunction) {
    if (accumulated.isEmpty()) {
      return new ArrayList<>();
    }
    if (incoming.isEmpty()) {
      return new ArrayList<>(accumulated);
    }
    Map<List<Object>, Integer> remaining = new HashMap<>();
    for (List<Object> row : incoming) {
      List<Object> key = keyFunction.apply(row);
      remaining.merge(key, 1, Integer::sum);
    }
    List<List<Object>> result = new ArrayList<>();
    for (List<Object> row : accumulated) {
      List<Object> key = keyFunction.apply(row);
      Integer count = remaining.get(key);
      if (count == null) {
        result.add(row);
      } else if (count == 1) {
        remaining.remove(key);
      } else {
        remaining.put(key, count - 1);
      }
    }
    return result;
  }

  /**
   * Compare two rows using the resolved set operation ORDER BY specification.
   *
   * @param left
   *          left row
   * @param right
   *          right row
   * @param orders
   *          resolved order directives
   * @return comparison result consistent with SQL ordering semantics
   */
  private int compareSetRows(List<Object> left, List<Object> right, List<ResolvedSetOrder> orders) {
    for (int i = 0; i < orders.size(); i++) {
      ResolvedSetOrder order = orders.get(i);
      Object lv = left.get(i);
      Object rv = right.get(i);
      int cmp;
      if (lv == null || rv == null) {
        cmp = OrderingUtil.compareNulls(lv, rv, order.asc(), order.nullOrdering());
      } else {
        cmp = compareSetValues(lv, rv);
        if (!order.asc()) {
          cmp = -cmp;
        }
      }
      if (cmp != 0) {
        return cmp;
      }
    }
    return 0;
  }

  /**
   * Compare two non-null scalar values following SQL type promotion rules used by
   * the engine.
   *
   * @param left
   *          left value
   * @param right
   *          right value
   * @return negative when {@code left < right}, zero when equal, positive when
   *         {@code left > right}
   */
  private int compareSetValues(Object left, Object right) {
    if (left instanceof CharSequence && right instanceof CharSequence) {
      return SqlComparisons.typedCompare(left, right);
    }
    if (left instanceof Number lNum && right instanceof Number rNum) {
      return SqlComparisons.compareNumbers(lNum, rNum);
    }
    if (left instanceof Boolean lBool && right instanceof Boolean rBool) {
      return Boolean.compare(lBool, rBool);
    }
    if (left instanceof Timestamp lTs && right instanceof Timestamp rTs) {
      return Long.compare(lTs.getTime(), rTs.getTime());
    }
    if (left instanceof Date lDate && right instanceof Date rDate) {
      return Long.compare(lDate.getTime(), rDate.getTime());
    }
    if (left instanceof Time lTime && right instanceof Time rTime) {
      return Long.compare(lTime.getTime(), rTime.getTime());
    }
    if (left instanceof TemporalInterval lInterval && right instanceof TemporalInterval rInterval) {
      return lInterval.compareTo(rInterval);
    }
    if (left instanceof Comparable<?> comparable && right != null && comparable.getClass().isInstance(right)) {
      @SuppressWarnings("unchecked")
      Comparable<Object> cmp = (Comparable<Object>) comparable;
      return cmp.compareTo(right);
    }
    return SqlComparisons.typedCompare(left, right);
  }

  private Schema buildSetOrderSchema(List<String> labels, List<Integer> sqlTypes, List<Schema> valueSchemas) {
    if (labels == null || labels.isEmpty()) {
      return SchemaBuilder.record("set_order").fields().endRecord();
    }
    Schema schema = Schema.createRecord("set_order", null, null, false);
    List<Field> fields = new ArrayList<>(labels.size());
    Set<String> used = new LinkedHashSet<>();
    for (int i = 0; i < labels.size(); i++) {
      String label = labels.get(i);
      Schema retained = valueSchemas.get(i);
      Schema baseType = IntervalType.matches(retained) || TemporalValueType.fromSchema(retained) != null
          ? retained
          : mapSqlTypeToAvroType(sqlTypes, i);
      Schema union = Schema.createUnion(List.of(Schema.create(Schema.Type.NULL), baseType));
      Field field = new Field(MaterializedNames.allocate(label, used), union, null, Field.NULL_DEFAULT_VALUE);
      field.addProp(MaterializedNames.LOOKUP_KEY, Identifier.lookupKey(label));
      fields.add(field);
    }
    schema.setFields(fields);
    return schema;
  }

  private Schema mapSqlTypeToAvroType(List<Integer> sqlTypes, int index) {
    Schema.Type type = Schema.Type.STRING;
    if (sqlTypes != null && index >= 0 && index < sqlTypes.size()) {
      Integer sqlType = sqlTypes.get(index);
      if (sqlType != null) {
        type = switch (sqlType) {
          case Types.BOOLEAN, Types.BIT -> Schema.Type.BOOLEAN;
          case Types.TINYINT, Types.SMALLINT, Types.INTEGER -> Schema.Type.INT;
          case Types.BIGINT -> Schema.Type.LONG;
          case Types.FLOAT, Types.REAL, Types.DOUBLE, Types.NUMERIC, Types.DECIMAL -> Schema.Type.DOUBLE;
          case Types.DATE, Types.TIME, Types.TIMESTAMP -> Schema.Type.LONG;
          case Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR, Types.NCHAR, Types.NVARCHAR, Types.LONGNVARCHAR ->
            Schema.Type.STRING;
          default -> Schema.Type.STRING;
        };
      }
    }
    return Schema.create(type);
  }

  private Object evaluateSetOrderExpression(Expression expression, List<Object> row, List<String> labels, Schema schema,
      ValueExpressionEvaluator evaluator) throws SQLException {
    if (expression == null || evaluator == null || schema == null) {
      return null;
    }
    GenericData.Record record = new GenericData.Record(schema);
    for (int i = 0; i < labels.size() && i < row.size(); i++) {
      Schema.Field field = schema.getFields().get(i);
      if (field == null) {
        continue;
      }
      record.put(field.name(), adaptValueForSchema(field.schema(), row.get(i)));
    }
    return evaluator.eval(expression, record);
  }

  private Object adaptValueForSchema(Schema schema, Object value) throws SQLException {
    if (value == null || schema == null) {
      return null;
    }
    Schema base = schema.getType() == Schema.Type.UNION
        ? schema.getTypes().stream().filter(s -> s.getType() != Schema.Type.NULL).findFirst()
            .orElse(Schema.create(Schema.Type.STRING))
        : schema;
    if (IntervalType.matches(base)) {
      return IntervalType.encode((TemporalInterval) value);
    }
    return switch (base.getType()) {
      case BOOLEAN -> (value instanceof Boolean) ? value : Boolean.parseBoolean(value.toString());
      case INT -> {
        if (value instanceof Number) {
          yield ((Number) value).intValue();
        }
        try {
          yield Integer.parseInt(value.toString());
        } catch (NumberFormatException e) {
          throw new SQLException("Cannot convert value to INT: " + value, e);
        }
      }
      case LONG -> {
        switch (value) {
          case Date date -> {
            yield date.getTime();
          }
          case Time time -> {
            yield time.getTime();
          }
          case Timestamp ts -> {
            yield ts.getTime();
          }
          case Number number -> {
            yield number.longValue();
          }
          default -> {
          }
        }
        try {
          yield Long.parseLong(value.toString());
        } catch (NumberFormatException e) {
          throw new SQLException("Cannot convert value to LONG: " + value, e);
        }
      }
      case DOUBLE -> {
        if (value instanceof BigDecimal bigDecimal) {
          yield bigDecimal.doubleValue();
        }
        if (value instanceof Number num) {
          yield num.doubleValue();
        }
        try {
          yield Double.parseDouble(value.toString());
        } catch (NumberFormatException e) {
          throw new SQLException("Cannot convert value to DOUBLE: " + value, e);
        }
      }
      case STRING -> value.toString();
      default -> value;
    };
  }

  /**
   * Internal representation of a set operation ORDER BY directive once column
   * positions have been resolved.
   *
   * @param index
   *          resolved output position
   * @param asc
   *          whether to sort ascending
   * @param expression
   *          computed ordering expression, or {@code null}
   * @param nullOrdering
   *          explicit NULL placement, or {@code null} for the default
   */
  private record ResolvedSetOrder(int index, boolean asc, Expression expression,
      OrderByElement.NullOrdering nullOrdering) {
  }

  private record SortableSetRow(List<Object> row, List<Object> keys) {
  }

  /**
   * Ordered set operation output with its ORDER BY key values.
   *
   * @param rows
   *          the ordered rows
   * @param keys
   *          the rows' ORDER BY key values, aligned with the rows; empty when the
   *          query has no ORDER BY
   * @param orders
   *          the resolved order directives the keys were computed under; empty
   *          when the query has no ORDER BY
   */
  private record SetOrdering(List<List<Object>> rows, List<List<Object>> keys, List<ResolvedSetOrder> orders) {
  }

  /**
   * Materialised result of a common table expression.
   *
   */
  private static final class CteResult {
    private final Schema schema;
    private final List<GenericRecord> rows;
    // Owned by this immutable materialization; fresh correlated/recursive results
    // receive a new cache, while inherited CTE references reuse renamed records.
    private final Map<List<String>, CteResult> aliasedResults = new LinkedHashMap<>();

    /**
     * Creates one materialized CTE with its own alias cache.
     *
     * @param schema
     *          Avro schema describing the rows
     * @param rows
     *          rows produced by this materialization
     */
    private CteResult(Schema schema, List<GenericRecord> rows) {
      this.schema = Objects.requireNonNull(schema, "schema");
      this.rows = List.copyOf(Objects.requireNonNull(rows, "rows"));
    }

    /**
     * Returns the materialized schema.
     *
     * @return the materialized Avro schema
     */
    private Schema schema() {
      return schema;
    }

    /**
     * Returns the rows owned by this materialization.
     *
     * @return the immutable materialized row list
     */
    private List<GenericRecord> rows() {
      return rows;
    }
  }

  /**
   * Reuses validated physical schemas within this prepared plan.
   *
   * @param location
   *          logical input table
   * @param configuration
   *          footer reader configuration
   * @return the plan's validated table
   * @throws SQLException
   *           if a shard cannot be read or has an incompatible schema
   */
  private ParquetTable validatedTable(JParqConnection.TableLocation location, Configuration configuration)
      throws SQLException {
    if (reusablePlan != null) {
      return reusablePlan.table(location, configuration);
    }
    ParquetTable table = validatedTables.get(location);
    if (table == null) {
      table = ParquetTable.validate(location, configuration);
      validatedTables.put(location, table);
    }
    return table;
  }

  /** Plans single-table WHERE conjuncts before opening join inputs. */
  private Map<Integer, FilterPredicate> planJoinPredicates() throws SQLException {
    if (!stmt.getConn().isPredicatePushdown() || parsedSelect.where() == null) {
      return Map.of();
    }
    List<Schema> schemas = new ArrayList<>();
    for (var reference : tableReferences) {
      Schema schema = null;
      if (!reference.isDerivedTable() && reference.subquery() == null && reference.commonTableExpression() == null
          && reference.valueTable() == null && reference.unnest() == null && reference.joinGroup().isEmpty()
          && reference.columnAliases().isEmpty()
          && !InformationSchemaTables.matchesTableReference(reference.tableName())
          && !InformationSchemaColumns.matchesTableReference(reference.tableName())
          && resolveCteResultByName(reference.tableName(), cteResults) == null) {
        var location = stmt.getConn().resolveTable(reference.schemaName(), reference.tableName());
        schema = validatedTable(location, HadoopConfigurations.create()).schema();
      }
      schemas.add(schema);
    }
    Map<Integer, FilterPredicate> predicates = new LinkedHashMap<>();
    for (int index = 0; index < tableReferences.size(); index++) {
      int participant = index;
      var predicate = reusablePlan == null
          ? JoinPredicatePlanner.plan(parsedSelect.where(), tableReferences, schemas, participant)
          : ParquetFilterBuilder.withCorrelatedBindings(
              () -> JoinPredicatePlanner.plan(parsedSelect.where(), tableReferences, schemas, participant));
      if (predicate.isPresent()) {
        predicates.put(index, predicate.get());
      }
    }
    return Map.copyOf(predicates);
  }

  /**
   * Loads join inputs under the current execution's cancellation state, binding
   * the ordering keys and enforcing the DISTINCT ORDER BY select-list rule of
   * 7.13 SR 28 against the joined schema.
   *
   * @param cancellation
   *          shared execution state
   * @return materialized join reader
   * @throws SQLException
   *           if loading fails or execution is canceled
   */
  private JoinRecordReader buildJoinReader(QueryCancellation cancellation) throws SQLException {
    JoinRecordReader joinReader = buildJoinReader(tableReferences, joinPredicates, cancellation);
    expandJoinQualifiedWildcards(joinReader);
    // The joined schema is only known at execution, so the DISTINCT ORDER BY
    // rule is enforced here rather than at prepare time; it applies only when
    // an ORDER BY key exists on a DISTINCT query (issue #631 tracks
    // prepare-time checking).
    if (!parsedSelect.orderBy().isEmpty() || !parsedSelect.preOrderBy().isEmpty()) {
      ValueExpressionEvaluator binding = new ValueExpressionEvaluator(joinReader.schema(), null, List.of(),
          joinReader.qualifierColumnMapping(), joinReader.unqualifiedColumnMapping());
      parsedSelect = SqlParser.resolveInputOrdering(parsedSelect, joinReader.schema(), binding::resolveColumnName);
      if (parsedSelect.distinct()) {
        SubqueryExecutor scopeResolver = new SubqueryExecutor(stmt.getConn(), null, this::subqueryTableColumns);
        SqlParser.validateDistinctSortKeys(parsedSelect, joinReader.schema(), binding::resolveColumnName,
            scopeResolver::scopeColumns);
      }
    }
    validateJoinOutputColumns(joinReader);
    return joinReader;
  }

  /**
   * Materializes one join level while retaining nested grouping boundaries.
   *
   * @param references
   *          ordered inputs at this join level
   * @param predicates
   *          physical filters safe to apply at this level
   * @param cancellation
   *          shared execution cancellation state
   * @return reader over this join level
   * @throws SQLException
   *           if an input or predicate cannot be evaluated
   */
  private JoinRecordReader buildJoinReader(List<SqlParser.TableReference> references,
      Map<Integer, FilterPredicate> predicates, QueryCancellation cancellation) throws SQLException {
    List<JoinRecordReader.JoinTable> tables = new ArrayList<>();
    Map<String, Integer> qualifierIndex = new LinkedHashMap<>();
    for (int referenceIndex = 0; referenceIndex < references.size(); referenceIndex++) {
      cancellation.checkCanceled();
      SqlParser.TableReference ref = references.get(referenceIndex);
      if (!ref.joinGroup().isEmpty()) {
        JoinRecordReader.JoinTable table = materializeJoinGroup(ref, cancellation);
        tables.add(table);
        registerQualifierIndexes(qualifierIndex, table, tables.size() - 1);
        continue;
      }
      if (ref.unnest() != null) {
        JoinRecordReader.JoinTable unnestTable;
        if (tables.isEmpty()) {
          CteResult result = materializeUnnestTable(ref, cteResults);
          unnestTable = new JoinRecordReader.JoinTable(ref.tableAlias(), ref.tableAlias(), result.schema(),
              applySampleToRows(ref.tableSample(), result.rows()), ref.joinType(), ref.joinCondition(),
              ref.usingColumns(), null);
        } else if (ref.unnest().expression() instanceof Column) {
          unnestTable = UnnestTableBuilder.build(ref, tables, qualifierIndex);
        } else {
          unnestTable = materializeUnnestExpression(ref, tables, qualifierIndex);
        }
        tables.add(unnestTable);
        registerQualifierIndexes(qualifierIndex, unnestTable, tables.size() - 1);
        continue;
      }
      if (ref.valueTable() != null) {
        // VALUES inputs can reuse relation names in different nested groups.
        // Materialize this reference rather than consulting the name-only cache.
        CteResult valueResult = materializeValueTable(ref.valueTable(), deriveValueTableName(ref));
        String tableName = deriveValueTableName(ref);
        List<GenericRecord> rows = applySampleToRows(ref.tableSample(), valueResult.rows());
        JoinRecordReader.JoinTable table = new JoinRecordReader.JoinTable(tableName, ref.tableAlias(),
            valueResult.schema(), rows, ref.joinType(), ref.joinCondition(), ref.usingColumns(), null);
        tables.add(table);
        registerQualifierIndexes(qualifierIndex, table, tables.size() - 1);
        continue;
      }
      // A derived reference can carry its inner table name; execute the
      // subquery before dispatching named inputs such as metadata views.
      if (ref.isDerivedTable()) {
        String tableName = ref.tableAlias() != null ? ref.tableAlias() : ref.tableName();
        JoinRecordReader.JoinTable table = ref.lateral()
            ? materializeLateralSubqueryTable(ref, tableName, tables, qualifierIndex)
            : materializeSubqueryTable(ref, tableName);
        validateJoinTableColumns(table.schema(), ref);
        tables.add(table);
        registerQualifierIndexes(qualifierIndex, table, tables.size() - 1);
        continue;
      }
      if (InformationSchemaTables.matchesTableReference(ref.tableName())) {
        rejectTableColumnAliases(ref);
        CteResult infoResult = materializeInformationSchemaTables();
        String infoName = ref.tableAlias() != null ? ref.tableAlias() : ref.tableName();
        List<GenericRecord> rows = applySampleToRows(ref.tableSample(), infoResult.rows());
        JoinRecordReader.JoinTable table = new JoinRecordReader.JoinTable(infoName, ref.tableAlias(),
            infoResult.schema(), rows, ref.joinType(), ref.joinCondition(), ref.usingColumns(), null);
        tables.add(table);
        registerQualifierIndexes(qualifierIndex, table, tables.size() - 1);
        continue;
      }
      if (InformationSchemaColumns.matchesTableReference(ref.tableName())) {
        rejectTableColumnAliases(ref);
        CteResult infoResult = materializeInformationSchemaColumns();
        String infoName = ref.tableAlias() != null ? ref.tableAlias() : ref.tableName();
        List<GenericRecord> rows = applySampleToRows(ref.tableSample(), infoResult.rows());
        JoinRecordReader.JoinTable table = new JoinRecordReader.JoinTable(infoName, ref.tableAlias(),
            infoResult.schema(), rows, ref.joinType(), ref.joinCondition(), ref.usingColumns(), null);
        tables.add(table);
        registerQualifierIndexes(qualifierIndex, table, tables.size() - 1);
        continue;
      }
      CteResult cteResult = null;
      if (ref.commonTableExpression() != null) {
        cteResult = resolveCteResult(ref.commonTableExpression(), cteResults);
      } else if (ref.tableName() != null) {
        cteResult = resolveCteResultByName(ref.tableName(), cteResults);
      }
      if (cteResult != null) {
        cteResult = applyColumnAliases(cteResult, ref);
        validateJoinTableColumns(cteResult.schema(), ref);
        String tableName = ref.tableAlias() != null ? ref.tableAlias() : ref.tableName();
        List<GenericRecord> rows = applySampleToRows(ref.tableSample(), cteResult.rows());
        JoinRecordReader.JoinTable table = new JoinRecordReader.JoinTable(tableName, ref.tableAlias(),
            cteResult.schema(), rows, ref.joinType(), ref.joinCondition(), ref.usingColumns(), null);
        tables.add(table);
        registerQualifierIndexes(qualifierIndex, table, tables.size() - 1);
        continue;
      }
      String tableName = ref.tableName();
      if (tableName == null || tableName.isBlank()) {
        throw new SQLException("JOIN requires explicit table names");
      }
      JParqConnection.TableLocation tableLocation = stmt.getConn().resolveTable(ref.schemaName(), tableName);
      Configuration tableConf = HadoopConfigurations.copy(conf);
      ParquetTable input = validatedTable(tableLocation, tableConf);
      Schema tableSchema = input.schema();
      List<GenericRecord> rows = new ArrayList<>();
      FilterPredicate predicate = predicates.get(referenceIndex);
      try (RecordReader tableReader = cancellation.track(input.open(tableConf, predicate))) {
        GenericRecord record = tableReader.read();
        while (record != null) {
          rows.add(record);
          record = tableReader.read();
        }
      } catch (IOException e) {
        throw new SQLException("Failed to read data for table " + tableName, e);
      }
      if (!ref.columnAliases().isEmpty()) {
        CteResult aliased = applyColumnAliases(new CteResult(tableSchema, rows), ref);
        tableSchema = aliased.schema();
        rows = new ArrayList<>(aliased.rows());
      }
      validateJoinTableColumns(tableSchema, ref);
      rows = applySampleToRows(ref.tableSample(), rows);
      JoinRecordReader.JoinTable table = new JoinRecordReader.JoinTable(tableLocation.tableName(), ref.tableAlias(),
          tableSchema, rows, ref.joinType(), ref.joinCondition(), ref.usingColumns(), null);
      tables.add(table);
      registerQualifierIndexes(qualifierIndex, table, tables.size() - 1);
    }
    try (var executor = createSubqueryExecutor(cancellation)) {
      tables = resolveNaturalUsingColumns(references, tables);
      validateJoinConditions(tables);
      return new JoinRecordReader(tables, executor);
    } catch (IllegalArgumentException e) {
      throw SqlExceptions.wrap("Failed to build join reader", e);
    }
  }

  /**
   * Resolves each {@code NATURAL JOIN} participant's common columns now that all
   * input schemas are materialized, and merges them like a {@code USING} list
   * (7.7 SR 9, GR 1.c). Matching runs through the reader's {@code usingColumns}
   * path rather than an {@code ON} expression so NULL keys never match and outer
   * joins coalesce the merged column.
   *
   * @param references
   *          table references at this join level
   * @param tables
   *          materialized join inputs in declaration order
   * @return join inputs with resolved NATURAL common columns
   */
  private static List<JoinRecordReader.JoinTable> resolveNaturalUsingColumns(List<SqlParser.TableReference> references,
      List<JoinRecordReader.JoinTable> tables) {
    List<Schema.Field> leftFields = null;
    List<JoinRecordReader.JoinTable> resolved = new ArrayList<>(tables.size());
    for (int index = 0; index < tables.size(); index++) {
      JoinRecordReader.JoinTable table = tables.get(index);
      if (index == 0) {
        leftFields = visibleFields(table.schema());
        resolved.add(table);
        continue;
      }
      if (!references.get(index).naturalJoin()) {
        leftFields.addAll(visibleFields(table.schema()));
        resolved.add(table);
        continue;
      }
      JoinRecordReader.NaturalColumns natural = JoinRecordReader.naturalColumns(leftFields, table.schema());
      leftFields = new ArrayList<>(natural.rowTypeFields());
      resolved.add(new JoinRecordReader.JoinTable(table.tableName(), table.alias(), table.schema(), table.rows(),
          table.joinType(), null, natural.usingColumns(), table.correlatedRowsSupplier(), table.nestedQualifiers()));
    }
    return List.copyOf(resolved);
  }

  /**
   * Lists the SQL-visible fields of a join input schema.
   *
   * @param schema
   *          join input schema
   * @return mutable list of visible fields in ordinal order
   */
  private static List<Schema.Field> visibleFields(Schema schema) {
    return schema.getFields().stream().filter(MaterializedNames::isVisible).collect(Collectors.toList());
  }

  /**
   * Materializes a parenthesized join as one input while retaining its names.
   *
   * @param reference
   *          grouped input and its enclosing join condition
   * @param cancellation
   *          shared execution state
   * @return grouped rows, schema, and visible qualifier mappings
   * @throws SQLException
   *           if a nested join or alias list is invalid
   */
  private JoinRecordReader.JoinTable materializeJoinGroup(SqlParser.TableReference reference,
      QueryCancellation cancellation) throws SQLException {
    try (JoinRecordReader nested = buildJoinReader(reference.joinGroup(), Map.of(), cancellation)) {
      List<GenericRecord> rows = new ArrayList<>();
      GenericRecord row;
      while ((row = nested.read()) != null) {
        cancellation.checkCanceled();
        rows.add(row);
      }
      CteResult result = applyColumnAliases(new CteResult(nested.schema(), rows), reference);
      Map<String, Map<String, String>> qualifiers = new LinkedHashMap<>();
      Map<String, Map<String, String>> nestedMappings = nested.qualifierColumnMapping();
      if (reference.tableAlias() == null) {
        for (String qualifier : SqlParser.visibleQualifiers(reference.joinGroup())) {
          Map<String, String> columns = nestedMappings.get(JParqUtil.normalizeQualifier(qualifier));
          if (columns != null) {
            qualifiers.put(qualifier, columns);
          }
        }
      }
      return new JoinRecordReader.JoinTable(null, reference.tableAlias(), result.schema(),
          applySampleToRows(reference.tableSample(), result.rows()), reference.joinType(), reference.joinCondition(),
          reference.usingColumns(), null, qualifiers);
    } catch (IOException e) {
      throw new SQLException("Failed to read parenthesized join", e);
    }
  }

  /**
   * Validates ON references against only the inputs visible at that join step,
   * honoring the shared quoted lowercase name fallback.
   *
   * @param tables
   *          ordered join participants
   * @throws SQLException
   *           if an ON expression references a missing column
   */
  private void validateJoinConditions(List<JoinRecordReader.JoinTable> tables) throws SQLException {
    Set<String> available = new LinkedHashSet<>();
    Map<String, Map<String, String>> qualified = new LinkedHashMap<>();
    for (JoinRecordReader.JoinTable table : tables) {
      Map<String, String> columns = new LinkedHashMap<>();
      for (Field field : table.schema().getFields()) {
        if (MaterializedNames.isVisible(field)) {
          columns.put(MaterializedNames.lookupKey(field), field.name());
        }
      }
      available.addAll(columns.keySet());
      for (var nested : table.nestedQualifiers().entrySet()) {
        qualified.put(JParqUtil.normalizeQualifier(nested.getKey()), nested.getValue());
      }
      String qualifier = table.visibleName();
      if (qualifier != null) {
        qualified.put(JParqUtil.normalizeQualifier(qualifier), columns);
      }
      Set<String> missing = new LinkedHashSet<>();
      Predicate<String> schemaColumns = MaterializedNames.lookupKeys(available);
      for (Column column : ColumnsUsed.referencesInScope(table.joinCondition(), schemaColumns)) {
        String referenceQualifier = column.getTable() == null ? null : column.getTable().getName();
        Set<String> visible = referenceQualifier == null || referenceQualifier.isBlank()
            ? available
            : ColumnMappingUtil.qualifierColumns(qualified, referenceQualifier).keySet();
        if (!containsColumn(visible, normalizeColumnKey(column.getColumnName()))) {
          missing.add(column.toString());
        }
      }
      if (!missing.isEmpty()) {
        throw SqlExceptions.syntaxFailure("Missing columns in JOIN condition: " + String.join(", ", missing));
      }
    }
  }

  /**
   * Rejects alias lists on table inputs without positional alias binding.
   *
   * @param reference
   *          resolved information_schema reference, or null
   * @throws SQLException
   *           if an unsupported table input declares column aliases
   */
  private static void rejectTableColumnAliases(SqlParser.TableReference reference) throws SQLException {
    if (reference != null && !reference.columnAliases().isEmpty()
        && (InformationSchemaTables.matchesTableReference(reference.tableName())
            || InformationSchemaColumns.matchesTableReference(reference.tableName()))) {
      throw SqlExceptions.syntaxFailure(
          "Column alias lists on information_schema inputs are not supported; " + "use a derived table or CTE instead");
    }
  }

  /**
   * Chooses the visible relation name used to scope the renamed column mapping,
   * matching the in-memory branch's alias-first naming.
   *
   * @param baseRef
   *          base table reference carrying the alias list
   * @return alias when present, otherwise the referenced table name
   */
  private String renamingQualifier(SqlParser.TableReference baseRef) {
    String qualifier = parsedSelect.tableAlias() != null ? parsedSelect.tableAlias() : parsedSelect.table();
    if ((qualifier == null || qualifier.isBlank()) && baseRef.tableName() != null && !baseRef.tableName().isBlank()) {
      qualifier = baseRef.tableName();
    }
    return qualifier;
  }

  /**
   * Chooses the visible relation name for column diagnostics.
   *
   * @param reference
   *          input reference, or null
   * @return alias or table name, without exposing a derived input's physical
   *         table
   */
  private static String referenceName(SqlParser.TableReference reference) {
    if (reference == null) {
      return null;
    }
    return reference.tableAlias() != null || reference.isDerivedTable()
        ? reference.tableAlias()
        : reference.tableName();
  }

  /**
   * Validates unqualified references against the combined visible join schema.
   * Qualified references are also checked against their individual inputs.
   *
   * @param reader
   *          combined join schema and qualifier mappings
   * @throws SQLException
   *           if a column is missing
   */
  private void validateJoinOutputColumns(JoinRecordReader reader) throws SQLException {
    final Schema schema = reader.schema();
    validateAmbiguousColumns(parsedSelect, schema, reader.qualifierColumnMapping());
    final Set<String> required = new LinkedHashSet<>();
    List<Expression> expressions = new ArrayList<>(parsedSelect.expressions());
    expressions.add(parsedSelect.where());
    expressions.addAll(parsedSelect.groupByExpressions());
    for (SqlParser.OrderKey key : parsedSelect.orderBy()) {
      expressions.add(key.expression());
    }
    Predicate<String> schemaColumns = MaterializedNames.visibleColumns(schema);
    for (Expression expression : expressions) {
      addColumns(required, ColumnsUsed.inScope(expression, schemaColumns));
    }
    if (tableReferences.stream().anyMatch(ref -> !ref.joinGroup().isEmpty())) {
      Map<String, Map<String, String>> qualifierMapping = reader.qualifierColumnMapping();
      List<Expression> qualifiedExpressions = new ArrayList<>(expressions);
      qualifiedExpressions.add(parsedSelect.having());
      for (Expression expression : qualifiedExpressions) {
        for (Column column : ColumnsUsed.referencesInScope(expression, schemaColumns)) {
          String qualifier = column.getTable() == null ? null : column.getTable().getName();
          validateGroupedQualifier(qualifierMapping, qualifier, column.getColumnName());
        }
      }
      for (SqlParser.OrderKey key : parsedSelect.orderBy()) {
        validateGroupedQualifier(qualifierMapping, key.qualifier(), key.column());
      }
    }
    Set<String> referenced = new LinkedHashSet<>(required);
    for (SqlParser.OrderKey key : parsedSelect.orderBy()) {
      if (key.expression() == null && !isOrdinalReference(key.column()) && !isGroupingFunctionReference(key.column())) {
        addColumn(required, key.column());
      }
    }
    addColumns(required, ColumnsUsed.inScope(parsedSelect.having(), schemaColumns));
    validateRequiredColumns(schema, required, null, parsedSelect.labels(), parsedSelect.columnNames(), referenced);
  }

  /**
   * Validates a qualified reference against the names exported by join groups.
   *
   * @param qualifierMapping
   *          visible qualifier mappings for the join output
   * @param qualifier
   *          optional SQL relation qualifier
   * @param column
   *          SQL column identifier
   * @throws SQLException
   *           if the qualifier does not export the column or its label is
   *           ambiguous
   */
  private static void validateGroupedQualifier(Map<String, Map<String, String>> qualifierMapping, String qualifier,
      String column) throws SQLException {
    if (qualifier == null || qualifier.isBlank()) {
      return;
    }
    Map<String, String> columns = ColumnMappingUtil.qualifierColumns(qualifierMapping, qualifier);
    String columnKey = Identifier.lookupKey(column);
    String canonical = ColumnMappingUtil.equivalentColumn(columns, columnKey);
    if (canonical == null) {
      throw SqlExceptions.syntaxFailure("Missing columns in parenthesized JOIN: " + qualifier + "." + column);
    }
    if ("".equals(canonical)) {
      throw SqlExceptions.ambiguousColumn(qualifier + "." + column);
    }
  }

  /**
   * Ensure that a join participant exposes all columns referenced in the query
   * and join predicates.
   *
   * @param schema
   *          schema describing the join table
   * @param ref
   *          table reference used in the join
   * @throws SQLException
   *           if a referenced column is missing
   */
  private void validateJoinTableColumns(Schema schema, SqlParser.TableReference ref) throws SQLException {
    if (schema == null || ref == null) {
      return;
    }
    Set<String> required = collectColumnsForTable(ref, MaterializedNames.visibleColumns(schema));
    if (ref.usingColumns() != null) {
      required.addAll(ref.usingColumns());
    }
    List<String> labels = parsedSelect == null ? List.of() : parsedSelect.labels();
    List<String> columnNames = parsedSelect == null ? List.of() : parsedSelect.columnNames();
    validateRequiredColumns(schema, required, referenceName(ref), labels, columnNames, required);
  }

  /**
   * Collect all column names referenced for a specific table in the parsed SELECT
   * statement.
   *
   * @param ref
   *          table reference being validated
   * @param schemaColumns
   *          predicate identifying visible source column names
   * @return mutable set of referenced column names (empty if none)
   */
  private Set<String> collectColumnsForTable(SqlParser.TableReference ref, Predicate<String> schemaColumns) {
    if (parsedSelect == null || ref == null) {
      return new LinkedHashSet<>();
    }
    List<String> qualifiers = qualifierList(ref, false);
    if (qualifiers.isEmpty()) {
      return new LinkedHashSet<>();
    }
    boolean singleTable = !parsedSelect.hasMultipleTables();
    List<String> primaryQualifier = singleTable ? qualifierList(ref, true) : List.of();
    Set<String> required = new LinkedHashSet<>();
    collectColumnReferencesFromList(parsedSelect.expressions(), qualifiers, primaryQualifier, required, null,
        schemaColumns);
    collectColumnReferencesFromExpression(parsedSelect.where(), qualifiers, primaryQualifier, required, null,
        schemaColumns);
    for (Expression group : parsedSelect.groupByExpressions()) {
      collectColumnReferencesFromExpression(group, qualifiers, primaryQualifier, required, null, schemaColumns);
    }
    for (SqlParser.OrderKey key : parsedSelect.orderBy()) {
      if (shouldIncludeOrderKey(key, qualifiers, singleTable)) {
        addColumn(required, key.column());
      }
    }
    for (SqlParser.OrderKey key : parsedSelect.preOrderBy()) {
      if (shouldIncludeOrderKey(key, qualifiers, singleTable)) {
        addColumn(required, key.column());
      }
    }
    collectColumnReferencesFromExpression(ref.joinCondition(), qualifiers, primaryQualifier, required, null,
        schemaColumns);
    return required;
  }

  /**
   * Collect column references from a list of expressions using the provided
   * qualifiers.
   *
   * @param expressions
   *          expressions to inspect
   * @param qualifiers
   *          qualifiers that identify the target table
   * @param primaryQualifier
   *          single qualifier to use for unqualified columns (empty when
   *          ambiguous)
   * @param target
   *          set receiving the column names
   * @param referenced
   *          set receiving bound column names, or null
   * @param schemaColumns
   *          predicate identifying visible source column names
   */
  private void collectColumnReferencesFromList(List<Expression> expressions, List<String> qualifiers,
      List<String> primaryQualifier, Set<String> target, Set<String> referenced, Predicate<String> schemaColumns) {
    if (expressions == null || expressions.isEmpty()) {
      return;
    }
    for (Expression expression : expressions) {
      collectColumnReferencesFromExpression(expression, qualifiers, primaryQualifier, target, referenced,
          schemaColumns);
    }
  }

  /**
   * Collect column references from a single expression.
   *
   * @param expression
   *          expression to examine
   * @param qualifiers
   *          qualifiers that identify the target table
   * @param primaryQualifier
   *          single qualifier used when unqualified columns should be included
   * @param target
   *          set receiving the column names
   * @param referenced
   *          set receiving bound column names, or null
   * @param schemaColumns
   *          predicate identifying visible source column names
   */
  private void collectColumnReferencesFromExpression(Expression expression, List<String> qualifiers,
      List<String> primaryQualifier, Set<String> target, Set<String> referenced, Predicate<String> schemaColumns) {
    if (expression == null || target == null) {
      return;
    }
    Set<String> collected = SqlParser.collectQualifiedColumns(expression, qualifiers, false, schemaColumns);
    addColumns(target, collected);
    addColumns(referenced, collected);
    if (primaryQualifier != null && !primaryQualifier.isEmpty()) {
      Set<String> primaryCollected = SqlParser.collectQualifiedColumns(expression, primaryQualifier, schemaColumns);
      addColumns(target, primaryCollected);
      addColumns(referenced, primaryCollected);
    }
  }

  /**
   * Decide if an ORDER BY key should be associated with the current table.
   *
   * @param key
   *          order key from the parsed statement
   * @param qualifiers
   *          qualifiers that map to the current table
   * @param singleTable
   *          flag indicating whether the query only references one table
   * @return true if the column belongs to the table being validated
   */
  private boolean shouldIncludeOrderKey(SqlParser.OrderKey key, List<String> qualifiers, boolean singleTable) {
    if (key == null || key.column() == null) {
      return false;
    }
    if (isOrdinalReference(key.column())) {
      return false;
    }
    if (singleTable) {
      return true;
    }
    return matchesQualifier(key.qualifier(), qualifiers);
  }

  /**
   * Check whether a qualifier matches any of the supplied candidates.
   *
   * @param qualifier
   *          qualifier to compare
   * @param candidates
   *          potential matches
   * @return true if the qualifier matches a candidate
   */
  private boolean matchesQualifier(String qualifier, List<String> candidates) {
    if (qualifier == null || candidates == null || candidates.isEmpty()) {
      return false;
    }
    String normalized = JParqUtil.normalizeQualifier(qualifier);
    for (String candidate : candidates) {
      if (normalized != null && normalized.equals(JParqUtil.normalizeQualifier(candidate))) {
        return true;
      }
    }
    return false;
  }

  /**
   * Build a list of qualifiers for a table reference.
   *
   * @param ref
   *          table reference
   * @param primaryOnly
   *          whether to return a single qualifier for unqualified lookups
   * @return visible aliases or unaliased table names, including schema prefixes
   */
  private List<String> qualifierList(SqlParser.TableReference ref, boolean primaryOnly) {
    if (ref == null) {
      return List.of();
    }
    List<String> qualifiers = SqlParser.visibleQualifiers(List.of(ref));
    return primaryOnly && !qualifiers.isEmpty() ? List.of(qualifiers.getFirst()) : qualifiers;
  }

  private List<GenericRecord> applySampleToRows(SqlParser.TableSampleDefinition sample, List<GenericRecord> rows)
      throws SQLException {
    if (sample == null || rows == null || rows.isEmpty()) {
      return rows;
    }
    try {
      return SamplingRecordReader.sampleRows(rows, sample);
    } catch (IOException e) {
      throw new SQLException("Failed to apply TABLESAMPLE", e);
    }
  }

  private List<GenericRecord> applySampleUnchecked(SqlParser.TableSampleDefinition sample, List<GenericRecord> rows) {
    if (sample == null || rows == null || rows.isEmpty()) {
      return rows;
    }
    try {
      return SamplingRecordReader.sampleRows(rows, sample);
    } catch (IOException e) {
      throw new IllegalStateException("Failed to apply TABLESAMPLE", e);
    }
  }

  private static void registerQualifierIndexes(Map<String, Integer> index, JoinRecordReader.JoinTable table,
      int position) {
    if (index == null || table == null) {
      return;
    }
    // An alias hides the table name, so only the visible name is registered; the
    // bare table name stays addressable for inputs without an alias.
    if (table.alias() == null || table.alias().isBlank()) {
      registerQualifierIndex(index, table.tableName(), position, false);
    } else {
      registerQualifierIndex(index, table.alias(), position, true);
    }
    for (String qualifier : table.nestedQualifiers().keySet()) {
      registerQualifierIndex(index, qualifier, position, true);
    }
  }

  private static void registerQualifierIndex(Map<String, Integer> index, String qualifier, int position,
      boolean failOnConflict) {
    String normalized = JParqUtil.normalizeQualifier(qualifier);
    if (normalized == null) {
      return;
    }
    Integer existing = index.get(normalized);
    if (existing != null) {
      if (existing != position && failOnConflict) {
        throw new IllegalStateException("Duplicate qualifier '" + qualifier + "' resolves to '" + normalized + "'");
      }
      return;
    }
    index.put(normalized, position);
  }

  private void expandJoinQualifiedWildcards(JoinRecordReader joinReader) throws SQLException {
    if (joinReader == null) {
      return;
    }
    if (parsedSelect == null || parsedSelect.qualifiedWildcards().isEmpty()) {
      return;
    }
    Map<String, List<QualifiedExpansionColumn>> qualifierColumns = buildQualifierColumnsForJoin(joinReader);
    if (qualifierColumns.isEmpty()) {
      throw SqlExceptions.syntaxFailure(
          "Unable to resolve columns for qualified wildcard projections: " + parsedSelect.qualifiedWildcards());
    }
    try {
      parsedSelect = SqlParser.expandQualifiedWildcards(parsedSelect, qualifierColumns);
    } catch (IllegalArgumentException e) {
      String message = "Failed to expand qualified wildcard projections: " + e.getMessage();
      if (SqlExceptions.findSqlStateFailure(e) != null) {
        throw SqlExceptions.wrap(message, e);
      }
      throw new SQLSyntaxErrorException(message, "42000", e);
    }
  }

  private Map<String, List<QualifiedExpansionColumn>> buildQualifierColumnsForJoin(JoinRecordReader joinReader) {
    Map<String, List<QualifiedExpansionColumn>> mapping = new LinkedHashMap<>();
    if (joinReader == null) {
      return mapping;
    }
    Map<String, Map<String, String>> qualifierMapping = joinReader.qualifierColumnMapping();
    List<String> columnOrder = joinReader.columnNames();
    Map<String, String> canonicalLabels = joinReader.canonicalLabels();
    if (qualifierMapping == null || qualifierMapping.isEmpty() || columnOrder == null || columnOrder.isEmpty()) {
      return mapping;
    }
    for (SqlParser.TableReference reference : tableReferences) {
      addQualifierColumns(mapping, reference.tableAlias(), qualifierMapping, columnOrder, canonicalLabels);
      addQualifierColumns(mapping, reference.tableName(), qualifierMapping, columnOrder, canonicalLabels);
      if (reference.tableAlias() == null && !reference.joinGroup().isEmpty()) {
        for (String qualifier : SqlParser.visibleQualifiers(reference.joinGroup())) {
          addQualifierColumns(mapping, qualifier, qualifierMapping, columnOrder, canonicalLabels);
        }
      }
    }
    return mapping;
  }

  private void addQualifierColumns(Map<String, List<QualifiedExpansionColumn>> target, String qualifier,
      Map<String, Map<String, String>> qualifierMapping, List<String> columnOrder,
      Map<String, String> canonicalLabels) {
    if (qualifier == null || qualifier.isBlank()) {
      return;
    }
    Identifier qualifierId = Identifier.of(qualifier);
    if (qualifierId == null) {
      return;
    }
    Map<String, String> columns = qualifierMapping.getOrDefault(qualifierId.lookupKey(), Map.of());
    if (columns == null || columns.isEmpty()) {
      return;
    }
    if (columns.containsValue("") && parsedSelect.qualifiedWildcards().stream().anyMatch(
        wildcard -> Identifier.lookupKey(wildcard.qualifier()).equals(Identifier.lookupKey(qualifierId.text())))) {
      throw SqlExceptions.syntaxFailure("Ambiguous column in join alias: " + qualifier
          + "; assign unique column aliases before using a qualified wildcard");
    }
    LinkedHashSet<String> canonical = new LinkedHashSet<>(columns.values());
    List<QualifiedExpansionColumn> ordered = new ArrayList<>();
    for (String columnName : columnOrder) {
      if (canonical.contains(columnName)) {
        String label = canonicalLabels.getOrDefault(columnName, columnName);
        ordered.add(new QualifiedExpansionColumn(label, columnName));
      }
    }
    if (!ordered.isEmpty()) {
      target.putIfAbsent(qualifierId.text(), List.copyOf(ordered));
    }
  }

  private static Map<String, List<QualifiedExpansionColumn>> buildQualifierColumnsForSchema(SqlParser.Select select,
      SqlParser.TableReference baseRef, Schema schema) {
    if (schema == null) {
      return Map.of();
    }
    List<String> columns = schemaColumnNames(schema);
    List<QualifiedExpansionColumn> projections = new ArrayList<>(columns.size());
    for (String column : columns) {
      projections.add(new QualifiedExpansionColumn(MaterializedNames.sqlLabel(schema.getField(column)), column));
    }
    List<QualifiedExpansionColumn> immutable = List.copyOf(projections);
    Map<String, List<QualifiedExpansionColumn>> mapping = new LinkedHashMap<>();
    addSchemaQualifier(mapping, baseRef != null ? baseRef.tableAlias() : null, immutable);
    addSchemaQualifier(mapping, baseRef != null ? baseRef.tableName() : null, immutable);
    addSchemaQualifier(mapping, select.tableAlias(), immutable);
    addSchemaQualifier(mapping, select.table(), immutable);
    return mapping;
  }

  private static void addSchemaQualifier(Map<String, List<QualifiedExpansionColumn>> mapping, String qualifier,
      List<QualifiedExpansionColumn> columns) {
    if (qualifier == null || qualifier.isBlank()) {
      return;
    }
    Identifier identifier = Identifier.of(qualifier);
    if (identifier == null) {
      return;
    }
    String trimmed = qualifier.trim();
    String text = identifier.text();
    mapping.putIfAbsent(text, columns);
    if (!trimmed.equals(text)) {
      mapping.putIfAbsent(trimmed, columns);
    }
  }

  private static List<String> schemaColumnNames(Schema schema) {
    if (schema == null) {
      return List.of();
    }
    List<String> names = new ArrayList<>(schema.getFields().size());
    for (Schema.Field field : schema.getFields()) {
      if (MaterializedNames.isVisible(field)) {
        names.add(field.name());
      }
    }
    return List.copyOf(names);
  }

  /**
   * Materialize a derived table used in a JOIN by executing the associated
   * subquery and adapting the result into {@link GenericRecord} instances.
   *
   * @param ref
   *          table reference describing the derived table
   * @param tableName
   *          SQL-visible name, or null for an anonymous join input
   * @return a {@link JoinRecordReader.JoinTable} backed by the subquery result
   * @throws SQLException
   *           if the subquery fails to execute or cannot be converted into an
   *           Avro representation
   */
  private JoinRecordReader.JoinTable materializeSubqueryTable(SqlParser.TableReference ref, String tableName)
      throws SQLException {
    String sql = ref.subquerySql();
    if (sql == null || sql.isBlank()) {
      throw new SQLException("Missing subquery SQL for derived table");
    }
    List<String> fieldNames = new ArrayList<>();
    List<Schema> valueSchemas = new ArrayList<>();
    SubqueryTableData data = executeSubquery(sql, ref, null, fieldNames, valueSchemas);
    List<GenericRecord> rows = applySampleToRows(ref.tableSample(), data.rows());
    return new JoinRecordReader.JoinTable(tableName, ref.tableAlias(), data.schema(), rows, ref.joinType(),
        ref.joinCondition(), ref.usingColumns(), null);
  }

  /**
   * Materialize a standalone {@code UNNEST} table reference into an in-memory
   * representation. Direct correlated column bindings retain declared element
   * schemas even for null or empty arrays; null arrays produce no rows. Interval
   * elements retain their types through materialization.
   *
   * @param baseRef
   *          the table reference describing the {@code UNNEST} invocation
   * @param cteContext
   *          CTE values visible to subqueries in the argument
   * @return {@link CteResult} containing the unnested rows and schema
   * @throws SQLException
   *           if the {@code UNNEST} expression cannot be evaluated
   */
  private CteResult materializeUnnestTable(SqlParser.TableReference baseRef, Map<Identifier, CteResult> cteContext)
      throws SQLException {
    if (baseRef == null || baseRef.unnest() == null) {
      throw new SQLException("UNNEST table reference cannot be null");
    }
    Schema literalSchema = Schema.createRecord("unnest_literal", null, null, false);
    literalSchema.setFields(List.of());
    GenericData.Record emptyRecord = new GenericData.Record(literalSchema);
    Object evaluated;
    Schema arraySchema;
    try (var executor = new SubqueryExecutor(stmt.getConn(), sql -> prepareSubqueryStatement(sql, cteContext),
        table -> subqueryTableColumns(table, cteContext, null),
        new SubqueryExecutor.ExecutionPlans(validatedTables, operandsPreValidated), null, null, true,
        table -> subqueryTableSchema(table, cteContext, null))) {
      ValueExpressionEvaluator evaluator = new ValueExpressionEvaluator(literalSchema, executor);
      validateUnnestColumns(baseRef.unnest().expression());
      evaluated = evaluator.eval(baseRef.unnest().expression(), emptyRecord);
      arraySchema = ArrayExpressionSchemas.resolve(baseRef.unnest().expression());
    }
    Iterable<?> iterable = JParqUtil.toIterable(evaluated);
    if (iterable == null && evaluated != null) {
      throw new SQLException("UNNEST expression must evaluate to an array or iterable value");
    }
    List<Object> elements = new ArrayList<>();
    if (iterable != null) {
      for (Object element : iterable) {
        elements.add(element);
      }
    }
    Schema elementSchema = arraySchema != null && arraySchema.getType() == Schema.Type.ARRAY
        ? JdbcTypeMapper.nonNullSchema(arraySchema.getElementType())
        : resolveUnnestElementSchema(elements);
    if (elements.stream().anyMatch(Objects::nonNull)) {
      Schema actual = resolveUnnestElementSchema(elements);
      NumericType declaredNumeric = NumericType.of(JdbcTypeMapper.mapSchemaToJdbcType(elementSchema), elementSchema);
      NumericType actualNumeric = NumericType.of(JdbcTypeMapper.mapSchemaToJdbcType(actual), actual);
      if (declaredNumeric != null && actualNumeric != null) {
        elementSchema = declaredNumeric.common(actualNumeric).schema();
      }
    }
    String fallbackAlias = baseRef.tableAlias() != null && !baseRef.tableAlias().isBlank()
        ? baseRef.tableAlias()
        : "unnest";
    UnnestTableBuilder.AliasPlan aliasPlan = UnnestTableBuilder.AliasPlan.build(baseRef.unnest(), elementSchema,
        fallbackAlias);
    Schema unnestSchema = UnnestTableBuilder.buildSchema(baseRef, elementSchema, aliasPlan);
    List<GenericRecord> rows = UnnestTableBuilder.materializeRows(elements, elementSchema, aliasPlan, unnestSchema);
    return new CteResult(unnestSchema, rows);
  }

  /**
   * Rejects unresolved argument columns outside scalar subqueries. Correlated
   * references have already been replaced by typed bindings at this point.
   *
   * @param expression
   *          the standalone UNNEST argument
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for unresolved columns
   */
  private static void validateUnnestColumns(Expression expression) {
    expression.accept(new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(Column column, S context) {
        throw SqlExceptions.syntaxFailure("Column not found in UNNEST argument: " + column);
      }

      @Override
      public <S> Void visit(Select select, S context) {
        return null;
      }
    }, null);
  }

  /**
   * Evaluates a joined UNNEST expression through the existing LATERAL binding and
   * materialization path. Independent arguments reuse their discovery rows as
   * ordinary join inputs; correlated arguments cannot use RIGHT or FULL joins.
   * Direct array columns keep their declared-schema path in
   * {@link UnnestTableBuilder}.
   *
   * @param reference
   *          UNNEST input and its join condition
   * @param priorTables
   *          preceding inputs supplying correlated values
   * @param qualifierIndex
   *          qualifier names mapped to preceding input indexes
   * @return an independent join input or one evaluated for the current preceding
   *         rows
   * @throws SQLException
   *           if argument binding or evaluation fails
   */
  private JoinRecordReader.JoinTable materializeUnnestExpression(SqlParser.TableReference reference,
      List<JoinRecordReader.JoinTable> priorTables, Map<String, Integer> qualifierIndex) throws SQLException {
    SqlParser.UnnestDefinition definition = reference.unnest();
    String sql = "SELECT * FROM UNNEST(" + definition.expression() + ")"
        + (definition.withOrdinality() ? " WITH ORDINALITY" : "") + " AS " + reference.tableAlias();
    if (!definition.columnAliases().isEmpty()) {
      sql += "(" + String.join(", ", definition.columnAliases()) + ")";
    }
    var derived = new SqlParser.TableReference(null, null, reference.tableAlias(), reference.joinType(),
        reference.joinCondition(), null, sql, null, reference.usingColumns(), null, definition, true,
        reference.tableSample(), List.of());
    return materializeLateralSubqueryTable(derived, reference.tableAlias(), priorTables, qualifierIndex);
  }

  /**
   * Resolve the Avro schema describing the elements produced by an {@code UNNEST}
   * expression.
   *
   * @param elements
   *          evaluated elements from the {@code UNNEST} input expression
   * @return schema describing a single element
   * @throws SQLException
   *           if the element type cannot be resolved
   */
  private Schema resolveUnnestElementSchema(List<Object> elements) throws SQLException {
    if (elements != null) {
      for (Object element : elements) {
        if (element instanceof GenericRecord record) {
          Schema schema = JdbcTypeMapper.nonNullSchema(record.getSchema());
          if (schema != null) {
            return schema;
          }
        }
      }
    }
    ValueColumnType elementType = determineColumnType(elements);
    return schemaForColumnType(elementType, elements);
  }

  private CteResult materializeValueTable(ValueTableDefinition valueTable, String tableName) throws SQLException {
    if (valueTable == null) {
      throw new SQLException("Value table definition cannot be null");
    }
    List<String> columnNames = valueTable.columnNames();
    // Zero columns and one empty row supply the implicit input for SELECT
    // without FROM; explicit VALUES constructors are validated by the parser.
    Schema literalSchema = Schema.createRecord("values_literal", null, null, false);
    literalSchema.setFields(List.of());
    GenericData.Record emptyRecord = new GenericData.Record(literalSchema);
    ValueExpressionEvaluator evaluator = new ValueExpressionEvaluator(literalSchema);
    List<List<Object>> evaluatedRows = new ArrayList<>(valueTable.rows().size());
    for (List<Expression> expressions : valueTable.rows()) {
      if (expressions.size() != columnNames.size()) {
        throw new SQLException(
            "VALUES row has " + expressions.size() + " expressions but expected " + columnNames.size() + " columns");
      }
      List<Object> evaluated = new ArrayList<>(expressions.size());
      for (Expression expression : expressions) {
        Object value = evaluator.eval(expression, emptyRecord);
        evaluated.add(value);
      }
      evaluatedRows.add(evaluated);
    }

    List<ValueColumnType> columnTypes = new ArrayList<>(columnNames.size());
    List<Schema> valueSchemas = new ArrayList<>(columnNames.size());
    for (int i = 0; i < columnNames.size(); i++) {
      List<Object> columnValues = new ArrayList<>(evaluatedRows.size());
      for (List<Object> row : evaluatedRows) {
        columnValues.add(row.get(i));
      }
      ValueColumnType columnType = determineColumnType(columnValues);
      if (columnValues.stream().allMatch(Objects::isNull) && isBooleanValueColumn(valueTable, i)) {
        columnType = ValueColumnType.BOOLEAN;
      }
      Schema intervalDeclaration = null;
      for (List<Expression> expressions : valueTable.rows()) {
        Schema declaration = IntervalExpressionTypes.resolve(expressions.get(i), column -> null, select -> null);
        intervalDeclaration = IntervalType.common(intervalDeclaration, declaration);
      }
      if (intervalDeclaration != null) {
        columnType = ValueColumnType.INTERVAL;
      }
      columnTypes.add(columnType);
      Schema valueSchema = intervalDeclaration == null
          ? schemaForColumnType(columnType, columnValues)
          : intervalDeclaration;
      if (columnValues.stream().allMatch(Objects::isNull)) {
        Schema declared = valueColumnSchema(valueTable, columnNames.get(i), column -> null);
        // An untyped NULL literal declares no value type, so the column stays
        // NULL-typed instead of inheriting the inferred default: a NULL value
        // is compatible with any type.
        if (declared == null || declared.getType() == Schema.Type.NULL) {
          valueSchema = Schema.create(Schema.Type.NULL);
        } else {
          valueSchema = declared;
        }
      }
      valueSchemas.add(valueSchema);
    }

    List<Field> fields = new ArrayList<>(columnNames.size());
    Set<String> usedNames = new LinkedHashSet<>();
    for (int i = 0; i < columnNames.size(); i++) {
      Schema valueSchema = valueSchemas.get(i);
      Schema union = valueSchema.getType() == Schema.Type.NULL
          ? valueSchema
          : Schema.createUnion(List.of(Schema.create(Schema.Type.NULL), valueSchema));
      String label = columnNames.get(i);
      Field field = new Field(MaterializedNames.allocate(label, usedNames), union, null, Field.NULL_DEFAULT_VALUE);
      field.addProp(MaterializedNames.SQL_LABEL, label);
      field.addProp(MaterializedNames.LOOKUP_KEY, Identifier.lookupKey(label));
      fields.add(field);
    }

    String recordName = (tableName == null || tableName.isBlank()) ? "values" : tableName;
    Schema schema = Schema.createRecord(MaterializedNames.recordName(recordName), null, null, false);
    schema.setFields(fields);

    List<GenericRecord> records = new ArrayList<>(evaluatedRows.size());
    for (List<Object> row : evaluatedRows) {
      GenericData.Record record = new GenericData.Record(schema);
      for (int i = 0; i < columnNames.size(); i++) {
        Object normalized = normalizeValueForType(row.get(i), columnTypes.get(i));
        record.put(i, toAvroValue(normalized, valueSchemas.get(i)));
      }
      records.add(record);
    }
    return new CteResult(schema, records);
  }

  /**
   * Lazily materialize the INFORMATION_SCHEMA.TABLES view.
   *
   * @return cached {@link CteResult} containing the information schema rows
   * @throws SQLException
   *           if the metadata cannot be read
   */
  private CteResult materializeInformationSchemaTables() throws SQLException {
    if (informationSchemaTablesResult == null) {
      InformationSchemaTables.TableData data = InformationSchemaTables.load(stmt.getConn());
      informationSchemaTablesResult = new CteResult(data.schema(), data.rows());
    }
    return informationSchemaTablesResult;
  }

  /**
   * Lazily materialize the INFORMATION_SCHEMA.COLUMNS view.
   *
   * @return cached {@link CteResult} containing the information schema rows
   * @throws SQLException
   *           if the metadata cannot be read
   */
  private CteResult materializeInformationSchemaColumns() throws SQLException {
    if (informationSchemaColumnsResult == null) {
      InformationSchemaColumns.TableData data = InformationSchemaColumns.load(stmt.getConn());
      informationSchemaColumnsResult = new CteResult(data.schema(), data.rows());
    }
    return informationSchemaColumnsResult;
  }

  /**
   * Recognizes explicitly Boolean VALUES columns even when every value is NULL.
   *
   * @param table
   *          the VALUES definition
   * @param column
   *          the zero-based column index
   * @return whether every typed expression is a Boolean cast and at least one
   *         such cast is present
   */
  private boolean isBooleanValueColumn(ValueTableDefinition table, int column) {
    boolean booleanCast = false;
    for (List<Expression> row : table.rows()) {
      Expression expression = ExpressionEvaluator.unwrapParenthesis(row.get(column));
      if (expression instanceof NullValue) {
        continue;
      }
      if (!(expression instanceof CastExpression cast) || cast.getColDataType() == null
          || !("BOOLEAN".equalsIgnoreCase(cast.getColDataType().getDataType())
              || "BOOL".equalsIgnoreCase(cast.getColDataType().getDataType()))) {
        return false;
      }
      booleanCast = true;
    }
    return booleanCast;
  }

  /**
   * Infers a common SQL value family from non-NULL values.
   *
   * @param values
   *          input values
   * @return common family, defaulting to STRING for all-NULL inputs
   * @throws SQLException
   *           if datetime fields are incompatible
   */
  private ValueColumnType determineColumnType(List<Object> values) throws SQLException {
    ValueColumnType type = null;
    if (values != null) {
      for (Object value : values) {
        if (value == null) {
          continue;
        }
        ValueColumnType candidate = classifyValueType(value);
        if (type == null) {
          type = candidate;
        } else {
          type = widenType(type, candidate);
        }
      }
    }
    return type == null ? ValueColumnType.STRING : type;
  }

  /**
   * Classifies materialized values, preserving java.time temporal
   * representations.
   *
   * @param value
   *          non-NULL value
   * @return SQL value family used to build its Avro schema
   */
  private ValueColumnType classifyValueType(Object value) {
    TemporalValueType temporal = TemporalValueType.fromValue(value);
    if (temporal != null) {
      return switch (temporal) {
        case LOCAL_TIME -> ValueColumnType.LOCAL_TIME;
        case LOCAL_TIMESTAMP -> ValueColumnType.LOCAL_TIMESTAMP;
        case UTC_TIMESTAMP, JDBC_LOCAL_TIMESTAMP -> ValueColumnType.TIMESTAMP;
        case OFFSET_TIME -> ValueColumnType.OFFSET_TIME;
        case OFFSET_TIMESTAMP -> ValueColumnType.OFFSET_TIMESTAMP;
      };
    }
    if (value instanceof TemporalInterval) {
      return ValueColumnType.INTERVAL;
    }
    if (value instanceof Boolean) {
      return ValueColumnType.BOOLEAN;
    }
    if (value instanceof Byte || value instanceof Short || value instanceof Integer) {
      return ValueColumnType.INT;
    }
    if (value instanceof Long) {
      return ValueColumnType.LONG;
    }
    if (value instanceof Float) {
      return ValueColumnType.FLOAT;
    }
    if (value instanceof Double) {
      return ValueColumnType.DOUBLE;
    }
    if (value instanceof BigDecimal) {
      return ValueColumnType.DECIMAL;
    }
    if (value instanceof Date) {
      return ValueColumnType.DATE;
    }
    if (value instanceof Time) {
      return ValueColumnType.TIME;
    }
    if (value instanceof Timestamp) {
      return ValueColumnType.TIMESTAMP;
    }
    if (value instanceof byte[] || value instanceof ByteBuffer) {
      return ValueColumnType.BINARY;
    }
    if (value instanceof Object[] || value instanceof Collection<?>) {
      return ValueColumnType.ARRAY;
    }
    if (value instanceof GenericRecord) {
      return ValueColumnType.STRUCT;
    }
    return ValueColumnType.STRING;
  }

  /**
   * Combines value families, promoting compatible temporal values to offsets.
   *
   * @param current
   *          accumulated family
   * @param candidate
   *          next family
   * @return common family
   * @throws SQLException
   *           if datetime fields are incompatible
   */
  private ValueColumnType widenType(ValueColumnType current, ValueColumnType candidate) throws SQLException {
    if (current == candidate) {
      return current;
    }
    if ((current == ValueColumnType.LOCAL_TIME && candidate == ValueColumnType.TIME)
        || (candidate == ValueColumnType.LOCAL_TIME && current == ValueColumnType.TIME)) {
      return ValueColumnType.LOCAL_TIME;
    }
    if ((current == ValueColumnType.LOCAL_TIMESTAMP && candidate == ValueColumnType.TIMESTAMP)
        || (candidate == ValueColumnType.LOCAL_TIMESTAMP && current == ValueColumnType.TIMESTAMP)) {
      return ValueColumnType.LOCAL_TIMESTAMP;
    }
    boolean currentTime = current == ValueColumnType.TIME || current == ValueColumnType.LOCAL_TIME
        || current == ValueColumnType.OFFSET_TIME;
    boolean candidateTime = candidate == ValueColumnType.TIME || candidate == ValueColumnType.LOCAL_TIME
        || candidate == ValueColumnType.OFFSET_TIME;
    boolean currentTimestamp = current == ValueColumnType.TIMESTAMP || current == ValueColumnType.LOCAL_TIMESTAMP
        || current == ValueColumnType.OFFSET_TIMESTAMP;
    boolean candidateTimestamp = candidate == ValueColumnType.TIMESTAMP || candidate == ValueColumnType.LOCAL_TIMESTAMP
        || candidate == ValueColumnType.OFFSET_TIMESTAMP;
    if (currentTime && candidateTime) {
      return ValueColumnType.OFFSET_TIME;
    }
    if (currentTimestamp && candidateTimestamp) {
      return ValueColumnType.OFFSET_TIMESTAMP;
    }
    if ((currentTime || currentTimestamp || current == ValueColumnType.DATE)
        && (candidateTime || candidateTimestamp || candidate == ValueColumnType.DATE)) {
      throw new SQLException(
          "Incompatible datetime fields: " + datetimeTypeName(current) + " and " + datetimeTypeName(candidate),
          "42000");
    }
    if (isNumeric(current) && isNumeric(candidate)) {
      return widenNumericType(current, candidate);
    }
    if (current == ValueColumnType.STRING || candidate == ValueColumnType.STRING) {
      return ValueColumnType.STRING;
    }
    return ValueColumnType.STRING;
  }

  /**
   * Maps materialized datetime families to their SQL type names for diagnostics.
   *
   * @param type
   *          datetime family
   * @return SQL type name
   * @throws IllegalArgumentException
   *           if the family is not temporal
   */
  private String datetimeTypeName(ValueColumnType type) {
    return switch (type) {
      case DATE -> "DATE";
      case TIME, LOCAL_TIME -> "TIME";
      case TIMESTAMP, LOCAL_TIMESTAMP -> "TIMESTAMP";
      case OFFSET_TIME -> "TIME WITH TIME ZONE";
      case OFFSET_TIMESTAMP -> "TIMESTAMP WITH TIME ZONE";
      default -> throw new IllegalArgumentException("Not a datetime family: " + type);
    };
  }

  private boolean isNumeric(ValueColumnType type) {
    return switch (type) {
      case INT, LONG, FLOAT, DOUBLE, DECIMAL -> true;
      default -> false;
    };
  }

  /**
   * Promotes materialized numeric values using the common SQL numeric families.
   *
   * @param left
   *          first numeric family
   * @param right
   *          second numeric family
   * @return the common value family
   */
  private ValueColumnType widenNumericType(ValueColumnType left, ValueColumnType right) {
    NumericType common = numericValueType(left).common(numericValueType(right));
    return switch (common.jdbcType()) {
      case Types.INTEGER -> ValueColumnType.INT;
      case Types.BIGINT -> ValueColumnType.LONG;
      case Types.REAL -> ValueColumnType.FLOAT;
      case Types.DOUBLE -> ValueColumnType.DOUBLE;
      case Types.DECIMAL -> ValueColumnType.DECIMAL;
      default -> throw new IllegalStateException("Unexpected numeric type: " + common);
    };
  }

  /**
   * Maps a materialized numeric family to the shared numeric descriptor.
   *
   * @param type
   *          materialized numeric family
   * @return its numeric descriptor
   */
  private NumericType numericValueType(ValueColumnType type) {
    return NumericType.of(switch (type) {
      case INT -> Types.INTEGER;
      case LONG -> Types.BIGINT;
      case FLOAT -> Types.REAL;
      case DOUBLE -> Types.DOUBLE;
      case DECIMAL -> Types.DECIMAL;
      default -> throw new IllegalArgumentException("Not a numeric family: " + type);
    }, 0, 0);
  }

  /**
   * Creates a materialization schema for a common value family.
   *
   * @param type
   *          common value family
   * @param values
   *          values supplying precision and nested schemas
   * @return non-null value schema
   * @throws SQLException
   *           if nested datetime fields are incompatible
   */
  private Schema schemaForColumnType(ValueColumnType type, List<Object> values) throws SQLException {
    return switch (type) {
      case BOOLEAN -> Schema.create(Schema.Type.BOOLEAN);
      case INT -> Schema.create(Schema.Type.INT);
      case LONG -> Schema.create(Schema.Type.LONG);
      case FLOAT -> Schema.create(Schema.Type.FLOAT);
      case DOUBLE -> Schema.create(Schema.Type.DOUBLE);
      case DECIMAL -> decimalSchemaForValues(values);
      case DATE -> LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
      case TIME -> LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
      case TIMESTAMP -> timestampStorageSchema(values);
      case BINARY -> JdbcTypeMapper.declaredSchema(JDBCType.BINARY);
      case INTERVAL -> IntervalType.infer(values);
      case LOCAL_TIME -> TemporalValueType.LOCAL_TIME.schema();
      case LOCAL_TIMESTAMP -> TemporalValueType.LOCAL_TIMESTAMP.schema();
      case OFFSET_TIME -> TemporalValueType.OFFSET_TIME.schema();
      case OFFSET_TIMESTAMP -> TemporalValueType.OFFSET_TIMESTAMP.schema();
      case STRING -> Schema.create(Schema.Type.STRING);
      case ARRAY -> inferredArraySchema(values);
      case STRUCT -> values.stream().filter(GenericRecord.class::isInstance).map(GenericRecord.class::cast).findFirst()
          .map(GenericRecord::getSchema).orElse(Schema.create(Schema.Type.STRING));
    };
  }

  /**
   * Infers one element schema across all materialized arrays, recursively.
   *
   * @param values
   *          arrays whose non-null elements determine the element type
   * @return array schema with nullable elements; unknown elements use STRING
   * @throws SQLException
   *           if element datetime fields are incompatible
   */
  private Schema inferredArraySchema(List<Object> values) throws SQLException {
    List<Object> elements = new ArrayList<>();
    for (Object value : values) {
      if (value instanceof Object[] array) {
        elements.addAll(Arrays.asList(array));
      } else if (value instanceof Collection<?> collection) {
        elements.addAll(collection);
      }
    }
    Schema element = schemaForColumnType(determineColumnType(elements), elements);
    return Schema.createArray(Schema.createUnion(Schema.create(Schema.Type.NULL), element));
  }

  /**
   * Builds a decimal schema covering all integer and fractional digits.
   *
   * @param values
   *          materialized numeric values, allowing nulls
   * @return the inferred decimal bytes schema
   * @throws NumberFormatException
   *           if a nonnull value is not numeric
   */
  private Schema decimalSchemaForValues(List<Object> values) {
    return DecimalTypeInference.infer(values).addToSchema(Schema.create(Schema.Type.BYTES));
  }

  private Object normalizeValueForType(Object value, ValueColumnType type) throws SQLException {
    if (value == null) {
      return null;
    }
    try {
      return switch (type) {
        case BOOLEAN -> (value instanceof Boolean bool) ? bool : Boolean.valueOf(value.toString());
        case INT -> value instanceof Number num ? Integer.valueOf(num.intValue()) : Integer.valueOf(value.toString());
        case LONG -> value instanceof Number num ? Long.valueOf(num.longValue()) : Long.valueOf(value.toString());
        case FLOAT -> value instanceof Number num ? Float.valueOf(num.floatValue()) : Float.valueOf(value.toString());
        case DOUBLE ->
          value instanceof Number num ? Double.valueOf(num.doubleValue()) : Double.valueOf(value.toString());
        case DECIMAL -> value instanceof BigDecimal bd ? bd : new BigDecimal(value.toString());
        case DATE, TIME, TIMESTAMP, BINARY, ARRAY, STRUCT, INTERVAL, LOCAL_TIME, LOCAL_TIMESTAMP, OFFSET_TIME,
            OFFSET_TIMESTAMP ->
          value;
        case STRING -> value instanceof CharSequence ? value : value.toString();
      };
    } catch (NumberFormatException | NullPointerException e) {
      throw new SQLException("Failed to convert value '" + value + "' to type " + type, e);
    }
  }

  private void registerValueTableResult(SqlParser.TableReference ref, CteResult result,
      Map<Identifier, CteResult> target) {
    if (ref == null || result == null || target == null) {
      return;
    }
    Identifier aliasKey = Identifier.of(ref.tableAlias());
    if (aliasKey != null) {
      target.put(aliasKey, result);
    }
    Identifier tableKey = Identifier.of(ref.tableName());
    if (tableKey != null && (aliasKey == null || !aliasKey.matches(tableKey))) {
      target.putIfAbsent(tableKey, result);
    }
  }

  private CteResult resolveValueTable(SqlParser.TableReference ref) {
    if (ref == null || valueTableResults == null || valueTableResults.isEmpty()) {
      return null;
    }
    Identifier aliasKey = Identifier.of(ref.tableAlias());
    if (aliasKey != null) {
      CteResult result = valueTableResults.get(aliasKey);
      if (result != null) {
        return result;
      }
    }
    Identifier tableKey = Identifier.of(ref.tableName());
    if (tableKey != null) {
      return valueTableResults.get(tableKey);
    }
    return null;
  }

  private String deriveValueTableName(SqlParser.TableReference ref) {
    if (ref == null) {
      return "values";
    }
    Identifier alias = Identifier.of(ref.tableAlias());
    if (alias != null) {
      return alias.text();
    }
    Identifier name = Identifier.of(ref.tableName());
    if (name != null) {
      return name.text();
    }
    return "values";
  }

  private enum ValueColumnType {
    ARRAY, STRUCT, BOOLEAN, INT, LONG, FLOAT, DOUBLE, DECIMAL, DATE, TIME, TIMESTAMP, INTERVAL, STRING, BINARY,
    // Keep java.time representations distinct from JDBC date/time values.
    LOCAL_TIME, LOCAL_TIMESTAMP, OFFSET_TIME, OFFSET_TIMESTAMP
  }

  /**
   * Build a {@link JoinRecordReader.JoinTable} backed by a correlated row
   * supplier for a {@code LATERAL} derived table.
   *
   * @param ref
   *          the table reference describing the derived table
   * @param tableName
   *          SQL-visible name, or null for an anonymous join input
   * @param priorTables
   *          tables that precede the lateral subquery and provide correlation
   *          values
   * @param qualifierIndex
   *          mapping from normalized qualifier names to table indexes used during
   *          join evaluation
   * @return a join table evaluated per assignment, or a materialized independent
   *         UNNEST input
   * @throws SQLException
   *           if the lateral definition cannot be parsed or executed
   */
  private JoinRecordReader.JoinTable materializeLateralSubqueryTable(SqlParser.TableReference ref, String tableName,
      List<JoinRecordReader.JoinTable> priorTables, Map<String, Integer> qualifierIndex) throws SQLException {
    String sql = ref.subquerySql();
    if (sql == null || sql.isBlank()) {
      throw new SQLException("Missing subquery SQL for derived table");
    }
    if (priorTables == null || priorTables.isEmpty()) {
      throw new SQLException("LATERAL derived tables require at least one preceding table");
    }
    // Suppliers run after subsequent join inputs have been appended to the plan.
    // Keep correlation bound to the inputs visible at this declaration.
    List<JoinRecordReader.JoinTable> preceding = List.copyOf(priorTables);
    final Map<String, Map<String, String>> columnLookup = buildCorrelatedColumnLookup(preceding);
    Set<String> columns = new LinkedHashSet<>();
    preceding.forEach(table -> columns.addAll(MaterializedNames.lookupIndex(table.schema()).keySet()));
    SubqueryExecutor.LateralQuery query;
    try (var executor = new SubqueryExecutor(stmt.getConn(), sqlText -> prepareSubqueryStatement(sqlText, cteResults),
        this::subqueryTableColumns, executionPlans, null, null, true, this::subqueryTableSchema)) {
      query = executor.lateral(ref, collectQualifiers(preceding), columns);
    }
    List<Schema> bindingSchemas = new ArrayList<>();
    for (var reference : query.references()) {
      var resolved = resolveCorrelatedField(reference.qualifier(), reference.column(), preceding, qualifierIndex,
          columnLookup);
      if (resolved == null) {
        String qualifier = reference.qualifier() == null
            ? ""
            : collectQualifiers(preceding).stream()
                .filter(name -> reference.qualifier().equals(JParqUtil.normalizeQualifier(name))).findFirst()
                .orElse(reference.qualifier()) + ".";
        throw SqlExceptions.syntaxFailure("Column not found in LATERAL input: " + qualifier + reference.column());
      }
      bindingSchemas.add(resolved.field().schema());
    }
    if (ref.unnest() != null && !query.references().isEmpty()) {
      UnnestTableBuilder.validateCorrelatedJoin(ref.joinType());
    }
    List<String> fieldNames = new ArrayList<>();
    List<Schema> valueSchemas = new ArrayList<>();
    SubqueryTableData metadata;
    var initialBindings = new CorrelatedBindings(query.key(), Collections.nCopies(query.references().size(), null),
        bindingSchemas);
    try (initialBindings) {
      metadata = executeSubquery(query.sql(), ref, null, fieldNames, valueSchemas);
    }
    Schema schema = metadata.schema();
    if (ref.unnest() != null && query.references().isEmpty()) {
      // Discovery fully consumes an independent argument. Reuse its rows so
      // outer joins can preserve right-only rows without a left assignment.
      return new JoinRecordReader.JoinTable(tableName, ref.tableAlias(), schema,
          applySampleToRows(ref.tableSample(), metadata.rows()), ref.joinType(), ref.joinCondition(),
          ref.usingColumns(), null);
    }
    JoinRecordReader.CorrelatedRowsSupplier supplier = assignments -> {
      List<Object> values = new ArrayList<>();
      for (var reference : query.references()) {
        values.add(resolveCorrelatedValue(reference.qualifier(), reference.column(), assignments, preceding,
            qualifierIndex, columnLookup));
      }
      var bindings = new CorrelatedBindings(query.key(), values, bindingSchemas);
      try (bindings) {
        return executeSubquery(query.sql(), ref, schema, fieldNames, valueSchemas).rows();
      } catch (SQLException e) {
        throw new IllegalStateException("Failed to evaluate LATERAL subquery", e);
      }
    };
    JoinRecordReader.CorrelatedRowsSupplier effectiveSupplier = ref.tableSample() == null
        ? supplier
        : assignments -> applySampleUnchecked(ref.tableSample(), supplier.rows(assignments));
    return new JoinRecordReader.JoinTable(tableName, ref.tableAlias(), schema, List.of(), ref.joinType(),
        ref.joinCondition(), ref.usingColumns(), effectiveSupplier);
  }

  /**
   * Execute the supplied subquery and convert the result set into Avro records.
   *
   * @param sql
   *          SQL text to execute
   * @param ref
   *          table reference describing the subquery
   * @param schema
   *          previously discovered schema or {@code null} to infer the schema
   * @param fieldNames
   *          mutable list receiving column names in projection order
   * @param valueSchemas
   *          mutable list receiving non-null Avro schemas for each column
   * @return the materialised rows and schema information
   * @throws SQLException
   *           if the subquery execution fails, preserving classified JDBC
   *           subclasses, SQLState, and vendor error codes
   */
  private SubqueryTableData executeSubquery(String sql, SqlParser.TableReference ref, Schema schema,
      List<String> fieldNames, List<Schema> valueSchemas) throws SQLException {
    return executeSubquery(sql, ref, schema, fieldNames, valueSchemas, this.cteResults);
  }

  private SubqueryTableData executeSubquery(String sql, SqlParser.TableReference ref, Schema schema,
      List<String> fieldNames, List<Schema> valueSchemas, Map<Identifier, CteResult> cteContext) throws SQLException {
    if (sql == null || sql.isBlank()) {
      throw new SQLException("Missing subquery SQL for derived table");
    }
    try (PreparedStatement subStmt = prepareSubqueryStatement(sql, cteContext); ResultSet rs = subStmt.executeQuery()) {
      ResultSetMetaData meta = rs.getMetaData();
      JParqPreparedStatement declaredSource = subStmt instanceof JParqPreparedStatement nested ? nested : null;
      int columnCount = meta.getColumnCount();
      List<String> columnAliases = ref == null ? List.of() : ref.columnAliases();
      if (!columnAliases.isEmpty() && columnAliases.size() != columnCount) {
        throw new SQLException("Derived table alias declares " + columnAliases.size()
            + " columns but subquery produces " + columnCount + " columns", "42000");
      }
      Schema schemaToUse = schema;
      if (schemaToUse == null) {
        fieldNames.clear();
        valueSchemas.clear();
        for (int i = 1; i <= columnCount; i++) {
          // Infer computed values before converting them to Avro; a string
          // fallback would lose their numeric type and aggregate promotion.
          if ((ref == null || !ref.lateral()) && requiresValueInference(meta, i)) {
            CteResult data = consumeResultSet(rs, derivedRecordName(ref), columnAliases, declaredSource);
            for (Field field : data.schema().getFields()) {
              fieldNames.add(field.name());
              valueSchemas.add(JdbcTypeMapper.nonNullSchema(field.schema()));
            }
            return new SubqueryTableData(data.schema(), List.copyOf(data.rows()));
          }
        }
        schemaToUse = buildSubquerySchema(meta, ref, fieldNames, valueSchemas, declaredSource);
      } else if (fieldNames.size() != columnCount || valueSchemas.size() != columnCount) {
        throw new SQLException("LATERAL subquery column count mismatch");
      }
      List<GenericRecord> rows = new ArrayList<>();
      while (rs.next()) {
        GenericData.Record record = new GenericData.Record(schemaToUse);
        for (int i = 1; i <= columnCount; i++) {
          record.put(fieldNames.get(i - 1), toAvroValue(materializedValue(rs, i), valueSchemas.get(i - 1)));
        }
        rows.add(record);
      }
      return new SubqueryTableData(schemaToUse, List.copyOf(rows));
    } catch (SQLException e) {
      if (ref != null && ref.unnest() != null) {
        String original = "UNNEST(" + SqlExceptions.describe(ref.unnest().expression()) + ")";
        String message = "Failed to evaluate " + original + (e.getMessage() == null ? "" : ": " + e.getMessage());
        throw SqlExceptions.wrap(message, e, text -> SqlExceptions.describeSubqueryFailure(text, sql, original));
      }
      String context = "Failed to execute derived table '";
      if (e.getMessage() != null && e.getMessage().contains(context)) {
        throw e;
      }
      // Nested derived-table failures may carry private bindings in their
      // diagnostics; render the message on both branches so the reported
      // message stays redacted while the cause chain keeps its original text.
      String message = SqlExceptions.describe(context + derivedRecordName(ref) + "': " + e.getMessage());
      if (SqlExceptions.findSqlStateFailure(e) == null) {
        throw new SQLException(message, e.getSQLState(), e.getErrorCode(), e);
      }
      throw SqlExceptions.wrap(message, e, SqlExceptions::describe);
    }
  }

  /**
   * Collect table names and aliases that should be visible to correlated
   * subqueries.
   *
   * @param tables
   *          join tables that precede the correlated subquery
   * @return immutable list of qualifier names
   */
  private static List<String> collectQualifiers(List<JoinRecordReader.JoinTable> tables) {
    if (tables == null || tables.isEmpty()) {
      return List.of();
    }
    List<String> qualifiers = new ArrayList<>();
    for (JoinRecordReader.JoinTable table : tables) {
      String qualifier = table.visibleName();
      if (qualifier != null && !qualifier.isBlank()) {
        qualifiers.add(qualifier);
      }
      qualifiers.addAll(table.nestedQualifiers().keySet());
    }
    return List.copyOf(qualifiers);
  }

  /**
   * Construct a qualifier-aware lookup for column names used when resolving
   * correlated references.
   *
   * @param tables
   *          join tables that precede the correlated subquery
   * @return immutable mapping from normalized qualifier to column name mapping
   */
  private static Map<String, Map<String, String>> buildCorrelatedColumnLookup(List<JoinRecordReader.JoinTable> tables) {
    if (tables == null || tables.isEmpty()) {
      return Map.of();
    }
    Map<String, Map<String, String>> lookup = new LinkedHashMap<>();
    for (JoinRecordReader.JoinTable table : tables) {
      Map<String, String> columns = new LinkedHashMap<>();
      for (Schema.Field field : table.schema().getFields()) {
        String normalized = normalizeColumnKey(MaterializedNames.sqlLabel(field));
        columns.putIfAbsent(normalized, field.name());
      }
      registerCorrelatedColumns(lookup, table.visibleName(), columns);
      for (var nested : table.nestedQualifiers().entrySet()) {
        registerCorrelatedColumns(lookup, nested.getKey(), nested.getValue());
      }
    }
    return Map.copyOf(lookup);
  }

  /**
   * Register column mappings for a qualifier when correlation is possible.
   *
   * @param lookup
   *          accumulator receiving qualifier mappings
   * @param qualifier
   *          table name or alias to register
   * @param columns
   *          mapping of normalized column names to schema field names
   */
  private static void registerCorrelatedColumns(Map<String, Map<String, String>> lookup, String qualifier,
      Map<String, String> columns) {
    String normalized = JParqUtil.normalizeQualifier(qualifier);
    if (normalized == null || lookup.containsKey(normalized)) {
      return;
    }
    lookup.put(normalized, Map.copyOf(columns));
  }

  /**
   * Resolve the value of a correlated column reference for the supplied
   * assignments.
   *
   * @param qualifier
   *          normalized qualifier associated with the column
   * @param column
   *          column identifier referenced from the outer query
   * @param assignments
   *          current join assignments representing the left-hand side
   * @param priorTables
   *          tables preceding the correlated subquery
   * @param qualifierIndex
   *          lookup from qualifier to join table index
   * @param columnLookup
   *          mapping from qualifier to column name lookup tables
   * @return the correlated column value or {@code null} if unavailable
   */
  private Object resolveCorrelatedValue(String qualifier, String column, List<GenericRecord> assignments,
      List<JoinRecordReader.JoinTable> priorTables, Map<String, Integer> qualifierIndex,
      Map<String, Map<String, String>> columnLookup) {
    var resolved = resolveCorrelatedField(qualifier, column, priorTables, qualifierIndex, columnLookup);
    if (resolved == null || assignments == null || resolved.tableIndex() >= assignments.size()) {
      return null;
    }
    GenericRecord record = assignments.get(resolved.tableIndex());
    return record == null ? null : AvroCoercions.unwrap(record.get(resolved.field().name()), resolved.field().schema());
  }

  /**
   * A source field and the preceding join input that supplies it.
   *
   * @param tableIndex
   *          position in the join assignment
   * @param field
   *          declared source field
   */
  private record CorrelatedField(int tableIndex, Field field) {
  }

  /**
   * Resolves the same source field for correlation values and their schemas.
   *
   * @param qualifier
   *          normalized outer qualifier, or null for an unqualified reference
   * @param column
   *          outer column identifier
   * @param priorTables
   *          preceding join inputs
   * @param qualifierIndex
   *          qualifier-to-input lookup
   * @param columnLookup
   *          qualifier-to-column mappings
   * @return the resolved field and input position, or null when unavailable
   * @throws IllegalArgumentException
   *           carrying SQLState 42702 for ambiguous names
   */
  private CorrelatedField resolveCorrelatedField(String qualifier, String column,
      List<JoinRecordReader.JoinTable> priorTables, Map<String, Integer> qualifierIndex,
      Map<String, Map<String, String>> columnLookup) {
    if (column == null || priorTables == null) {
      return null;
    }
    if (qualifier == null) {
      CorrelatedField match = null;
      for (int i = 0; i < priorTables.size(); i++) {
        Schema source = priorTables.get(i).schema();
        String name = MaterializedNames.lookupIndex(source).get(normalizeColumnKey(column));
        if ("".equals(name)) {
          throw SqlExceptions.ambiguousColumn(column);
        }
        Field field = name == null ? null : source.getField(name);
        if (field != null) {
          if (match != null) {
            throw SqlExceptions.ambiguousColumn(column);
          }
          match = new CorrelatedField(i, field);
        }
      }
      return match;
    }
    Integer tableIndex = qualifierIndex == null ? null : qualifierIndex.get(qualifier);
    if (tableIndex == null) {
      for (int i = 0; i < priorTables.size(); i++) {
        JoinRecordReader.JoinTable table = priorTables.get(i);
        if (qualifier.equals(JParqUtil.normalizeQualifier(table.alias()))
            || qualifier.equals(JParqUtil.normalizeQualifier(table.tableName()))) {
          tableIndex = i;
          break;
        }
      }
    }
    if (tableIndex == null) {
      return null;
    }
    Schema source = priorTables.get(tableIndex).schema();
    String normalizedColumn = normalizeColumnKey(column);
    String fieldName = columnLookup.getOrDefault(qualifier, Map.of()).get(normalizedColumn);
    if (fieldName == null) {
      fieldName = findFieldName(source, normalizedColumn);
    }
    Field field = fieldName == null ? null : source.getField(fieldName);
    return field == null ? null : new CorrelatedField(tableIndex, field);
  }

  /**
   * Locate the schema field name matching the supplied normalized column
   * identifier.
   *
   * @param schema
   *          schema describing the table rows
   * @param normalizedColumn
   *          normalized column identifier
   * @return the matching field name or {@code null}
   */
  private static String findFieldName(Schema schema, String normalizedColumn) {
    if (schema == null || normalizedColumn == null) {
      return null;
    }
    for (Schema.Field field : schema.getFields()) {
      if (normalizedColumn.equals(normalizeColumnKey(field.name()))) {
        return field.name();
      }
    }
    return null;
  }

  /**
   * Normalize a column identifier for case-insensitive comparisons and lookup.
   *
   * @param column
   *          column identifier provided by the SQL statement
   * @return normalized column key or {@code null}
   */
  private static String normalizeColumnKey(String column) {
    return Identifier.lookupKey(column);
  }

  /**
   * Immutable representation of a materialised subquery result set.
   *
   * @param schema
   *          Avro schema describing the rows
   * @param rows
   *          materialised rows produced by the subquery
   */
  private record SubqueryTableData(Schema schema, List<GenericRecord> rows) {
  }

  /**
   * Retains a declared fractional-second precision on a materialized temporal
   * column whose JDBC metadata drops it. The metadata-derived physical type is
   * kept unless a coarser timestamp logical type would truncate the declared
   * precision, and precision already implied by the source storage is not
   * re-declared. A native-precision declaration keeps the shortest valid text
   * form: the marker is carried when the families match, and lossy TIME storage
   * is replaced by the lossless local-time descriptor so the value-driven digits
   * are never truncated before they are printed (#537).
   *
   * @param valueSchema
   *          metadata-derived column schema
   * @param source
   *          retained source schema, or null for computed columns
   * @param declared
   *          producing statement's declared column schema, or null
   * @return schema carrying the declared precision when applicable
   */
  private static Schema withDeclaredPrecision(Schema valueSchema, Schema source, Schema declared) {
    Schema base = JdbcTypeMapper.nonNullSchema(valueSchema);
    if (base == null) {
      return valueSchema;
    }
    Schema declaration = JdbcTypeMapper.nonNullSchema(declared);
    String precision = declaration == null ? null : declaration.getProp("jparq.temporal.precision");
    if (precision == null) {
      return declaration != null && IntervalExpressionTypes.isNativePrecision(declaration)
          && JdbcTypeMapper.mapSchemaToJdbcType(base) == JdbcTypeMapper.mapSchemaToJdbcType(declaration)
              ? nativeTimeStorage(base)
              : valueSchema;
    }
    if (JdbcTypeMapper.mapSchemaToJdbcType(base) != JdbcTypeMapper.mapSchemaToJdbcType(declaration)) {
      return valueSchema;
    }
    int digits = Integer.parseInt(precision);
    Schema storage = JdbcTypeMapper.nonNullSchema(source);
    int implied = IntervalExpressionTypes.logicalPrecision((storage == null ? base : storage).getLogicalType());
    // Widen whenever the storage is coarser than the declared precision, even
    // when the value schema already carries a precision declaration: a
    // millis-backed column declared with a finer precision must not truncate
    // the extra digits (ISO/IEC 9075-2 6.31 SR 5b). When the storage covers
    // the declared precision the declaration is copied so downstream interval
    // and JSON resolutions see the intended precision.
    if (implied < digits || base.getProp("jparq.temporal.precision") == null) {
      Schema copy = widenTimestampStorage(base, digits, implied);
      if (copy.getProp("jparq.temporal.precision") == null) {
        copy.addProp("jparq.temporal.precision", precision);
      }
      return copy;
    }
    return valueSchema;
  }

  /**
   * Carries the native-precision marker onto a materialization schema. Lossy TIME
   * storage is replaced by the lossless local-time descriptor, because a
   * native-precision value's digits depend on the execution instant and a millis-
   * or micros-backed column would truncate them before the shortest valid text
   * form is printed (#537).
   *
   * @param base
   *          metadata-derived column schema, not null
   * @return schema carrying the native-precision marker
   */
  private static Schema nativeTimeStorage(Schema base) {
    Schema result = JdbcTypeMapper.mapSchemaToJdbcType(base) == Types.TIME
        && (base.getLogicalType() instanceof LogicalTypes.TimeMillis
            || base.getLogicalType() instanceof LogicalTypes.TimeMicros)
                ? TemporalValueType.LOCAL_TIME.schema()
                : IntervalExpressionTypes.copyWithProps(base);
    result.addProp("jparq.temporal.nativePrecision", "true");
    return result;
  }

  /**
   * Selects materialized storage for inferred JDBC timestamps. Microsecond epoch
   * storage covers the SQL standard year range 0001 through 9999 (ISO/IEC 9075-2
   * 6.1 SR 6, Table 9) with the implicit six-digit precision (6.1 SR 34). Values
   * carrying sub-microsecond digits use the lossless UTC timestamp representation
   * so nanoseconds never overflow a 64-bit epoch count.
   *
   * @param values
   *          inferred column values
   * @return non-null timestamp value schema
   */
  private static Schema timestampStorageSchema(List<Object> values) {
    boolean subMicros = values.stream()
        .anyMatch(value -> value instanceof Timestamp timestamp && timestamp.getNanos() % 1_000 != 0);
    return subMicros
        ? TemporalValueType.UTC_TIMESTAMP.schema()
        : LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
  }

  /**
   * Widens a coarser UTC or local timestamp logical type when a declared
   * fractional precision exceeds what its epoch units can represent. Millisecond
   * storage widens to the matching microsecond storage at six digits or fewer;
   * precisions 7 through 9 use the lossless UTC or local timestamp representation
   * rather than 64-bit epoch nanoseconds, whose range is limited to 1677 through
   * 2262.
   *
   * @param base
   *          metadata-derived value schema
   * @param digits
   *          declared fractional-second digits
   * @param implied
   *          fractional-second digits implied by the source storage
   * @return widened timestamp schema, or a property-preserving copy
   */
  private static Schema widenTimestampStorage(Schema base, int digits, int implied) {
    String logicalName = base.getProp("logicalType");
    boolean utc = "timestamp-millis".equals(logicalName) || "timestamp-micros".equals(logicalName);
    boolean local = "local-timestamp-millis".equals(logicalName) || "local-timestamp-micros".equals(logicalName);
    if (implied < digits && (utc || local)) {
      Schema widened = digits > 6
          ? (utc ? TemporalValueType.UTC_TIMESTAMP.schema() : TemporalValueType.JDBC_LOCAL_TIMESTAMP.schema())
          : (utc
              ? LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG))
              : LogicalTypes.localTimestampMicros().addToSchema(Schema.create(Schema.Type.LONG)));
      // The precision declaration is excluded: callers re-declare it, and
      // Avro refuses to overwrite an existing property with a different value.
      copyStorageProps(base, widened, "jparq.temporal.precision");
      return widened;
    }
    return IntervalExpressionTypes.copyWithProps(base);
  }

  /**
   * Maps 64-bit epoch nanosecond storage to the lossless UTC or local timestamp
   * representation, whose year range covers the SQL standard range 0001 through
   * 9999 (ISO/IEC 9075-2 6.1 SR 6, Table 9). Epoch nanoseconds overflow after
   * 2262, so materialized nanosecond-backed columns must not retain that storage.
   * Other schemas, including coarser epoch storages covering the full year range,
   * are returned unchanged.
   *
   * @param schema
   *          chosen storage schema, possibly null-typed
   * @return UTC or local timestamp storage preserving the schema's properties, or
   *         the input schema when no mapping applies
   */
  private static Schema fullRangeTimestampStorage(Schema schema) {
    Schema base = JdbcTypeMapper.nonNullSchema(schema);
    LogicalType logical = base == null ? null : base.getLogicalType();
    Schema widened = logical instanceof LogicalTypes.TimestampNanos
        ? TemporalValueType.UTC_TIMESTAMP.schema()
        : logical instanceof LogicalTypes.LocalTimestampNanos ? TemporalValueType.JDBC_LOCAL_TIMESTAMP.schema() : null;
    if (widened == null) {
      return schema;
    }
    copyStorageProps(base, widened);
    return widened;
  }

  /**
   * Copies a storage schema's properties except those describing the storage
   * representation itself, which the target already carries.
   *
   * @param source
   *          schema whose properties are copied
   * @param target
   *          schema receiving the properties
   */
  private static void copyStorageProps(Schema source, Schema target) {
    copyStorageProps(source, target, null);
  }

  /**
   * Copies a storage schema's properties except those describing the storage
   * representation itself and one additional excluded property.
   *
   * @param source
   *          schema whose properties are copied
   * @param target
   *          schema receiving the properties
   * @param excluded
   *          property name to skip, or null to copy every representation property
   */
  private static void copyStorageProps(Schema source, Schema target, String excluded) {
    source.getObjectProps().forEach((name, value) -> {
      if (!"logicalType".equals(name) && !"jparq.temporalType".equals(name) && !name.equals(excluded)) {
        target.addProp(name, value);
      }
    });
  }

  /**
   * Builds a derived table schema from JDBC metadata, retaining declared temporal
   * precision the metadata drops.
   *
   * @param meta
   *          subquery result metadata
   * @param ref
   *          derived table reference, or null for anonymous inputs
   * @param fieldNames
   *          receives the allocated field names in projection order
   * @param valueSchemas
   *          receives the non-null value schemas in projection order
   * @param declaredSource
   *          producing statement, or null when its declarations are unknown
   * @return record schema for the materialized derived table
   * @throws SQLException
   *           if column metadata cannot be accessed
   */
  private Schema buildSubquerySchema(ResultSetMetaData meta, SqlParser.TableReference ref, List<String> fieldNames,
      List<Schema> valueSchemas, JParqPreparedStatement declaredSource) throws SQLException {
    String recordName = derivedRecordName(ref);
    int columnCount = meta.getColumnCount();
    List<Field> fields = new ArrayList<>(columnCount);
    Set<String> usedNames = new LinkedHashSet<>();
    List<Schema> declaredSchemas = null;
    for (int i = 1; i <= columnCount; i++) {
      // Correlated runs must not inherit decimal bounds from the NULL probe.
      Schema valueSchema = ref != null && ref.lateral() && requiresValueInference(meta, i)
          ? Schema.create(Schema.Type.STRING)
          : columnSchema(meta, i);
      int columnType = meta.getColumnType(i);
      declaredSchemas = resolveDeclaredSchemas(meta, i, declaredSource, declaredSchemas);
      Schema declared = declaredSchemaAt(declaredSchemas, i);
      // Non-LATERAL unknown columns are inferred by consumeResultSet instead.
      if (ref != null && ref.lateral() && columnType == Types.OTHER) {
        Schema inferred = inferSubqueryColumnSchema(ref, i);
        if (inferred != null) {
          valueSchema = inferred;
        } else if (declared != null && ref.unnest() == null && requiresValueInference(meta, i)) {
          valueSchema = inferredColumnSchema(columnType, List.of(), declared);
        }
      }
      if (declaredSource != null && (columnType == Types.TIME || columnType == Types.TIMESTAMP)) {
        Schema source = sourceColumnSchema(meta, i);
        valueSchema = withDeclaredPrecision(valueSchema, source, declared);
      }
      String alias = ref == null || ref.columnAliases().isEmpty() ? null : ref.columnAliases().get(i - 1);
      String sqlLabel = alias == null ? columnLabel(meta, i) : alias;
      String columnName = MaterializedNames.allocate(sqlLabel, usedNames);
      Schema union = valueSchema.getType() == Schema.Type.NULL
          ? valueSchema
          : Schema.createUnion(List.of(Schema.create(Schema.Type.NULL), valueSchema));
      Field field = new Field(columnName, union, null, Field.NULL_DEFAULT_VALUE);
      field.addProp(MaterializedNames.LOOKUP_KEY, Identifier.lookupKey(sqlLabel));
      field.addProp(MaterializedNames.SQL_LABEL, sqlLabel);
      fields.add(field);
      fieldNames.add(columnName);
      valueSchemas.add(valueSchema);
    }
    Schema schema = Schema.createRecord(MaterializedNames.recordName(recordName), null, null, false);
    schema.setFields(fields);
    return schema;
  }

  /**
   * Resolves the record name used for derived-table schemas and diagnostics.
   *
   * @param ref
   *          derived table reference, or null for the default name
   * @return alias, source table name, or {@code derived} for anonymous inputs
   */
  private static String derivedRecordName(SqlParser.TableReference ref) {
    if (ref == null) {
      return "derived";
    }
    String alias = ref.tableAlias();
    if (alias != null && !alias.isBlank()) {
      return alias;
    }
    String name = ref.tableName();
    if (name != null && !name.isBlank()) {
      return name;
    }
    return "derived";
  }

  private Schema inferSubqueryColumnSchema(SqlParser.TableReference ref, int columnIndex) throws SQLException {
    if (ref == null || ref.subquery() == null) {
      return null;
    }
    SqlParser.Select select = ref.subquery();
    List<Expression> expressions = select.expressions();
    if (expressions == null || columnIndex < 1 || columnIndex > expressions.size()) {
      return null;
    }
    Expression projection = expressions.get(columnIndex - 1);
    if (!(projection instanceof Column column)) {
      return null;
    }
    String columnName = column.getColumnName();
    if (columnName == null || columnName.isBlank()) {
      return null;
    }
    Schema sourceSchema = resolveSchemaForColumn(select.tableReferences(), column.getTable());
    if (sourceSchema == null) {
      return null;
    }
    Schema.Field field = findFieldIgnoreCase(sourceSchema, columnName);
    if (field == null) {
      return null;
    }
    return JdbcTypeMapper.nonNullSchema(field.schema());
  }

  private Schema resolveSchemaForColumn(List<SqlParser.TableReference> tableRefs, Table qualifier) throws SQLException {
    if (tableRefs == null || tableRefs.isEmpty()) {
      return null;
    }
    String qualifierName = null;
    if (qualifier != null) {
      if (qualifier.getName() != null && !qualifier.getName().isBlank()) {
        qualifierName = qualifier.getName();
      } else if (qualifier.getFullyQualifiedName() != null && !qualifier.getFullyQualifiedName().isBlank()) {
        qualifierName = qualifier.getFullyQualifiedName();
      } else if (qualifier.getUnquotedName() != null && !qualifier.getUnquotedName().isBlank()) {
        qualifierName = qualifier.getUnquotedName();
      }
    }
    String normalizedQualifier = JParqUtil.normalizeQualifier(qualifierName);
    SqlParser.TableReference match = null;
    if (normalizedQualifier != null) {
      for (SqlParser.TableReference candidate : tableRefs) {
        // A derived input exposes its materialized output columns; resolving it
        // by alias or inner table name would misread the inner source schema.
        if (candidate.isDerivedTable()) {
          continue;
        }
        if (normalizedQualifier.equals(JParqUtil.normalizeQualifier(candidate.tableAlias()))
            || normalizedQualifier.equals(JParqUtil.normalizeQualifier(candidate.tableName()))) {
          match = candidate;
          break;
        }
      }
    } else if (tableRefs.size() == 1 && !tableRefs.getFirst().isDerivedTable()) {
      match = tableRefs.getFirst();
    }
    if (match == null) {
      return null;
    }
    return schemaForTableReference(match);
  }

  /**
   * Resolves a subquery input using retained physical or inherited CTE schemas.
   *
   * @param table
   *          local table reference
   * @return its unqualified source columns, or null when unknown
   */
  private Set<String> subqueryTableColumns(Table table) {
    return subqueryTableColumns(table, cteResults, conf);
  }

  /**
   * Resolves input columns while the owning prepared plan is being constructed.
   *
   * @param table
   *          local source
   * @param ctes
   *          CTEs available during planning
   * @param configuration
   *          physical input configuration
   * @return source column names, or null when unknown
   */
  private Set<String> subqueryTableColumns(Table table, Map<Identifier, CteResult> ctes, Configuration configuration) {
    Set<String> virtual = SubqueryExecutor.virtualColumns(table);
    if (virtual != null) {
      return virtual;
    }
    try {
      CteResult cte = resolveCteResultByName(table.getName(), ctes);
      Schema schema;
      if (cte != null) {
        schema = cte.schema();
      } else {
        var location = stmt.getConn().resolveTable(table.getSchemaName(), table.getName());
        schema = validatedTable(location, configuration == null ? HadoopConfigurations.create() : configuration)
            .schema();
      }
      return schema.getFields().stream().map(Schema.Field::name).collect(Collectors.toSet());
    } catch (SQLException exception) {
      if (QueryCancellation.findCancellation(exception).isPresent()) {
        throw new IllegalStateException("Canceled while resolving subquery columns", exception);
      }
      return null;
    }
  }

  /**
   * Resolves nested input declarations without reading their rows.
   *
   * @param table
   *          local table or inherited CTE
   * @param ctes
   *          materialized CTE context
   * @param configuration
   *          physical input configuration, or null
   * @return source schema, or null when unknown
   */
  private Schema subqueryTableSchema(Table table, Map<Identifier, CteResult> ctes, Configuration configuration) {
    try {
      CteResult cte = resolveCteResultByName(table.getName(), ctes);
      if (cte != null) {
        return cte.schema();
      }
      var location = stmt.getConn().resolveTable(table.getSchemaName(), table.getName());
      return validatedTable(location, configuration == null ? HadoopConfigurations.create() : configuration).schema();
    } catch (SQLException exception) {
      if (QueryCancellation.findCancellation(exception).isPresent()) {
        throw new IllegalStateException("Canceled while resolving subquery schemas", exception);
      }
      return null;
    }
  }

  /**
   * Resolves a subquery source schema during execution, the lookup prepare-time
   * validation used: a materialized CTE visible to this statement contributes its
   * schema, and any other name reads the statement's cached physical table, so a
   * CTE shadowing a same-named table cannot misdeclare a row-predicate degree.
   *
   * @param table
   *          local table reference
   * @return its declared schema, or null when unknown
   */
  private Schema subqueryTableSchema(Table table) {
    return subqueryTableSchema(table, cteResults, conf);
  }

  /**
   * Checks all clauses and nested queries against their own source declarations.
   *
   * @param query
   *          query being planned
   * @param schema
   *          bound input schema
   * @param schemaName
   *          owning SQL schema
   * @param ctes
   *          inherited materialized CTEs
   * @param configuration
   *          physical input configuration
   */
  private void validateArrayDeclarations(SqlParser.Select query, Schema schema, String schemaName,
      Map<Identifier, CteResult> ctes, Configuration configuration) {
    new JParqResultSetMetaData(schema, query.labels(), query.columnNames(), null, null, schemaName, null,
        query.expressions()).validateArrayDeclarations(query, table -> subqueryTableSchema(table, ctes, configuration),
            operandsPreValidated);
  }

  private Schema schemaForTableReference(SqlParser.TableReference ref) throws SQLException {
    if (ref == null) {
      return null;
    }
    CteResult valueResult = resolveValueTable(ref);
    if (valueResult != null) {
      return valueResult.schema();
    }
    if (ref.commonTableExpression() != null) {
      CteResult result = resolveCteResult(ref.commonTableExpression(), cteResults);
      if (result != null) {
        return result.schema();
      }
    }
    if (ref.tableName() != null) {
      CteResult cte = resolveCteResultByName(ref.tableName(), cteResults);
      if (cte != null) {
        return cte.schema();
      }
      JParqConnection.TableLocation location = stmt.getConn().resolveTable(ref.schemaName(), ref.tableName());
      Configuration tableConf = HadoopConfigurations.create();
      configureParquetFiltering(tableConf);
      return validatedTable(location, tableConf).schema();
    }
    return null;
  }

  private Schema.Field findFieldIgnoreCase(Schema schema, String columnName) {
    if (schema == null || columnName == null) {
      return null;
    }
    for (Schema.Field field : schema.getFields()) {
      if (field.name().equals(columnName)) {
        return field;
      }
      if (field.name().equalsIgnoreCase(columnName)) {
        return field;
      }
    }
    return null;
  }

  private Schema buildResultSchema(ResultSetMetaData meta, String recordName, List<String> fieldNames,
      List<Schema> valueSchemas, List<String> columnAliases, List<List<Object>> rawRows,
      JParqPreparedStatement declaredSource) throws SQLException {
    int columnCount = meta.getColumnCount();
    if (columnAliases != null && !columnAliases.isEmpty() && columnAliases.size() != columnCount) {
      List<String> metaLabels = new ArrayList<>(columnCount);
      for (int i = 1; i <= columnCount; i++) {
        metaLabels.add(columnLabel(meta, i));
      }
      throw new SQLException("Number of column aliases (" + columnAliases.size()
          + ") does not match projected column count " + columnCount + " (metadata labels: " + metaLabels + ")");
    }
    List<Field> fields = new ArrayList<>(columnCount);
    Set<String> usedNames = new LinkedHashSet<>();
    List<Schema> declaredSchemas = null;
    for (int i = 1; i <= columnCount; i++) {
      String columnName;
      String lookupKey = null;
      if (columnAliases != null && !columnAliases.isEmpty()) {
        String alias = columnAliases.get(i - 1);
        if (alias == null || alias.isBlank()) {
          throw new SQLException("CTE column alias cannot be blank");
        }
        Identifier aliasId = Identifier.of(alias);
        if (aliasId == null) {
          throw new SQLException("Invalid CTE column alias: '" + alias + "'");
        }
        columnName = alias;
        lookupKey = aliasId.lookupKey();
      } else {
        columnName = columnLabel(meta, i);
        lookupKey = Identifier.lookupKey(columnName);
      }
      int columnType = meta.getColumnType(i);
      declaredSchemas = resolveDeclaredSchemas(meta, i, declaredSource, declaredSchemas);
      Schema declared = declaredSchemaAt(declaredSchemas, i);
      Schema valueSchema;
      if (requiresValueInference(meta, i) && (!rawRows.isEmpty() || columnType == Types.ARRAY)) {
        List<Object> values = new ArrayList<>(rawRows.size());
        for (List<Object> row : rawRows) {
          values.add(row.get(i - 1));
        }
        valueSchema = inferredColumnSchema(columnType, values, declared);
      } else if (columnType == Types.OTHER && requiresValueInference(meta, i) && declared != null) {
        valueSchema = inferredColumnSchema(columnType, List.of(), declared);
      } else if (declaredSource != null && (columnType == Types.TIME || columnType == Types.TIMESTAMP)) {
        valueSchema = withDeclaredPrecision(columnSchema(meta, i), sourceColumnSchema(meta, i), declared);
      } else {
        valueSchema = columnSchema(meta, i);
      }
      Schema union = valueSchema.getType() == Schema.Type.NULL
          ? valueSchema
          : Schema.createUnion(List.of(Schema.create(Schema.Type.NULL), valueSchema));
      String sqlLabel = columnName;
      columnName = MaterializedNames.allocate(sqlLabel, usedNames);
      Field field = new Field(columnName, union, null, Field.NULL_DEFAULT_VALUE);
      field.addProp(MaterializedNames.SQL_LABEL, sqlLabel);
      if (lookupKey != null) {
        field.addProp(MaterializedNames.LOOKUP_KEY, lookupKey);
      }
      fields.add(field);
      fieldNames.add(columnName);
      valueSchemas.add(valueSchema);
    }
    String schemaName = recordName == null || recordName.isBlank() ? "derived" : recordName;
    Schema schema = Schema.createRecord(MaterializedNames.recordName(schemaName), null, null, false);
    schema.setFields(fields);
    return schema;
  }

  /**
   * Builds a materialized value schema for a column requiring value inference,
   * preferring the producing statement's declared timestamp schema and precision
   * when the values are JDBC timestamps or the result is empty or all NULL.
   *
   * @param columnType
   *          JDBC column type
   * @param values
   *          materialized column values, or an empty list when no rows exist
   * @param declared
   *          producing statement's declared column schema, or null
   * @return non-null value schema
   * @throws SQLException
   *           if the values contain incompatible datetime families
   */
  private Schema inferredColumnSchema(int columnType, List<Object> values, Schema declared) throws SQLException {
    ValueColumnType type = switch (columnType) {
      case Types.ARRAY -> ValueColumnType.ARRAY;
      case Types.STRUCT -> ValueColumnType.STRUCT;
      case Types.OTHER -> determineColumnType(values);
      default -> ValueColumnType.DECIMAL;
    };
    Schema inferred = schemaForColumnType(type, values);
    if (columnType != Types.OTHER || declared == null) {
      return inferred;
    }
    Schema declaration = JdbcTypeMapper.nonNullSchema(declared);
    String declaredTimePrecision = declaredTextPrecision(declaration);
    TemporalValueType family = TemporalValueType.fromSchema(inferred);
    int inferredTimeType = JdbcTypeMapper.mapSchemaToJdbcType(inferred);
    if ((declaredTimePrecision != null || IntervalExpressionTypes.isNativePrecision(declaration))
        && (family == TemporalValueType.OFFSET_TIME || family == TemporalValueType.LOCAL_TIME
            || inferredTimeType == Types.TIME || inferredTimeType == Types.TIME_WITH_TIMEZONE)) {
      // Value inference cannot recover a declared offset-time or local-time
      // precision: window, set-operation and conditional columns carry it from
      // the producing statement's declaration so character text and JSON print
      // the same digits (ISO/IEC 9075-2 6.13 GR 11 d). A declaration without
      // an explicit digit count still declares its storage precision, so a
      // time-micros column feeding a conditional keeps six digits instead of
      // the generic value-inference type. A native-precision declaration -
      // LOCALTIME or CURRENT_TIME, whose digits depend on the execution
      // instant - carries its marker instead of a digit count, so the
      // value-driven shortest form wins and the nine-digit keyword default
      // never reaches the column (#537).
      Schema copy = IntervalExpressionTypes.copyWithProps(inferred);
      if (declaredTimePrecision != null) {
        copy.addProp("jparq.temporal.precision", declaredTimePrecision);
      } else {
        copy.addProp("jparq.temporal.nativePrecision", "true");
      }
      return copy;
    }
    if (JdbcTypeMapper.mapSchemaToJdbcType(declaration) != Types.TIMESTAMP) {
      return inferred;
    }
    if (type == ValueColumnType.TIMESTAMP
        || type == ValueColumnType.STRING && values.stream().allMatch(Objects::isNull)) {
      Schema copy = fullRangeTimestampStorage(IntervalExpressionTypes.copyWithProps(declaration));
      Schema valueStorage = JdbcTypeMapper.nonNullSchema(inferred);
      int valueDigits = TemporalValueType.fromSchema(valueStorage) == TemporalValueType.UTC_TIMESTAMP
          ? 9
          : IntervalExpressionTypes.logicalPrecision(valueStorage.getLogicalType());
      int declaredDigits = IntervalExpressionTypes.logicalPrecision(copy.getLogicalType());
      String declaredPrecision = copy.getProp("jparq.temporal.precision");
      // Storage covers the declared precision, never the values' finer digits:
      // a value beyond the declared precision truncates when written, and #729
      // casts window defaults to the value expression's type at evaluation.
      // The micros floor keeps materialized TIMESTAMP storage at the implicit
      // six-digit precision (6.1 SR 34); without a declaration the values
      // choose the storage.
      int targetDigits = declaredPrecision != null ? Math.max(Integer.parseInt(declaredPrecision), 6) : valueDigits;
      if (declaredDigits < targetDigits) {
        Schema widened = widenTimestampStorage(copy, targetDigits, declaredDigits);
        if (declaredPrecision != null && widened.getProp("jparq.temporal.precision") == null) {
          widened.addProp("jparq.temporal.precision", declaredPrecision);
        }
        return widened;
      }
      return copy;
    }
    return inferred;
  }

  /**
   * Resolves the fractional-second digit count a declared temporal schema gives
   * the character text of a derived column: an explicit declaration wins, and
   * otherwise the declaration's storage precision is carried, while a
   * native-precision declaration keeps the shortest valid form and a declaration
   * without precision information contributes none.
   *
   * @param declaration
   *          declared schema, possibly null
   * @return declared digit count as text, or null when the declaration gives no
   *         digit count
   */
  private static String declaredTextPrecision(Schema declaration) {
    if (declaration == null) {
      return null;
    }
    String precision = declaration.getProp("jparq.temporal.precision");
    if (precision != null || IntervalExpressionTypes.isNativePrecision(declaration)) {
      return precision;
    }
    int storagePrecision = IntervalExpressionTypes.declaredPrecision(declaration);
    return storagePrecision > 0 ? Integer.toString(storagePrecision) : null;
  }

  /**
   * Resolves the producing statement's declared projection schemas once when a
   * column needs value inference or declared temporal precision.
   *
   * @param meta
   *          metadata describing the column
   * @param column
   *          one-based column index
   * @param declaredSource
   *          producing statement, or null when its declarations are unknown
   * @param cached
   *          previously resolved declarations, or null
   * @return resolved declarations, or null when none are needed or available
   * @throws SQLException
   *           if column metadata or declarations cannot be accessed
   */
  private static List<Schema> resolveDeclaredSchemas(ResultSetMetaData meta, int column,
      JParqPreparedStatement declaredSource, List<Schema> cached) throws SQLException {
    if (declaredSource == null || cached != null) {
      return cached;
    }
    int columnType = meta.getColumnType(column);
    return columnType == Types.OTHER && requiresValueInference(meta, column) || columnType == Types.TIME
        || columnType == Types.TIMESTAMP ? declaredSource.declaredProjectionSchemas() : null;
  }

  /**
   * Looks up a column's declared schema within the resolved projection list.
   *
   * @param declaredSchemas
   *          resolved declarations, or null
   * @param column
   *          one-based column index
   * @return declared schema, or null when unavailable
   */
  private static Schema declaredSchemaAt(List<Schema> declaredSchemas, int column) {
    return declaredSchemas != null && column <= declaredSchemas.size() ? declaredSchemas.get(column - 1) : null;
  }

  /**
   * Determines whether materialized values are needed to infer a column schema.
   *
   * @param meta
   *          metadata describing the column
   * @param column
   *          one-based column index
   * @return whether the JDBC type, structured schema, or decimal precision is
   *         unknown
   * @throws SQLException
   *           if column metadata cannot be accessed
   */
  private static boolean requiresValueInference(ResultSetMetaData meta, int column) throws SQLException {
    int type = meta.getColumnType(column);
    Schema source = sourceColumnSchema(meta, column);
    return (type == Types.OTHER && !IntervalType.matches(source)
        && (source == null || source.getType() != Schema.Type.NULL))
        || ((type == Types.ARRAY || type == Types.STRUCT) && source == null)
        || ((type == Types.DECIMAL || type == Types.NUMERIC) && meta.getPrecision(column) == 0);
  }

  /**
   * Determine the Avro schema for a subquery column based on its JDBC type.
   *
   * @param meta
   *          metadata describing the column
   * @param column
   *          one-based column index
   * @return Avro schema representing the column type (excluding nullability)
   * @throws SQLException
   *           if column metadata cannot be accessed
   */
  private Schema columnSchema(ResultSetMetaData meta, int column) throws SQLException {
    int type = meta.getColumnType(column);
    Schema source = sourceColumnSchema(meta, column);
    if (source != null && AvroCoercions.isLocalTimestamp(source)) {
      return TemporalValueType.JDBC_LOCAL_TIMESTAMP.schema();
    }
    if (source != null && (type == Types.ARRAY || type == Types.STRUCT || IntervalType.matches(source)
        || TemporalValueType.fromSchema(source) != null || source.getType() == Schema.Type.NULL
        || type == Types.TIME && source.getLogicalType() instanceof LogicalTypes.TimeMillis
        || type == Types.TIME && source.getLogicalType() instanceof LogicalTypes.TimeMicros
        || type == Types.TIMESTAMP && AvroCoercions.isTimestamp(source) || JdbcTypeMapper.isCharacterType(type)
        || JdbcTypeMapper.isBinaryType(type))) {
      return type == Types.TIMESTAMP ? fullRangeTimestampStorage(source) : source;
    }
    return switch (type) {
      case Types.NULL -> Schema.create(Schema.Type.NULL);
      case Types.BOOLEAN, Types.BIT -> Schema.create(Schema.Type.BOOLEAN);
      case Types.TINYINT, Types.SMALLINT -> JdbcTypeMapper.declaredSchema(JDBCType.valueOf(type));
      case Types.INTEGER -> Schema.create(Schema.Type.INT);
      case Types.BIGINT -> Schema.create(Schema.Type.LONG);
      case Types.FLOAT, Types.REAL -> Schema.create(Schema.Type.FLOAT);
      case Types.DOUBLE -> Schema.create(Schema.Type.DOUBLE);
      case Types.NUMERIC, Types.DECIMAL -> decimalSchema(meta, column);
      case Types.DATE -> LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
      case Types.TIME -> LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
      case Types.TIMESTAMP -> LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
      case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY -> Schema.create(Schema.Type.BYTES);
      case Types.ARRAY -> inferredArraySchema(List.of());
      default -> Schema.create(Schema.Type.STRING);
    };
  }

  /**
   * Reads source schema information retained by driver metadata.
   *
   * @param meta
   *          output metadata
   * @param column
   *          one-based output index
   * @return source schema, or null for computed columns
   */
  private static Schema sourceColumnSchema(ResultSetMetaData meta, int column) {
    return meta instanceof AvroColumnMetadata avro ? avro.columnValueSchema(column) : null;
  }

  private Schema decimalSchema(ResultSetMetaData meta, int column) throws SQLException {
    int precision = meta.getPrecision(column);
    int scale = meta.getScale(column);
    LogicalType decimal = LogicalTypes.decimal(Math.max(precision, 1), Math.max(scale, 0));
    return decimal.addToSchema(Schema.create(Schema.Type.BYTES));
  }

  /**
   * Convert a JDBC value to an Avro-compatible representation honouring
   * registered logical types.
   *
   * @param value
   *          raw JDBC value (possibly {@code null})
   * @param schema
   *          Avro schema describing the non-null type
   * @return value coerced into the representation expected by Avro
   * @throws SQLException
   *           if coercion fails or a numeric conversion would lose information
   */
  private Object toAvroValue(Object value, Schema schema) throws SQLException {
    if (value == null) {
      return null;
    }
    Schema effective = JdbcTypeMapper.nonNullSchema(schema);
    if (IntervalType.matches(effective)) {
      return IntervalType.encode((TemporalInterval) value);
    }
    TemporalValueType temporal = TemporalValueType.fromSchema(effective);
    if (temporal != null) {
      try {
        // Values already in the target's Java representation are stored as-is:
        // re-encoding a JDBC Timestamp as wall-clock text would collapse
        // distinct instants during a DST overlap on decode.
        return temporal.isInstance(value) ? value : temporal.encode(value);
      } catch (DateTimeException e) {
        throw new SQLException("Invalid temporal value during materialization", "22007", e);
      }
    }
    LogicalType logical = effective.getLogicalType();
    if (logical instanceof LogicalTypes.Date) {
      Date date = value instanceof Date d ? d : Date.valueOf(value.toString());
      return toEpochDays(date);
    }
    if (logical instanceof LogicalTypes.TimeMillis) {
      Time time = DateTimeFunctions.toTime(value);
      return toMillisOfDay(time);
    }
    if (logical instanceof LogicalTypes.TimeMicros) {
      return toMillisOfDay(DateTimeFunctions.toTime(value)) * 1000L;
    }
    if (logical instanceof LogicalTypes.TimestampMillis) {
      return toEpochUnits(value, 1_000L, false);
    }
    if (logical instanceof LogicalTypes.TimestampMicros) {
      return toEpochUnits(value, 1_000_000L, false);
    }
    if (logical instanceof LogicalTypes.TimestampNanos) {
      return toEpochUnits(value, 1_000_000_000L, false);
    }
    if (logical instanceof LogicalTypes.LocalTimestampMillis) {
      return toEpochUnits(value, 1_000L, true);
    }
    if (logical instanceof LogicalTypes.LocalTimestampMicros) {
      return toEpochUnits(value, 1_000_000L, true);
    }
    if (logical instanceof LogicalTypes.LocalTimestampNanos) {
      return toEpochUnits(value, 1_000_000_000L, true);
    }
    if (logical == null && AvroCoercions.isTimestamp(effective)) {
      return toEpochUnits(value, AvroCoercions.timestampUnits(effective), AvroCoercions.isLocalTimestamp(effective));
    }
    if (logical instanceof LogicalTypes.Decimal decimal) {
      return toDecimalBytes(value, decimal);
    }
    return switch (effective.getType()) {
      case BOOLEAN -> asBoolean(value);
      case INT, LONG -> toExactInteger(value, effective);
      case FLOAT -> asNumber(value).floatValue();
      case DOUBLE -> asNumber(value).doubleValue();
      case BYTES -> toBinary(value);
      case STRING -> value.toString();
      case ARRAY -> {
        List<?> elements = value instanceof Object[] array ? Arrays.asList(array) : (List<?>) value;
        List<Object> converted = new ArrayList<>(elements.size());
        for (Object element : elements) {
          converted.add(toAvroValue(element, effective.getElementType()));
        }
        yield converted;
      }
      case MAP -> {
        if (!(value instanceof Map<?, ?> map)) {
          yield value;
        }
        Map<String, Object> converted = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
          converted.put(entry.getKey() == null ? null : entry.getKey().toString(),
              toAvroValue(entry.getValue(), effective.getValueType()));
        }
        yield converted;
      }
      default -> value;
    };
  }

  private String columnLabel(ResultSetMetaData meta, int column) throws SQLException {
    String label = meta instanceof AvroColumnMetadata avro ? avro.columnSqlLabel(column) : meta.getColumnLabel(column);
    if (label == null || label.isBlank()) {
      label = meta.getColumnName(column);
    }
    if (label == null || label.isBlank()) {
      label = "column_" + column;
    }
    return label;
  }

  private Number asNumber(Object value) throws SQLException {
    if (value instanceof Number num) {
      return num;
    }
    try {
      return new BigDecimal(value.toString());
    } catch (NumberFormatException e) {
      throw new SQLException("Value '" + value + "' cannot be coerced to a number", e);
    }
  }

  /**
   * Converts an integral value without truncating fractions or overflowing,
   * validating a retained TINYINT/SMALLINT declaration against its range.
   *
   * @param value
   *          the numeric value to convert
   * @param schema
   *          the target Avro schema, possibly carrying a narrow integer
   *          declaration
   * @return the exact integer value
   * @throws SQLException
   *           if the value is not numeric, the conversion would lose information,
   *           or the value is outside a retained narrow integer range (22003,
   *           ISO/IEC 9075-2 6.13 GR 8a ii)
   */
  private Number toExactInteger(Object value, Schema schema) throws SQLException {
    Schema.Type type = schema.getType();
    int narrow = JdbcTypeMapper.narrowIntegerType(schema);
    try {
      if (value instanceof Byte || value instanceof Short || value instanceof Integer) {
        Number number = (Number) value;
        if (type == Schema.Type.INT) {
          return (int) NumericType.checkRange(narrow, number.intValue());
        }
        return number.longValue();
      }
      if (value instanceof Long number) {
        if (type == Schema.Type.LONG) {
          return number;
        }
        return (int) NumericType.checkRange(narrow, Math.toIntExact(number));
      }
      BigDecimal number = value instanceof BigDecimal decimal ? decimal : new BigDecimal(asNumber(value).toString());
      if (type == Schema.Type.INT) {
        return (int) NumericType.checkRange(narrow, number.intValueExact());
      }
      return number.longValueExact();
    } catch (ArithmeticException | NumberFormatException e) {
      throw new SQLDataException("Cannot convert value '" + value + "' to " + type + " without loss", "22003", e);
    }
  }

  private Boolean asBoolean(Object value) {
    if (value instanceof Boolean bool) {
      return bool;
    }
    if (value instanceof Number num) {
      return num.intValue() != 0;
    }
    return Boolean.parseBoolean(value.toString());
  }

  private Object toBinary(Object value) {
    if (value instanceof byte[] bytes) {
      return ByteBuffer.wrap(bytes);
    }
    if (value instanceof ByteBuffer buffer) {
      return buffer;
    }
    if (value instanceof String str) {
      return ByteBuffer.wrap(str.getBytes(StandardCharsets.UTF_8));
    }
    return ByteBuffer.wrap(value.toString().getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Encodes a decimal without rounding or exceeding the target precision.
   *
   * @param value
   *          the JDBC numeric value
   * @param decimal
   *          the target logical decimal type
   * @return the encoded unscaled decimal bytes
   * @throws SQLException
   *           if the value is not numeric, requires rounding, or exceeds the
   *           target precision
   */
  private Object toDecimalBytes(Object value, LogicalTypes.Decimal decimal) throws SQLException {
    BigDecimal number;
    if (value instanceof BigDecimal bigDecimal) {
      number = bigDecimal;
    } else {
      try {
        number = new BigDecimal(value.toString());
      } catch (NumberFormatException e) {
        throw new SQLException("Value '" + value + "' cannot be coerced to a decimal", e);
      }
    }
    try {
      number = number.setScale(decimal.getScale(), java.math.RoundingMode.UNNECESSARY);
    } catch (ArithmeticException e) {
      throw new SQLException(
          "Cannot convert value '" + value + "' to decimal scale " + decimal.getScale() + " without rounding", "22003",
          e);
    }
    if (number.precision() > decimal.getPrecision()) {
      throw new SQLException("Value '" + value + "' exceeds decimal precision " + decimal.getPrecision(), "22003");
    }
    return ByteBuffer.wrap(number.unscaledValue().toByteArray());
  }

  private int toEpochDays(Date date) {
    return (int) date.toLocalDate().toEpochDay();
  }

  private int toMillisOfDay(Time time) {
    return (int) (DateTimeFunctions.toLocalTime(time).toNanoOfDay() / 1_000_000L);
  }

  /**
   * Encodes a temporal value as epoch units matching the target logical type's
   * resolution. Local timestamps store their wall-clock fields against the UTC
   * origin, mirroring {@link AvroCoercions#unwrap}; values already in a stored
   * numeric representation pass through unchanged.
   *
   * @param value
   *          temporal or already-encoded numeric value
   * @param unitsPerSecond
   *          stored units per second: 1000, 1000000, or 1000000000
   * @param localFields
   *          whether wall-clock fields use the UTC origin rather than an instant
   * @return the stored epoch units
   * @throws SQLException
   *           if the value is not a valid temporal representation, carrying
   *           SQLState 22007, or the units overflow the target range, carrying
   *           SQLState 22008
   */
  private long toEpochUnits(Object value, long unitsPerSecond, boolean localFields) throws SQLException {
    if (value instanceof Number number) {
      return number.longValue();
    }
    final Instant instant;
    try {
      if (value instanceof Timestamp timestamp) {
        instant = localFields ? timestamp.toLocalDateTime().toInstant(ZoneOffset.UTC) : timestamp.toInstant();
      } else if (value instanceof LocalDateTime local) {
        instant = local.toInstant(ZoneOffset.UTC);
      } else if (value instanceof OffsetDateTime offset) {
        instant = localFields ? offset.toLocalDateTime().toInstant(ZoneOffset.UTC) : offset.toInstant();
      } else if (value instanceof Instant direct) {
        instant = direct;
      } else {
        instant = temporalInstant(value.toString(), localFields);
      }
    } catch (DateTimeException | IllegalArgumentException e) {
      throw new SQLException("Invalid temporal value during materialization", "22007", e);
    }
    try {
      return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), unitsPerSecond),
          instant.getNano() / (1_000_000_000L / unitsPerSecond));
    } catch (ArithmeticException e) {
      throw new SQLException("Temporal value out of range during materialization", "22008", e);
    }
  }

  /**
   * Parses a textual temporal representation, treating it as wall-clock fields
   * for local targets and as a JVM-zone timestamp otherwise.
   *
   * @param text
   *          textual temporal value
   * @param localFields
   *          whether the text denotes wall-clock fields
   * @return the represented instant
   */
  private static Instant temporalInstant(String text, boolean localFields) {
    String trimmed = text.trim();
    if (localFields) {
      return LocalDateTime.parse(trimmed.replaceFirst(" ", "T")).toInstant(ZoneOffset.UTC);
    }
    try {
      return Timestamp.valueOf(trimmed).toInstant();
    } catch (IllegalArgumentException notJdbcText) {
      return Instant.parse(trimmed);
    }
  }

  /**
   * Evaluates local CTEs and replaces equivalent inherited names in the runtime
   * scope.
   *
   * @param ctes
   *          local declarations in evaluation order
   * @param target
   *          mutable runtime scope initially containing inherited CTE results
   * @throws SQLException
   *           if a declaration cannot be evaluated
   */
  private void evaluateCommonTableExpressions(List<SqlParser.CommonTableExpression> ctes,
      Map<Identifier, CteResult> target) throws SQLException {
    if (ctes == null || ctes.isEmpty()) {
      return;
    }
    Map<Identifier, Boolean> declared = new HashMap<>();
    for (SqlParser.CommonTableExpression cte : ctes) {
      if (cte == null) {
        continue;
      }
      Identifier key = cte.name();
      if (key == null) {
        throw new SQLException("CTE definition is missing a name");
      }
      // Defensive guard: SqlParser.buildCteLookup already rejects duplicate SQL
      // declarations.
      if (key.resolve(declared) != null) {
        throw SqlExceptions.syntaxFailure("Duplicate CTE name detected: " + cte.name().text());
      }
      declared.put(key, Boolean.TRUE);
      CteResult result = evaluateCte(cte, target);
      Map<Identifier, Boolean> localName = Map.of(key, Boolean.TRUE);
      target.keySet().removeIf(existing -> existing.resolve(localName) != null);
      target.put(key, result);
    }
  }

  private CteResult evaluateCte(SqlParser.CommonTableExpression cte, Map<Identifier, CteResult> available)
      throws SQLException {
    if (cte == null) {
      throw new SQLException("CTE definition cannot be null");
    }
    // Only a WITH RECURSIVE declaration may self-reference; without the keyword
    // a matching name inside the body resolves to an enclosing CTE or table.
    if (cte.selfReferenced()) {
      if (cte.recursive()) {
        if (cte.selfReferencedInExpression()) {
          throw SqlExceptions.syntaxFailure(
              "Recursive reference to CTE '" + cte.name().text() + "' must not appear within an expression subquery");
        }
        return evaluateRecursiveCte(cte, available);
      }
      requireSelfReferenceTarget(cte, available);
    }
    return executeCteQuery(cte.sql(), available, cte.name(), cte.columnAliases());
  }

  /**
   * Rejects a non-recursive CTE whose body references its own name when neither
   * an enclosing CTE nor a physical table resolves that name, so the failure
   * explains that self-reference requires the RECURSIVE keyword instead of
   * surfacing as an unknown table inside the CTE body.
   *
   * @param cte
   *          non-recursive CTE whose body references its own name
   * @param available
   *          CTE results visible to the body, including enclosing declarations
   * @throws SQLException
   *           if the self-reference resolves to nothing outside the CTE
   */
  private void requireSelfReferenceTarget(SqlParser.CommonTableExpression cte, Map<Identifier, CteResult> available)
      throws SQLException {
    if (cte.name().resolve(available) != null) {
      return;
    }
    try {
      stmt.getConn().resolveTable(null, cte.name().text());
    } catch (TableNotFoundException notATable) {
      throw new SQLSyntaxErrorException(
          "CTE '" + cte.name().text() + "' references itself, but a CTE's own name is only visible"
              + " inside its body when the WITH clause is declared WITH RECURSIVE",
          "42000", notATable);
    }
  }

  /**
   * Evaluates a potentially recursive CTE by materializing the anchor branch and
   * iterating the recursive branches against the working table until it empties.
   *
   * <p>
   * ISO/IEC 9075-2 7.13 SR 3 g i requires every potentially recursive &lt;with
   * list element&gt; to specify a &lt;with column list&gt;; accepting a recursive
   * CTE without one is a non-standard extension whose columns align by ordinal
   * position between the branches.
   *
   * @param cte
   *          the recursive CTE declaration
   * @param available
   *          CTE results visible to the declaration
   * @return the materialized CTE rows and their schema
   * @throws SQLException
   *           if a branch cannot execute, projects a different degree, or
   *           produces values that cannot be cast to the anchor column types
   */
  private CteResult evaluateRecursiveCte(SqlParser.CommonTableExpression cte, Map<Identifier, CteResult> available)
      throws SQLException {
    if (!(cte.query() instanceof SqlParser.SetQuery setQuery)) {
      throw new SQLException("Recursive CTE '" + cte.name().text() + "' must use a UNION or UNION ALL set query");
    }
    List<SqlParser.SetComponent> components = setQuery.components();
    if (components == null || components.isEmpty()) {
      return executeCteQuery(cte.sql(), available, cte.name(), cte.columnAliases());
    }
    CteResult anchor = executeCteQuery(components.get(0).sql(), available, cte.name(), cte.columnAliases());
    Schema schema = anchor.schema();
    boolean dedupeAnchorRows = components.size() > 1 && components.get(1).operator() == SqlParser.SetOperator.UNION;
    LinkedHashSet<List<Object>> distinct = new LinkedHashSet<>();
    List<GenericRecord> initialRows;
    if (dedupeAnchorRows) {
      initialRows = new ArrayList<>();
      for (GenericRecord record : anchor.rows()) {
        if (distinct.add(recursiveRowKey(record))) {
          initialRows.add(record);
        }
      }
    } else {
      initialRows = new ArrayList<>(anchor.rows());
      for (GenericRecord record : initialRows) {
        distinct.add(recursiveRowKey(record));
      }
    }
    List<GenericRecord> accumulated = new ArrayList<>(initialRows);
    List<GenericRecord> working = new ArrayList<>(initialRows);
    List<ColumnAlignment> alignmentColumns = alignmentColumns(schema);
    Identifier key = cte.name();
    boolean changed;
    do {
      changed = false;
      if (working.isEmpty()) {
        break;
      }
      Map<Identifier, CteResult> iterationContext = new LinkedHashMap<>(available);
      iterationContext.put(key, new CteResult(schema, List.copyOf(working)));
      List<GenericRecord> nextWorking = new ArrayList<>();
      List<GenericRecord> rowsToAdd = new ArrayList<>();
      for (int i = 1; i < components.size(); i++) {
        SqlParser.SetComponent component = components.get(i);
        SqlParser.SetOperator operator = component.operator();
        if (operator != SqlParser.SetOperator.UNION && operator != SqlParser.SetOperator.UNION_ALL) {
          throw new SQLException("Recursive CTE '" + cte.name() + "' uses unsupported operator " + operator);
        }
        CteResult partial = executeCteQuery(component.sql(), iterationContext, cte.name(), cte.columnAliases());
        if (!sameDegree(schema, partial.schema())) {
          // Prepare-time degree validation rejects resolvable mismatches first,
          // so this guard only fires for a branch whose degree stays unknown at
          // prepare time; it dereferences neither schema, which may be null.
          throw new SQLSyntaxErrorException(
              "Recursive CTE '" + cte.name().text() + "' components must project the same number of columns", "42000");
        }
        if (!partial.rows().isEmpty()) {
          checkForbiddenCasts(schema, partial.schema());
        }
        List<GenericRecord> alignedRows = new ArrayList<>(partial.rows().size());
        for (GenericRecord record : partial.rows()) {
          alignedRows.add(alignRecord(record, schema, alignmentColumns));
        }
        if (operator == SqlParser.SetOperator.UNION) {
          for (GenericRecord record : alignedRows) {
            if (distinct.add(recursiveRowKey(record))) {
              rowsToAdd.add(record);
              nextWorking.add(record);
            }
          }
        } else if (!alignedRows.isEmpty()) {
          rowsToAdd.addAll(alignedRows);
          nextWorking.addAll(alignedRows);
        }
      }
      if (!rowsToAdd.isEmpty()) {
        accumulated.addAll(rowsToAdd);
        working = nextWorking;
        changed = true;
      } else {
        working = List.of();
      }
    } while (changed);
    return new CteResult(schema, List.copyOf(accumulated));
  }

  /**
   * Builds a recursive UNION key from logical field values, retaining the
   * original row for output.
   *
   * @param record
   *          materialized recursive row
   * @return normalized SQL equality key
   */
  private static List<Object> recursiveRowKey(GenericRecord record) {
    List<Object> values = new ArrayList<>(record.getSchema().getFields().size());
    for (Schema.Field field : record.getSchema().getFields()) {
      values.add(AvroCoercions.unwrap(record.get(field.pos()), field.schema()));
    }
    return RelationalKeys.row(values);
  }

  private CteResult executeCteQuery(String sql, Map<Identifier, CteResult> context, Identifier tableName,
      List<String> columnAliases) throws SQLException {
    try (JParqPreparedStatement prepared = prepareSubqueryStatement(sql, context);
        ResultSet rs = prepared.executeQuery()) {
      String recordName = tableName == null ? null : tableName.text();
      return consumeResultSet(rs, recordName, columnAliases, prepared);
    }
  }

  /**
   * Reads one column from a subquery result for materialization, retaining stored
   * wall-clock fields inside container values when the driver supports it, so
   * logical values re-encode without host-zone normalization.
   *
   * @param rs
   *          subquery result set positioned on the current row
   * @param column
   *          one-based column index
   * @return the column value, or null for SQL NULL
   * @throws SQLException
   *           if the column cannot be read
   */
  private static Object materializedValue(ResultSet rs, int column) throws SQLException {
    return rs instanceof JParqResultSet jparq ? jparq.getObjectRetainingLocalFields(column) : rs.getObject(column);
  }

  /**
   * Converts a subquery result to records, retaining declared temporal precision
   * the JDBC metadata drops.
   *
   * @param rs
   *          subquery result positioned before the first row
   * @param tableName
   *          record name carrying the CTE or derived table identity
   * @param columnAliases
   *          optional output column aliases
   * @param declaredSource
   *          producing statement, or null when its declarations are unknown
   * @return materialized rows and their schema
   * @throws SQLException
   *           if a value cannot be converted to its output type
   */
  private CteResult consumeResultSet(ResultSet rs, String tableName, List<String> columnAliases,
      JParqPreparedStatement declaredSource) throws SQLException {
    ResultSetMetaData meta = rs.getMetaData();
    List<String> fieldNames = new ArrayList<>(meta.getColumnCount());
    List<Schema> valueSchemas = new ArrayList<>(meta.getColumnCount());
    boolean inferTypes = false;
    for (int i = 1; i <= meta.getColumnCount(); i++) {
      inferTypes |= requiresValueInference(meta, i);
    }
    List<List<Object>> rawRows = new ArrayList<>();
    Schema schema = inferTypes
        ? null
        : buildResultSchema(meta, tableName, fieldNames, valueSchemas, columnAliases, List.of(), declaredSource);
    List<GenericRecord> rows = new ArrayList<>();
    while (rs.next()) {
      List<Object> values = new ArrayList<>(meta.getColumnCount());
      for (int i = 1; i <= meta.getColumnCount(); i++) {
        values.add(materializedValue(rs, i));
      }
      if (inferTypes) {
        rawRows.add(values);
      } else {
        rows.add(materializeResultRow(values, schema, fieldNames, valueSchemas));
      }
    }
    if (inferTypes) {
      // Unknown types or decimal bounds require buffering. Release each row as it
      // is converted so the two complete row collections are never retained.
      schema = buildResultSchema(meta, tableName, fieldNames, valueSchemas, columnAliases, rawRows, declaredSource);
      for (int i = 0; i < rawRows.size(); i++) {
        rows.add(materializeResultRow(rawRows.set(i, null), schema, fieldNames, valueSchemas));
      }
    }
    return new CteResult(schema, rows);
  }

  /**
   * Converts one JDBC row to its materialized Avro representation.
   *
   * @param values
   *          the JDBC column values
   * @param schema
   *          the result record schema
   * @param fieldNames
   *          the output field names in projection order
   * @param valueSchemas
   *          the non-null column schemas in projection order
   * @return the converted row
   * @throws SQLException
   *           if a value cannot be converted to its output type
   */
  private GenericRecord materializeResultRow(List<Object> values, Schema schema, List<String> fieldNames,
      List<Schema> valueSchemas) throws SQLException {
    GenericData.Record record = new GenericData.Record(schema);
    for (int i = 0; i < fieldNames.size(); i++) {
      record.put(fieldNames.get(i), toAvroValue(values.get(i), valueSchemas.get(i)));
    }
    return record;
  }

  private CteResult resolveCteResult(SqlParser.CommonTableExpression cte, Map<Identifier, CteResult> available) {
    if (cte == null || available == null || available.isEmpty()) {
      return null;
    }
    return cte.name().resolve(available);
  }

  private CteResult resolveCteResultByName(String name, Map<Identifier, CteResult> available) {
    if (name == null || available == null || available.isEmpty()) {
      return null;
    }
    Identifier key = Identifier.of(name);
    if (key == null) {
      return null;
    }
    return key.resolve(available);
  }

  /**
   * Checks whether two materialized records have the same column degree. Set
   * operation branches align by ordinal position, so their column labels may
   * differ (ISO/IEC 9075-2 7.13 SR 17 b).
   *
   * @param expected
   *          the anchor schema
   * @param actual
   *          the recursive term schema
   * @return whether both schemas are records with the same number of fields
   */
  private boolean sameDegree(Schema expected, Schema actual) {
    return expected != null && actual != null && expected.getType() == Schema.Type.RECORD
        && actual.getType() == Schema.Type.RECORD && expected.getFields().size() == actual.getFields().size();
  }

  /**
   * Precomputes the per-column target declarations of a recursive alignment once
   * for the whole CTE instead of recomputing them for every row and column.
   *
   * @param targetSchema
   *          the anchor schema
   * @return non-null target column schemas and whether their elements hold
   *         intervals directly or in nested collections
   */
  private static List<ColumnAlignment> alignmentColumns(Schema targetSchema) {
    List<Field> targetFields = targetSchema.getFields();
    List<ColumnAlignment> columns = new ArrayList<>(targetFields.size());
    for (Field field : targetFields) {
      Schema nonNullSchema = JdbcTypeMapper.nonNullSchema(field.schema());
      Schema elementType = arrayElementType(nonNullSchema);
      columns.add(new ColumnAlignment(nonNullSchema, elementType != null && hasIntervalElements(elementType)));
    }
    return columns;
  }

  /**
   * Precomputed alignment target for one recursive CTE column.
   *
   * @param nonNullSchema
   *          the non-null anchor column schema
   * @param intervalElements
   *          whether the collection elements hold intervals directly or inside
   *          nested collections
   */
  private record ColumnAlignment(Schema nonNullSchema, boolean intervalElements) {
  }

  /**
   * Rejects the column combinations of a recursive term whose 6.13 SR 6
   * combination-table entry is not valid against the anchor's declared column
   * types. Classifying from the branch's materialized schemas once per producing
   * iteration, rather than from runtime values, covers NULL values, binary values
   * unwrapped to text and every nesting level of a collection without relying on
   * a non-null element being present. Empty branches are skipped by the caller
   * because a value-inferred {@code Types.OTHER} projection without rows
   * materializes with a fallback VARCHAR schema; rejecting empty branches is
   * tracked by #796 and #797.
   *
   * @param targetSchema
   *          the anchor schema
   * @param sourceSchema
   *          the recursive term branch schema
   * @throws SQLException
   *           with SQLState 42000 if any column combination is marked not valid
   *           by 6.13 SR 6 and its SR 7, SR 8 or SR 13 conditions
   */
  private static void checkForbiddenCasts(Schema targetSchema, Schema sourceSchema) throws SQLException {
    List<Field> targetFields = targetSchema.getFields();
    List<Field> sourceFields = sourceSchema.getFields();
    for (int i = 0; i < targetFields.size(); i++) {
      Schema sourceFieldSchema = sourceFields.get(i).schema();
      Field targetField = targetFields.get(i);
      if (isForbiddenCast(sourceFieldSchema, targetField.schema())) {
        throw new SQLException(
            "Recursive CTE column '" + targetField.name() + "' value of type " + sqlTypeName(sourceFieldSchema)
                + " cannot be cast to the anchor column type " + sqlTypeName(targetField.schema()),
            "42000");
      }
    }
  }

  /**
   * Formats a schema's SQL type for a recursive alignment error message, using
   * SQL {@code <element type> ARRAY} form for collections and spaced interval
   * qualifiers such as {@code INTERVAL DAY TO HOUR}.
   *
   * @param schema
   *          the column schema, possibly nullable
   * @return readable SQL type name, such as {@code INTEGER},
   *         {@code INTEGER ARRAY} or {@code INTERVAL DAY}
   */
  private static String sqlTypeName(Schema schema) {
    Schema element = arrayElementType(schema);
    if (element != null) {
      return sqlTypeName(element) + " ARRAY";
    }
    return IntervalType.matches(schema)
        ? "INTERVAL " + IntervalType.qualifier(schema).name().replace('_', ' ')
        : JDBCType.valueOf(JdbcTypeMapper.mapSchemaToJdbcType(schema)).getName();
  }

  /**
   * Aligns a recursive term row to the anchor schema by ordinal position, casting
   * each value to the anchor column's declared type. For a recursively referred
   * column the GR 3 b cast target is the anchor type (ISO/IEC 9075-2 7.13 SR 21 b
   * iv 3 B). Combinations the 6.13 SR 6 table marks not valid have already been
   * rejected by {@link #checkForbiddenCasts} before any row is aligned.
   *
   * <p>
   * Known deviations: columns that are not recursively referred to are also cast
   * to the anchor type instead of taking the 9.5 result type of both operands
   * (7.13 SR 21 b iv 2, #796), and fractional values are rejected instead of
   * being rounded or truncated by the cast (6.13 GR 8 a i, #726).
   *
   * @param record
   *          the recursive term row
   * @param targetSchema
   *          the anchor schema
   * @param columns
   *          precomputed alignment targets for each anchor column
   * @return the aligned row, or {@code record} when already in the target schema
   * @throws SQLException
   *           if a value cannot be cast to the anchor column's declared type:
   *           character text that is not a valid number raises 22018 and
   *           character text that is not a valid date or time raises 22007 (6.13
   *           GR 8 b i, 9 b i, 13 a ii, 15 a iii), and GR 5 b applies the same
   *           classification to each element of a collection; character text cast
   *           to an interval target is parsed by the GR 19 b literal rules and
   *           text they cannot apply to raises 22006 (GR 19 b ii);
   *           store-assignment overflow or temporal range failures keep their
   *           22003, 22007 or 22008 SQLState; and a cast the engine cannot
   *           perform yet, such as the GR 13 c truncation of TIMESTAMP to DATE or
   *           the GR 19 a interval formed from a single-field number, raises
   *           0A000 instead of an unclassified failure until #797 applies the
   *           full 6.13 cast rules
   */
  private GenericRecord alignRecord(GenericRecord record, Schema targetSchema, List<ColumnAlignment> columns)
      throws SQLException {
    if (record == null || targetSchema == null) {
      return record;
    }
    if (record.getSchema() == targetSchema) {
      return record;
    }
    List<Field> sourceFields = record.getSchema().getFields();
    List<Field> targetFields = targetSchema.getFields();
    GenericData.Record converted = new GenericData.Record(targetSchema);
    for (int i = 0; i < targetFields.size(); i++) {
      ColumnAlignment column = columns.get(i);
      Schema nonNullSchema = column.nonNullSchema();
      Object raw = AvroCoercions.unwrap(record.get(i), sourceFields.get(i).schema());
      try {
        // Only the alignment applies the GR 19 b interval text rules; the
        // helper parses text for interval targets before the shared
        // conversion sees the value.
        converted.put(i,
            toAvroValue(alignmentIntervalText(raw, nonNullSchema, column.intervalElements()), nonNullSchema));
      } catch (SQLException e) {
        throw alignmentFailure(targetFields.get(i), raw, nonNullSchema, e.getSQLState() != null ? e : null, e);
      } catch (IllegalArgumentException e) {
        // Engine bad-value failures carry their classified SQLState in the
        // cause chain, such as the 22007 or 22008 of a TIME text parse.
        throw alignmentFailure(targetFields.get(i), raw, nonNullSchema, SqlExceptions.findSqlStateFailure(e), e);
      } catch (ClassCastException e) {
        // A conversion the engine cannot represent, such as a numeric value
        // reaching the unconditional cast of an interval target, carries no
        // state of its own; the combination is classified here.
        throw alignmentFailure(targetFields.get(i), raw, nonNullSchema, SqlExceptions.findSqlStateFailure(e), e);
      }
    }
    return converted;
  }

  /**
   * Converts character text to the interval it denotes for the recursive
   * alignment, at the top level and inside collection elements, so the 6.13 GR 19
   * b literal rules apply to the anchor's interval columns. The rules apply
   * without the leading-precision enforcement of the top-level CAST converter,
   * because an anchor schema carries no leading precision (#474). The other
   * materialization paths keep the 9.5 result type rules and must not coerce text
   * into an interval (9.5 SR 3 a i allows character only with character), so the
   * parse stays on the alignment path. A collection whose element type is not an
   * interval, directly or inside nested collections, is returned unchanged
   * without copying.
   *
   * @param raw
   *          the recursive term value
   * @param nonNullTargetSchema
   *          the non-null anchor column or element schema
   * @param intervalElements
   *          whether the collection's element type holds intervals directly or
   *          inside nested collections
   * @return the value with character text for interval targets replaced by the
   *         parsed intervals, or the value unchanged
   * @throws IllegalArgumentException
   *           if character text cannot form an interval; the alignment failure
   *           classification reports 22006 (6.13 GR 19 b ii)
   */
  private static Object alignmentIntervalText(Object raw, Schema nonNullTargetSchema, boolean intervalElements) {
    if (raw instanceof CharSequence text) {
      if (!IntervalType.matches(nonNullTargetSchema)) {
        return raw;
      }
      try {
        return IntervalCasts.characterValue(text.toString().trim(), nonNullTargetSchema);
      } catch (IllegalArgumentException | ArithmeticException | DateTimeException failure) {
        // The alignment failure classification reports the invalid interval
        // format data exception for text the GR 19 b rules cannot apply to
        // (GR 19 b ii); the wrapper keeps the cause chain of a classified
        // overflow failure.
        throw new IllegalArgumentException("Interval text is not a valid interval format: " + text, failure);
      }
    }
    if ((raw instanceof Object[] || raw instanceof List<?>) && intervalElements) {
      Schema elementType = JdbcTypeMapper.nonNullSchema(arrayElementType(nonNullTargetSchema));
      if (elementType != null) {
        boolean childIntervalElements = hasIntervalElements(arrayElementType(elementType));
        List<?> elements = raw instanceof Object[] array ? Arrays.asList(array) : (List<?>) raw;
        List<Object> converted = new ArrayList<>(elements.size());
        boolean changed = false;
        for (Object element : elements) {
          Object aligned = alignmentIntervalText(element, elementType, childIntervalElements);
          changed |= aligned != element;
          converted.add(aligned);
        }
        return changed ? converted : raw;
      }
    }
    return raw;
  }

  /**
   * Returns whether a collection element type denotes an interval, directly or
   * inside nested collections, so the alignment only copies and converts
   * collections that can hold interval elements.
   *
   * @param elementType
   *          the element type of a collection column
   * @return true if the element type is an interval or a nested collection of
   *         intervals
   */
  private static boolean hasIntervalElements(Schema elementType) {
    Schema effective = JdbcTypeMapper.nonNullSchema(elementType);
    if (IntervalType.matches(effective)) {
      return true;
    }
    Schema nested = arrayElementType(effective);
    return nested != null && hasIntervalElements(nested);
  }

  /**
   * Classifies a recursive value that cannot be cast to its anchor column. The
   * combination is one the 6.13 SR 6 table allows, because
   * {@link #checkForbiddenCasts} rejects the not-valid combinations before
   * attempting the cast. A failure with a classified data exception keeps it.
   * Character text cast to a numeric target is 22018 (6.13 GR 8 b i, 9 b i) and
   * to a datetime target 22007 (6.13 GR 13 a ii, 15 a iii); the stateless failure
   * of Date.valueOf rejecting DATE text is therefore 22007. GR 5 b casts each
   * element of a collection, so the same classification applies to the character
   * elements of a collection value. Character text cast to an interval target
   * goes through the interval literal rules of GR 19 b in the alignment
   * conversion itself, and text they cannot apply to is 22006, the invalid
   * interval format data exception (GR 19 b ii). Any other failure of an allowed
   * cast reports the feature not supported 0A000 instead of an unclassified
   * failure, because the alignment cannot perform the full 6.13 cast rules yet,
   * such as the GR 13 c truncation of TIMESTAMP to DATE or the GR 19 a interval
   * formed from a single-field number; #797 tracks performing them.
   *
   * @param field
   *          the anchor column receiving the value
   * @param raw
   *          the recursive term value
   * @param targetSchema
   *          the anchor column schema
   * @param classified
   *          the classified data exception of the failure, or null without one
   * @param failure
   *          the exception the conversion attempt raised
   * @return the failure to report
   */
  private static SQLException alignmentFailure(Field field, Object raw, Schema targetSchema, SQLException classified,
      Exception failure) {
    if (classified != null) {
      return classified;
    }
    String message = alignmentMessage(field, raw);
    String state = characterTextState(raw, targetSchema);
    if (state == null) {
      state = characterElementState(raw, targetSchema);
    }
    if (state != null) {
      return new SQLException(message, state, failure);
    }
    return new SQLException(message, "0A000", failure);
  }

  /**
   * Returns the data exception character text cast to the target raises, or null
   * without such a cast: 22018 for a numeric target (6.13 GR 8 b i, 9 b i), 22007
   * for a datetime target (6.13 GR 13 a ii, 15 a iii), and 22006 for an interval
   * target (6.13 GR 19 b ii). The alignment parses character text for an interval
   * target with the GR 19 b literal rules and stores the interval valid text
   * denotes, so reaching this classification for an interval target means the
   * text cannot form an interval.
   *
   * @param value
   *          the value the conversion attempted to cast
   * @param targetSchema
   *          the schema of the cast target
   * @return the SQLState of the character text failure, or null
   */
  private static String characterTextState(Object value, Schema targetSchema) {
    if (value instanceof CharSequence) {
      if (IntervalType.matches(targetSchema)) {
        return "22006";
      }
      int target = JdbcTypeMapper.mapSchemaToJdbcType(targetSchema);
      if (isDatetimeTarget(target)) {
        return "22007";
      }
      if (isNumericTarget(target)) {
        return "22018";
      }
    }
    return null;
  }

  /**
   * Returns the character text failure state of a collection value, or null
   * without one: 6.13 GR 5 b casts each element to the element type, so the first
   * character element classified against the anchor's element type carries the
   * failure. An element that is itself a collection is classified recursively
   * against the anchor's element type, the way {@link #isForbiddenCast} applies
   * the M condition of the SR 6 CT row by declared element type, so GR 5 b holds
   * at every level.
   *
   * @param raw
   *          the collection value the conversion attempted to cast
   * @param targetSchema
   *          the schema of the cast target
   * @return the SQLState of the element failure, or null
   */
  private static String characterElementState(Object raw, Schema targetSchema) {
    if (raw instanceof Object[] || raw instanceof List<?>) {
      Schema elementType = arrayElementType(targetSchema);
      if (elementType != null) {
        List<?> elements = raw instanceof Object[] array ? Arrays.asList(array) : (List<?>) raw;
        for (Object element : elements) {
          String state = characterTextState(element, elementType);
          if (state == null) {
            state = characterElementState(element, elementType);
          }
          if (state != null) {
            return state;
          }
        }
      }
    }
    return null;
  }

  /**
   * Returns the element schema of an array schema.
   *
   * @param schema
   *          the schema to inspect
   * @return the element schema, or null if the schema is not an array
   */
  private static Schema arrayElementType(Schema schema) {
    Schema base = JdbcTypeMapper.nonNullSchema(schema);
    return base != null && base.getType() == Schema.Type.ARRAY ? base.getElementType() : null;
  }

  /**
   * Tests whether the 6.13 SR 6 combination table marks the cast from the source
   * column's declared SQL type to the anchor column's declared type as not valid.
   * The categories follow the table's rows: Boolean (BO), approximate numeric
   * (AN), exact numeric (EN), character (C), date (D), time (T), timestamp (TS),
   * interval (YM, DT), binary (B), collection (CT) and row (RW). A collection
   * carries the M condition of the CT row: 6.13 SR 13 requires the element-wise
   * cast specification to be valid, so declared element schemas are classified
   * recursively at every nesting level. An interval carries the YM or DT row:
   * only a same-family interval target, a character target, or an exact numeric
   * target for a single-field interval (6.13 SR 8) is valid; other targets are
   * not valid. An exact numeric to interval cast carries SR 7's single-field
   * condition on the target.
   *
   * @param sourceSchema
   *          the recursive term column schema, possibly nullable
   * @param targetSchema
   *          the anchor column schema, possibly nullable
   * @return whether the SR 6 table marks the combination not valid
   */
  private static boolean isForbiddenCast(Schema sourceSchema, Schema targetSchema) {
    Schema sourceBase = JdbcTypeMapper.nonNullSchema(sourceSchema);
    int target = JdbcTypeMapper.mapSchemaToJdbcType(targetSchema);
    if (sourceBase == null || sourceBase.getType() == Schema.Type.NULL || target == Types.NULL) {
      return false;
    }
    int source = JdbcTypeMapper.mapSchemaToJdbcType(sourceSchema);
    if (IntervalType.matches(sourceSchema)) {
      // YM and DT rows: same-family interval target (Y), character target (Y),
      // or single-field exact numeric target (M subject to SR 8); AN and all
      // other categories are N.
      IntervalQualifier qualifier = IntervalType.qualifier(sourceSchema);
      if (IntervalType.matches(targetSchema)) {
        return !qualifier.compatibleWith(IntervalType.qualifier(targetSchema));
      }
      boolean exactTarget = isNumericTarget(target) && target != Types.REAL && target != Types.FLOAT
          && target != Types.DOUBLE;
      return !isCharacterType(target) && !(exactTarget && qualifier.isSingleField());
    }
    boolean numeric = isNumericTarget(target);
    boolean character = isCharacterType(target);
    boolean binary = JdbcTypeMapper.isBinaryType(target) || target == Types.LONGVARBINARY;
    boolean collection = target == Types.ARRAY;
    boolean row = target == Types.STRUCT;
    boolean booleanTarget = target == Types.BOOLEAN || target == Types.BIT;
    boolean dateTarget = target == Types.DATE;
    boolean timeTarget = target == Types.TIME || target == Types.TIME_WITH_TIMEZONE;
    boolean timestampTarget = target == Types.TIMESTAMP || target == Types.TIMESTAMP_WITH_TIMEZONE;
    if (isNumericTarget(source)) {
      // AN row: valid only for numeric and character targets. EN row: valid for
      // numeric and character targets, or an interval target subject to SR 7.
      if (source != Types.REAL && source != Types.FLOAT && source != Types.DOUBLE
          && IntervalType.matches(targetSchema)) {
        return !IntervalType.qualifier(targetSchema).isSingleField();
      }
      return !numeric && !character;
    }
    if (isCharacterType(source)) {
      // C row: every scalar target is valid; binary, collection and row are not.
      return binary || collection || row;
    }
    if (source == Types.DATE) {
      // D row: valid only for character, date and timestamp targets.
      return !character && !dateTarget && !timestampTarget;
    }
    if (source == Types.TIME || source == Types.TIME_WITH_TIMEZONE) {
      // T row: valid only for character, time and timestamp targets.
      return !character && !timeTarget && !timestampTarget;
    }
    if (source == Types.TIMESTAMP || source == Types.TIMESTAMP_WITH_TIMEZONE) {
      // TS row: valid only for character, date, time and timestamp targets.
      return !character && !dateTarget && !timeTarget && !timestampTarget;
    }
    if (source == Types.BOOLEAN || source == Types.BIT) {
      // BO row: valid only for character and boolean targets.
      return !character && !booleanTarget;
    }
    if (JdbcTypeMapper.isBinaryType(source) || source == Types.LONGVARBINARY) {
      // B row: valid only for binary targets.
      return !binary;
    }
    if (source == Types.ARRAY) {
      // CT row: valid only for collection targets, subject to SR 13.
      if (!collection) {
        return true;
      }
      Schema sourceElement = arrayElementType(sourceSchema);
      Schema targetElement = arrayElementType(targetSchema);
      return sourceElement != null && targetElement != null && isForbiddenCast(sourceElement, targetElement);
    }
    if (source == Types.STRUCT) {
      // RW row: valid only for row targets.
      return !row;
    }
    return false;
  }

  /**
   * Tests whether a JDBC type constant is a character type, using the same set
   * for the source and target side of the 6.13 SR 6 check.
   *
   * @param jdbcType
   *          the JDBC type constant
   * @return whether the type is CHAR, VARCHAR, NCHAR, NVARCHAR, LONGVARCHAR or
   *         LONGNVARCHAR
   */
  private static boolean isCharacterType(int jdbcType) {
    return JdbcTypeMapper.isCharacterType(jdbcType) || jdbcType == Types.LONGVARCHAR || jdbcType == Types.LONGNVARCHAR;
  }

  /**
   * Tests whether a JDBC type constant is an exact or approximate numeric type.
   *
   * @param jdbcType
   *          the JDBC type constant
   * @return whether the type is numeric
   */
  private static boolean isNumericTarget(int jdbcType) {
    return switch (jdbcType) {
      case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.NUMERIC, Types.DECIMAL, Types.REAL,
          Types.FLOAT, Types.DOUBLE ->
        true;
      default -> false;
    };
  }

  /**
   * Tests whether a JDBC type constant is a datetime type.
   *
   * @param jdbcType
   *          the JDBC type constant
   * @return whether the type is DATE, TIME or TIMESTAMP
   */
  private static boolean isDatetimeTarget(int jdbcType) {
    return switch (jdbcType) {
      case Types.DATE, Types.TIME, Types.TIME_WITH_TIMEZONE, Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE -> true;
      default -> false;
    };
  }

  /**
   * Builds the alignment failure message for a recursive value that cannot be
   * cast to its anchor column.
   *
   * @param field
   *          the anchor column receiving the value
   * @param raw
   *          the recursive term value
   * @return the diagnostic message
   */
  private static String alignmentMessage(Field field, Object raw) {
    return "Recursive CTE column '" + field.name() + "' value '" + SqlExceptions.diagnosticValue(raw)
        + "' cannot be cast to the anchor column type";
  }

  /**
   * Builds a schema with physical field names that resolve SQL references by
   * their alias, so projection and predicate pushdown map alias names back to the
   * stored columns.
   *
   * @param physical
   *          original table schema
   * @param renamed
   *          schema exposing the same columns positionally under their aliases
   * @return pushdown schema with physical names and alias lookup keys
   */
  private static Schema aliasedPushdownSchema(Schema physical, Schema renamed) {
    List<Field> physicalFields = physical.getFields();
    List<Field> renamedFields = renamed.getFields();
    Schema record = Schema.createRecord(physical.getName(), physical.getDoc(), physical.getNamespace(),
        physical.isError());
    physical.getObjectProps().forEach(record::addProp);
    List<Field> fields = new ArrayList<>(physicalFields.size());
    for (int i = 0; i < physicalFields.size(); i++) {
      Field source = physicalFields.get(i);
      Field renamedField = renamedFields.get(i);
      Field field = new Field(source.name(), source.schema(), source.doc(), source.defaultVal());
      source.getObjectProps().forEach(field::addProp);
      field.addProp(MaterializedNames.SQL_LABEL, renamedField.getProp(MaterializedNames.SQL_LABEL));
      field.addProp(MaterializedNames.LOOKUP_KEY, renamedField.getProp(MaterializedNames.LOOKUP_KEY));
      fields.add(field);
    }
    record.setFields(fields);
    return record;
  }

  /**
   * Maps renamed column names back to the physical column names by position.
   *
   * @param physical
   *          original table schema
   * @param renamed
   *          positionally equivalent schema under alias names
   * @return renamed field name mapped to physical field name
   */
  private static Map<String, String> physicalColumnNames(Schema physical, Schema renamed) {
    List<Field> physicalFields = physical.getFields();
    List<Field> renamedFields = renamed.getFields();
    Map<String, String> names = new LinkedHashMap<>();
    for (int i = 0; i < physicalFields.size(); i++) {
      names.put(renamedFields.get(i).name(), physicalFields.get(i).name());
    }
    return Map.copyOf(names);
  }

  /**
   * Applies a table-reference column alias list to a materialized table by
   * position.
   *
   * @param result
   *          original table data
   * @param reference
   *          consuming table reference
   * @return data exposing only the renamed SQL columns
   * @throws SQLException
   *           if the alias count differs from the column count
   */
  private CteResult applyColumnAliases(CteResult result, SqlParser.TableReference reference) throws SQLException {
    List<String> aliases = reference.columnAliases();
    if (aliases.isEmpty()) {
      return result;
    }
    CteResult cached = result.aliasedResults.get(aliases);
    if (cached != null) {
      return cached;
    }
    List<Field> originalFields = result.schema().getFields().stream().filter(MaterializedNames::isVisible).toList();
    if (aliases.size() != originalFields.size()) {
      throw SqlExceptions.syntaxFailure("Table alias declares " + aliases.size() + " columns but table '"
          + reference.tableName() + "' has " + originalFields.size() + " columns");
    }
    Set<String> used = new LinkedHashSet<>();
    List<Field> fields = new ArrayList<>();
    for (int i = 0; i < aliases.size(); i++) {
      Field original = originalFields.get(i);
      String alias = aliases.get(i);
      Field field = new Field(MaterializedNames.allocate(alias, used), original.schema(), original.doc(),
          original.defaultVal());
      original.getObjectProps().forEach((key, value) -> {
        if (!MaterializedNames.SQL_LABEL.equals(key) && !MaterializedNames.LOOKUP_KEY.equals(key)) {
          field.addProp(key, value);
        }
      });
      field.addProp(MaterializedNames.SQL_LABEL, alias);
      field.addProp(MaterializedNames.LOOKUP_KEY, Identifier.lookupKey(alias));
      fields.add(field);
    }
    Schema schema = Schema.createRecord(result.schema().getName(), null, null, false);
    schema.setFields(fields);
    List<GenericRecord> rows = new ArrayList<>();
    for (GenericRecord original : result.rows()) {
      GenericRecord row = new GenericData.Record(schema);
      for (int i = 0; i < fields.size(); i++) {
        row.put(i, original.get(originalFields.get(i).name()));
      }
      rows.add(row);
    }
    CteResult renamed = new CteResult(schema, rows);
    result.aliasedResults.put(List.copyOf(aliases), renamed);
    return renamed;
  }

  private String buildJoinTableName() {
    if (tableReferences == null || tableReferences.isEmpty()) {
      return "join";
    }
    List<String> names = new ArrayList<>();
    for (SqlParser.TableReference ref : tableReferences) {
      String candidate = ref.tableAlias();
      if (candidate == null || candidate.isBlank()) {
        candidate = ref.tableName();
      }
      if (candidate != null && !candidate.isBlank() && !names.contains(candidate)) {
        names.add(candidate);
      }
    }
    if (names.isEmpty()) {
      return "join";
    }
    return String.join("_", names);
  }

  private void configureProjectionPushdown(SqlParser.Select select, Schema schema,
      AggregateFunctions.AggregatePlan aggregatePlan, Configuration configuration, Map<Identifier, CteResult> ctes)
      throws SQLException {
    if (schema == null || configuration == null || select == null) {
      return;
    }

    final Set<String> requiredColumns = validateSelectColumns(select, schema, aggregatePlan, ctes, configuration);

    if (select.hasMultipleTables()) {
      return;
    }
    List<SqlParser.TableReference> refs = select.tableReferences();
    if (refs != null) {
      boolean hasDerivedTable = refs.stream().anyMatch(ref -> ref != null && ref.isDerivedTable());
      if (hasDerivedTable) {
        return;
      }
    }

    Set<String> selectColumns = ProjectionFields.fromSelect(select);
    boolean selectAll = selectColumns == null && aggregatePlan == null;
    if (selectAll) {
      return;
    }

    if (stmt.getConn().isProjectionPushdown() && !requiredColumns.isEmpty()) {
      Map<String, String> sourceIndex = MaterializedNames.lookupIndex(schema);
      Set<String> physicalColumns = requiredColumns.stream()
          .map(column -> ColumnMappingUtil.canonicalOrderColumn(column, null, Map.of(), sourceIndex))
          .collect(Collectors.toSet());
      Schema avroProjection = AvroProjections.project(schema, physicalColumns);
      AvroReadSupport.setRequestedProjection(configuration, avroProjection);
      AvroReadSupport.setAvroReadSchema(configuration, avroProjection);
    }
  }

  /**
   * Validates references against the visible input schema independently of
   * pushdown, and enforces the DISTINCT ORDER BY select-list rule of 7.13 SR 28.
   *
   * @param select
   *          query being planned
   * @param schema
   *          input schema
   * @param aggregatePlan
   *          aggregate expressions, or null
   * @param ctes
   *          available common table expressions
   * @param configuration
   *          physical schema resolution configuration, or null
   * @return required input columns
   * @throws SQLException
   *           if a referenced column is missing or a DISTINCT sort key falls
   *           outside the select list
   */
  private Set<String> validateSelectColumns(SqlParser.Select select, Schema schema,
      AggregateFunctions.AggregatePlan aggregatePlan, Map<Identifier, CteResult> ctes, Configuration configuration)
      throws SQLException {
    validateAmbiguousColumns(select, schema, Map.of());
    ColumnRequirement requirement = requiredColumns(select, aggregatePlan, MaterializedNames.visibleColumns(schema));
    SubqueryExecutor executor = new SubqueryExecutor(stmt.getConn(), null,
        table -> subqueryTableColumns(table, ctes, configuration));
    collectSubqueryDependencies(select, schema, requirement.required(), executor);
    SqlParser.TableReference baseRef = select.tableReferences().isEmpty() ? null : select.tableReferences().getFirst();
    validateRequiredColumns(schema, requirement.required(), referenceName(baseRef), select.labels(),
        select.columnNames(), requirement.referenced());
    SqlParser.validateDistinctSortKeys(select, schema, null, executor::scopeColumns);
    return requirement.required();
  }

  /**
   * Checks actual references before execution, even when no rows survive.
   * Projection labels that are not referenced by ORDER BY need no binding.
   *
   * @param select
   *          the parsed query
   * @param schema
   *          the visible input schema
   * @param qualifiers
   *          qualified input name mappings
   * @throws IllegalArgumentException
   *           if a referenced input column is ambiguous
   */
  private void validateAmbiguousColumns(SqlParser.Select select, Schema schema,
      Map<String, Map<String, String>> qualifiers) {
    Map<String, String> index = MaterializedNames.lookupIndex(schema);
    Map<String, Map<String, String>> qualified = ColumnMappingUtil.normaliseQualifierMapping(qualifiers);
    Predicate<String> schemaColumns = MaterializedNames.lookupKeys(index.keySet());
    List<Expression> expressions = new ArrayList<>(select.expressions());
    expressions.add(select.where());
    expressions.addAll(select.groupByExpressions());
    for (Expression expression : expressions) {
      for (Column column : ColumnsUsed.referencesInScope(expression, schemaColumns)) {
        String qualifier = column.getTable() == null ? null : column.getTable().getName();
        validateAmbiguousColumn(column.getColumnName(), qualifier, index, qualified);
      }
    }
    List<SqlParser.OrderKey> orders = new ArrayList<>(select.orderBy());
    orders.addAll(select.preOrderBy());
    for (SqlParser.OrderKey order : orders) {
      if (order.expression() != null) {
        for (Column column : ColumnsUsed.referencesInScope(order.expression(), schemaColumns)) {
          String qualifier = column.getTable() == null ? null : column.getTable().getName();
          validateAmbiguousColumn(column.getColumnName(), qualifier, index, qualified);
        }
      } else if (!isOrdinalReference(order.column())) {
        validateAmbiguousColumn(order.column(), order.qualifier(), index, qualified);
      }
    }
  }

  /**
   * Rejects an ambiguity marker in the reference's visible input scope.
   *
   * @param column
   *          the SQL column identifier
   * @param qualifier
   *          an optional table qualifier
   * @param index
   *          unqualified input names
   * @param qualified
   *          qualified input names
   * @throws IllegalArgumentException
   *           if the visible name maps to multiple input columns
   */
  private static void validateAmbiguousColumn(String column, String qualifier, Map<String, String> index,
      Map<String, Map<String, String>> qualified) {
    Map<String, String> names = qualifier == null || qualifier.isBlank() || qualified.isEmpty()
        ? index
        : ColumnMappingUtil.qualifierColumns(qualified, qualifier);
    String canonical = ColumnMappingUtil.equivalentColumn(names, Identifier.lookupKey(column));
    if ("".equals(canonical)) {
      throw SqlExceptions.ambiguousColumn(qualifier == null ? column : qualifier + "." + column);
    }
  }

  /**
   * Retains unqualified outer dependencies before projecting the physical input.
   *
   * @param select
   *          outer query plan
   * @param schema
   *          full outer schema
   * @param required
   *          required-column accumulator
   * @param resolver
   *          scope-aware subquery schema resolver
   */
  private void collectSubqueryDependencies(SqlParser.Select select, Schema schema, Set<String> required,
      SubqueryExecutor resolver) {
    Set<String> candidates = schema.getFields().stream().map(Schema.Field::name).collect(Collectors.toSet());
    var baseRef = select.tableReferences().isEmpty() ? null : select.tableReferences().getFirst();
    List<String> qualifiers = qualifierList(baseRef, false);
    final var visitor = new JSqlParserSupport.NamedArgumentVisitor() {
      @Override
      public <S> Void visit(net.sf.jsqlparser.expression.AnyComparisonExpression any, S context) {
        return visit(any.getSelect(), context);
      }

      @Override
      public <S> Void visit(Select nested, S context) {
        addColumns(required, resolver.rewrite(nested, qualifiers, candidates, Map.of(), (qualifier, column) -> null)
            .correlatedColumns());
        return null;
      }

      @Override
      public <S> Void visit(ParenthesedSelect nested, S context) {
        return visit((Select) nested, context);
      }
    };
    List<Expression> expressions = new ArrayList<>(select.expressions());
    expressions.add(select.where());
    expressions.add(select.having());
    select.orderBy().forEach(key -> expressions.add(key.expression()));
    for (Expression expression : expressions) {
      if (expression != null) {
        expression.accept(visitor, null);
      }
    }
  }

  /**
   * Validates scalar subquery degrees before pushdown, empty grouping, or an
   * empty projection can prevent runtime evaluation. Row-value IN evaluation is
   * tracked in issue 388 and is deliberately excluded from this scalar
   * validation.
   *
   * @param select
   *          query being planned
   * @param ctes
   *          materialized CTE schemas visible to the query
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for a multi-column scalar subquery
   */
  private void validateSubqueryDegrees(SqlParser.Select select, Map<Identifier, CteResult> ctes) {
    SubqueryDegreeValidation.validate(select, table -> subqueryTableColumns(table, ctes, null));
  }

  /**
   * Validates set operation operand degrees against input schemas before CTE
   * materialization, reusing one Hadoop configuration across schema lookups.
   * Local CTEs are resolved statically from their declarations, so only physical
   * tables and already materialized enclosing CTEs reach the source resolver.
   *
   * @param statement
   *          normalized parser syntax tree, or null when unavailable
   * @param ctes
   *          already materialized enclosing CTE results
   */
  private void validateSetOperationDegrees(Select statement, Map<Identifier, CteResult> ctes) {
    if (statement == null) {
      return;
    }
    Configuration lookupConf = HadoopConfigurations.create();
    SubqueryDegreeValidation.validateSetOperations(statement, table -> subqueryTableColumns(table, ctes, lookupConf));
  }

  private record ColumnRequirement(Set<String> required, Set<String> referenced) {
  }

  private ColumnRequirement requiredColumns(SqlParser.Select select, AggregateFunctions.AggregatePlan aggregatePlan,
      Predicate<String> schemaColumns) {
    if (select == null) {
      return new ColumnRequirement(Set.of(), Set.of());
    }
    Set<String> needed = new LinkedHashSet<>();
    Set<String> referenced = new LinkedHashSet<>();
    if (!select.innerDistinctColumns().isEmpty()) {
      for (String column : select.innerDistinctColumns()) {
        if (!isOrdinalReference(column)) {
          addColumn(needed, column);
          addColumn(referenced, column);
        }
      }
    }
    Set<String> whereColumns = ColumnsUsed.inWhere(select.where(), schemaColumns);
    addColumns(needed, whereColumns);
    addColumns(referenced, whereColumns);
    SqlParser.TableReference baseRef = select.tableReferences() == null || select.tableReferences().isEmpty()
        ? null
        : select.tableReferences().getFirst();
    List<String> qualifiers = qualifierList(baseRef, false);
    List<String> primaryQualifier = qualifierList(baseRef, true);
    collectColumnReferencesFromList(select.expressions(), qualifiers, primaryQualifier, needed, referenced,
        schemaColumns);
    collectColumnReferencesFromExpression(select.where(), qualifiers, primaryQualifier, needed, referenced,
        schemaColumns);
    collectColumnReferencesFromExpression(select.having(), qualifiers, primaryQualifier, needed, null, schemaColumns);
    for (SqlParser.OrderKey key : select.orderBy()) {
      if (key.expression() != null) {
        addColumns(needed, ColumnsUsed.inWhere(key.expression(), schemaColumns));
        collectColumnReferencesFromExpression(key.expression(), qualifiers, primaryQualifier, needed, referenced,
            schemaColumns);
      } else if (!isOrdinalReference(key.column()) && !isGroupingFunctionReference(key.column())) {
        addColumn(needed, key.column());
      }
    }
    for (SqlParser.OrderKey key : select.preOrderBy()) {
      if (key.expression() != null) {
        addColumns(needed, ColumnsUsed.inWhere(key.expression(), schemaColumns));
        collectColumnReferencesFromExpression(key.expression(), qualifiers, primaryQualifier, needed, referenced,
            schemaColumns);
      } else if (!isOrdinalReference(key.column()) && !isGroupingFunctionReference(key.column())) {
        addColumn(needed, key.column());
      }
    }
    WindowPlan windowPlan = WindowFunctions.planSelect(select);
    if (windowPlan != null) {
      for (Expression input : windowPlan.inputExpressions()) {
        collectColumnReferencesFromExpression(input, qualifiers, primaryQualifier, needed, referenced, schemaColumns);
        addColumns(needed, ColumnsUsed.inWhere(input, schemaColumns));
      }
    }
    if (aggregatePlan != null) {
      for (AggregateFunctions.AggregateSpec spec : aggregatePlan.specs()) {
        if (!spec.countStar()) {
          for (Expression arg : spec.arguments()) {
            Set<String> argColumns = ColumnsUsed.inWhere(arg, schemaColumns);
            addColumns(needed, argColumns);
            addColumns(referenced, argColumns);
          }
        }
      }
      for (AggregateFunctions.GroupExpression groupExpr : aggregatePlan.groupExpressions()) {
        Set<String> groupColumns = ColumnsUsed.inWhere(groupExpr.expression(), schemaColumns);
        addColumns(needed, groupColumns);
        addColumns(referenced, groupColumns);
      }
    }
    return new ColumnRequirement(needed, referenced);
  }

  /**
   * Validate that the referenced columns exist in the supplied schema.
   *
   * @param schema
   *          table schema to inspect
   * @param requiredColumns
   *          columns referenced by the query
   * @param tableName
   *          logical table name used for error context
   * @param labels
   *          select-list labels available to alias references
   * @param columnNames
   *          input names corresponding to select-list labels
   * @param referencedColumns
   *          columns requiring input binding rather than alias-only binding
   * @throws SQLException
   *           if any referenced column is missing from the schema
   */
  private void validateRequiredColumns(Schema schema, Set<String> requiredColumns, String tableName,
      List<String> labels, List<String> columnNames, Set<String> referencedColumns) throws SQLException {
    if (schema == null || requiredColumns == null || requiredColumns.isEmpty()) {
      return;
    }
    Set<String> available = new LinkedHashSet<>();
    for (Schema.Field field : schema.getFields()) {
      available.add(MaterializedNames.lookupKey(field));
    }
    Set<String> normalizedLabels = new LinkedHashSet<>();
    Set<String> mappedAliases = new LinkedHashSet<>();
    if (labels != null) {
      int index = 0;
      for (String label : labels) {
        String normalized = normalizeColumnKey(label);
        if (normalized != null) {
          normalizedLabels.add(normalized);
        }
        String columnName = columnNames == null || index >= columnNames.size() ? null : columnNames.get(index);
        if (normalized != null && columnName != null) {
          String normalizedColumn = normalizeColumnKey(columnName);
          if (normalizedColumn != null && !normalized.equals(normalizedColumn)) {
            mappedAliases.add(normalized);
          }
        }
        index++;
      }
    }
    Set<String> normalizedReferences = new LinkedHashSet<>();
    if (referencedColumns != null) {
      for (String column : referencedColumns) {
        String normalized = normalizeColumnKey(column);
        if (normalized != null) {
          normalizedReferences.add(normalized);
        }
      }
    }
    Set<String> missing = new LinkedHashSet<>();
    for (String column : requiredColumns) {
      String normalized = normalizeColumnKey(column);
      if (normalized == null) {
        continue;
      }
      boolean present = containsColumn(available, normalized);
      boolean labelMatch = containsColumn(normalizedLabels, normalized);
      boolean missingReference = !normalizedReferences.contains(normalized);
      boolean aliasOnly = labelMatch && (missingReference || containsColumn(mappedAliases, normalized));
      if (!present && !aliasOnly) {
        missing.add(column);
      }
    }
    if (!missing.isEmpty()) {
      String qualifier = tableName == null ? "" : " for table '" + tableName + "'";
      throw SqlExceptions.syntaxFailure("Missing columns" + qualifier + ": " + String.join(", ", missing));
    }
  }

  /**
   * Matches a normalized reference against a key set using the quoting-equivalent
   * fallback.
   *
   * @param available
   *          visible SQL lookup keys
   * @param normalized
   *          normalized reference key
   * @return whether the name exists in the visible input
   */
  private static boolean containsColumn(Set<String> available, String normalized) {
    return normalized == null || ColumnMappingUtil.containsEquivalentKey(available, normalized);
  }

  private static void addColumns(Set<String> target, Set<String> source) {
    if (target == null || source == null || source.isEmpty()) {
      return;
    }
    for (String column : source) {
      addColumn(target, column);
    }
  }

  private static void addColumn(Set<String> target, String column) {
    if (column != null) {
      target.add(column);
    }
  }

  private boolean isOrdinalReference(String column) {
    if (column == null) {
      return false;
    }
    String trimmed = column.trim();
    if (trimmed.isEmpty()) {
      return false;
    }
    for (int i = 0; i < trimmed.length(); i++) {
      if (!Character.isDigit(trimmed.charAt(i))) {
        return false;
      }
    }
    return true;
  }

  private boolean isGroupingFunctionReference(String column) {
    if (column == null) {
      return false;
    }
    return column.trim().toUpperCase(Locale.ROOT).startsWith("GROUPING(");
  }

  @Override
  public Connection getConnection() throws SQLException {
    return stmt.getConnection();
  }

  private Map<Integer, Object> snapshotParameters() {
    return new LinkedHashMap<>(parameterValues);
  }

  /**
   * Validates that the bound parameters cover every marker of the statement and
   * that no bound index is above the marker count.
   *
   * <p>
   * The SQL states map the embedded-SQL dynamic-parameter rules to JDBC, which
   * has no USING clause: a statement with markers and no bound value at all
   * behaves like an execute statement without a parameter using clause and raises
   * 07004, using clause required for dynamic parameters (ISO/IEC 9075-2 20.12 GR
   * 5); bound values that do not cover every marker behave like a using clause
   * whose count does not match and raise 07001, using clause does not match
   * dynamic parameter specifications (20.10 GR 4); a bound index above the marker
   * count plays the role of an invalid descriptor item number and raises 07009,
   * invalid descriptor index (20.4 GR 2, 20.5 GR 2). The check runs on every
   * execution, so a statement without markers rejects any bound index as out of
   * range as well; indexes below 1 never reach this method because the setters
   * drop them silently, and #741 tracks adding the set-time check.
   *
   * @param parameters
   *          the bound parameter values, keyed by marker position
   * @throws SQLException
   *           if a marker has no bound value or a bound index is above the marker
   *           count
   */
  private void validateParameterBindings(Map<Integer, Object> parameters) throws SQLException {
    String missingSqlState = parameters.isEmpty() ? "07004" : "07001";
    for (int i = 1; i <= parameterCount; i++) {
      if (!parameters.containsKey(i)) {
        throw new SQLException("Parameter " + i + " is not set", missingSqlState);
      }
    }
    for (Integer index : parameters.keySet()) {
      if (index > parameterCount) {
        throw new SQLException("Parameter index " + index + " is out of range", "07009");
      }
    }
  }

  /**
   * Rebuilds materialized inputs and binds parameters for the current execution.
   *
   * <p>
   * This method performs the second phase of the two-phase prepared statement
   * execution:
   *
   * </p>
   * <ol>
   * <li>Bind all parameters to their values, rendering them as safe SQL
   * literals</li>
   * <li>Create a new statement with the bound SQL for full query planning</li>
   * <li>Execute the re-planned query, enabling optimizations like predicate
   * pushdown</li>
   * </ol>
   *
   * <p>
   * Re-planning at execution time is necessary because Parquet filter predicates
   * require actual values (not placeholders) to construct efficient column-level
   * filters. This approach ensures that WHERE conditions with parameters like
   * {@code WHERE age > ?} can be pushed down to Parquet's storage layer,
   * dramatically reducing I/O for filtered queries. Materialized inputs are also
   * rebuilt so datetime values use the current execution snapshot.
   * </p>
   *
   * @return the result set from executing the query with bound parameters
   * @throws SQLException
   *           if parameter binding fails or query execution fails
   */
  private JParqResultSet executeReplannedQuery() throws SQLException {
    String boundSql = bindParameters();
    JParqResultSet currentResultSet = stmt.getCurrentRs();
    if (currentResultSet != null) {
      currentResultSet.close();
      stmt.setCurrentRs(null);
    }
    if (boundStatement != null) {
      boundStatement.close();
      boundStatement = null;
    }
    boundStatement = new JParqPreparedStatement(stmt, boundSql, inheritedCteContext, false, null, nested, true);
    boundStatement.inheritedCancellation = inheritedCancellation;
    JParqResultSet resultSet = boundStatement.executeQuery();
    boundStatementStale = false;
    return resultSet;
  }

  /**
   * Get the Parquet pushdown plan associated with this prepared statement.
   *
   * <p>
   * For parameterized statements, execution may create a bound child statement
   * with a more specific plan after parameters are rendered to SQL literals. In
   * that case the bound statement's pushdown info is returned. Filter flags
   * report configuration; pruning also depends on predicate support and file
   * metadata.
   * </p>
   *
   * @return immutable pushdown information for this statement
   */
  public PushdownInfo getPushdownInfo() {
    return boundStatement == null || boundStatementStale ? pushdownInfo : boundStatement.pushdownInfo;
  }

  /**
   * Configure Parquet reader pruning features that apply when a filter predicate
   * is attached.
   *
   * @param configuration
   *          the Hadoop configuration to update
   */
  public static void configureParquetFiltering(Configuration configuration) {
    configuration.setBoolean(ParquetInputFormat.STATS_FILTERING_ENABLED, true);
    configuration.setBoolean(ParquetInputFormat.COLUMN_INDEX_FILTERING_ENABLED, true);
    configuration.setBoolean(ParquetInputFormat.DICTIONARY_FILTERING_ENABLED, true);
    configuration.setBoolean(ParquetInputFormat.BLOOM_FILTERING_ENABLED, true);
  }

  /**
   * Build pushdown information for the prepared statement.
   *
   * @param planningDeferred
   *          whether pushdown planning is deferred until execution
   * @param setOperation
   *          whether the statement is a set operation
   * @param join
   *          whether the statement is a join query
   * @param cteResult
   *          the base CTE result when the query is served from memory
   * @param configuration
   *          the Parquet reader configuration, if applicable
   * @param select
   *          the parsed select statement, if applicable
   * @param predicate
   *          the optional Parquet predicate
   * @param residual
   *          the residual expression evaluated in Java
   * @return immutable pushdown information
   */
  private PushdownInfo determinePushdownInfo(boolean planningDeferred, boolean setOperation, boolean join,
      CteResult cteResult, Configuration configuration, SqlParser.Select select, Optional<FilterPredicate> predicate,
      Expression residual) {
    if (!stmt.getConn().isPredicatePushdown()) {
      return new PushdownInfo(false, residual != null, false, false, false, false,
          "Predicate pushdown disabled by connection property.", null, residual == null ? null : residual.toString());
    }
    if (planningDeferred) {
      return new PushdownInfo(false, false, false, false, false, false,
          "Pushdown planning is deferred until executeQuery() supplies execution values.", null, null);
    }
    if (setOperation) {
      return new PushdownInfo(false, false, false, false, false, false,
          "Set operations are executed without Parquet predicate pushdown.", null, null);
    }
    boolean statsEnabled = isFilterEnabled(configuration, ParquetInputFormat.STATS_FILTERING_ENABLED);
    boolean columnIndexEnabled = isFilterEnabled(configuration, ParquetInputFormat.COLUMN_INDEX_FILTERING_ENABLED);
    boolean dictionaryEnabled = isFilterEnabled(configuration, ParquetInputFormat.DICTIONARY_FILTERING_ENABLED);
    boolean bloomEnabled = isFilterEnabled(configuration, ParquetInputFormat.BLOOM_FILTERING_ENABLED);
    if (join) {
      String message = residual == null
          ? "Join queries have no residual WHERE clause."
          : "Join queries evaluate residual WHERE clauses after row assembly.";
      return new PushdownInfo(!joinPredicates.isEmpty(), residual != null, statsEnabled, columnIndexEnabled,
          dictionaryEnabled, bloomEnabled, message, joinPredicates.isEmpty() ? null : joinPredicates.toString(),
          residual == null ? null : residual.toString());
    }
    if (cteResult != null) {
      return new PushdownInfo(false, residual != null, false, false, false, false,
          residual == null
              ? "In-memory query results do not use Parquet predicate pushdown."
              : "In-memory query results apply residual filtering in Java.",
          null, residual == null ? null : residual.toString());
    }
    Expression where = select == null ? null : select.where();
    if (where == null) {
      return new PushdownInfo(false, false, statsEnabled, columnIndexEnabled, dictionaryEnabled, bloomEnabled,
          "No WHERE clause was provided for Parquet predicate pushdown.", null, null);
    }
    if (select != null && select.tableReferences().stream().anyMatch(reference -> reference.tableSample() != null)) {
      return new PushdownInfo(false, residual != null, statsEnabled, columnIndexEnabled, dictionaryEnabled,
          bloomEnabled, "Predicate pushdown disabled for TABLESAMPLE; sampling precedes WHERE.", null,
          residual == null ? null : residual.toString());
    }
    if (predicate.isPresent()) {
      return new PushdownInfo(true, residual != null, statsEnabled, columnIndexEnabled, dictionaryEnabled, bloomEnabled,
          residual == null
              ? "Parquet predicate attached; pruning depends on predicate support and file metadata."
              : "Parquet predicate attached; residual filtering still runs in Java.",
          predicate.get().toString(), residual == null ? null : residual.toString());
    }
    return new PushdownInfo(false, residual != null, statsEnabled, columnIndexEnabled, dictionaryEnabled, bloomEnabled,
        "WHERE clause is not fully pushdownable; applying residual filtering in Java.", null,
        residual == null ? null : residual.toString());
  }

  /**
   * Check whether a Parquet filtering option is enabled.
   *
   * @param configuration
   *          the configuration to inspect
   * @param key
   *          the configuration key
   * @return {@code true} when the key is enabled
   */
  private static boolean isFilterEnabled(Configuration configuration, String key) {
    return configuration != null && configuration.getBoolean(key, false);
  }

  /**
   * Emit a debug summary of the prepared statement's pushdown plan.
   *
   * @param info
   *          the pushdown information to log
   */
  private void logPushdownInfo(PushdownInfo info) {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Pushdown plan for SQL [{}]: {}", originalSql, info.summary());
    }
  }

  private void restoreParameters(Map<Integer, Object> snapshot) {
    parameterValues.clear();
    if (snapshot != null && !snapshot.isEmpty()) {
      parameterValues.putAll(snapshot);
    }
    boundStatementStale = true;
  }

  private void storeParameter(int parameterIndex, Object value) {
    if (parameterIndex < 1) {
      return;
    }
    parameterValues.put(parameterIndex, value);
    boundStatementStale = true;
  }

  /**
   * Stores a parameter value for every positional index associated with the
   * supplied named parameter.
   *
   * @param parameterName
   *          the name of the parameter to set
   * @param value
   *          the value to associate with the named parameter
   * @throws SQLException
   *           if the parameter name is not present in the prepared SQL
   */
  private void storeNamedParameter(String parameterName, Object value) throws SQLException {
    List<Integer> indexes = indexesForName(parameterName);
    for (Integer index : indexes) {
      storeParameter(index.intValue(), value);
    }
  }

  /**
   * Resolves positional indexes for a named parameter.
   *
   * @param parameterName
   *          the parameter name to resolve
   * @return the positional indexes that reference the parameter
   * @throws SQLException
   *           if the parameter name is null, blank, or not present in the SQL
   */
  private List<Integer> indexesForName(String parameterName) throws SQLException {
    if (parameterName == null || parameterName.isBlank()) {
      throw new SQLException("Parameter name must not be null or blank");
    }
    List<Integer> indexes = namedParameterIndexes.get(parameterName);
    if (indexes == null || indexes.isEmpty()) {
      throw new SQLException("Unknown parameter name: " + parameterName);
    }
    return indexes;
  }

  /**
   * Parses the SQL for positional and named parameters, rewriting any
   * {@code :name} placeholders to JDBC {@code ?} markers. Quoted literals and
   * identifiers are preserved and do not contribute parameters.
   *
   * @param sql
   *          the SQL string to inspect
   * @return a parse result containing the rewritten SQL, the discovered named
   *         parameter indexes, and the total number of parameters
   * @throws SQLSyntaxErrorException
   *           if a quoted literal or identifier is unterminated
   */
  private ParameterParseResult parseParameters(String sql) throws SQLSyntaxErrorException {
    if (sql == null || sql.isEmpty()) {
      return new ParameterParseResult("", Map.of(), 0);
    }
    Map<String, List<Integer>> nameToIndexes = new LinkedHashMap<>();
    StringBuilder rewritten = new StringBuilder(sql.length());
    int count = 0;
    ParseState state = ParseState.NORMAL;
    for (int i = 0; i < sql.length(); i++) {
      char c = sql.charAt(i);
      if (state == ParseState.NORMAL) {
        int end = quotedRegionEnd(sql, i);
        if (end >= 0) {
          rewritten.append(sql, i, end);
          i = end - 1;
          continue;
        }
      }
      boolean consumed = false;
      switch (state) {
        case NORMAL -> {
          if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
            state = ParseState.LINE_COMMENT;
          } else if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*') {
            state = ParseState.BLOCK_COMMENT;
          } else if (c == '?') {
            count++;
          } else if (c == ':' && (i == 0 || sql.charAt(i - 1) != ':') && i + 1 < sql.length()
              && isParameterStart(sql.charAt(i + 1))) {
            int start = i + 1;
            int end = start;
            while (end < sql.length() && isParameterPart(sql.charAt(end))) {
              end++;
            }
            String name = sql.substring(start, end);
            count++;
            nameToIndexes.computeIfAbsent(name, key -> new ArrayList<>()).add(count);
            rewritten.append('?');
            i = end - 1;
            consumed = true;
          }
        }
        case LINE_COMMENT -> {
          if (c == '\n' || c == '\r') {
            state = ParseState.NORMAL;
          }
        }
        case BLOCK_COMMENT -> {
          if (c == '*' && i + 1 < sql.length() && sql.charAt(i + 1) == '/') {
            state = ParseState.NORMAL;
            rewritten.append(c);
            rewritten.append(sql.charAt(i + 1));
            i++;
            consumed = true;
          }
        }
        default -> throw new IllegalStateException("Unexpected SQL parse state: " + state);
      }
      if (!consumed) {
        rewritten.append(c);
      }
    }
    Map<String, List<Integer>> immutableNameIndexes = new LinkedHashMap<>();
    for (Map.Entry<String, List<Integer>> entry : nameToIndexes.entrySet()) {
      immutableNameIndexes.put(entry.getKey(), List.copyOf(entry.getValue()));
    }
    return new ParameterParseResult(rewritten.toString(), Map.copyOf(immutableNameIndexes), count);
  }

  /**
   * Delegates quote recognition to
   * {@link SqlTextScanner#quotedRegionEnd(String, int)}, translating syntax
   * errors to JDBC exceptions.
   *
   * @param sql
   *          the SQL being scanned in normal (unquoted, uncommented) state
   * @param offset
   *          a valid character index in the SQL text
   * @return the exclusive end of the quoted region, or -1 if none starts there
   * @throws SQLSyntaxErrorException
   *           if an opening delimiter has no closing delimiter
   */
  private static int quotedRegionEnd(String sql, int offset) throws SQLSyntaxErrorException {
    try {
      return SqlTextScanner.quotedRegionEnd(sql, offset);
    } catch (IllegalArgumentException exception) {
      throw new SQLSyntaxErrorException(exception.getMessage(), "42000", exception);
    }
  }

  private boolean isParameterStart(char c) {
    return Character.isLetter(c) || c == '_';
  }

  private boolean isParameterPart(char c) {
    return Character.isLetterOrDigit(c) || c == '_';
  }

  /**
   * Captures the result of parsing a SQL string for parameters.
   *
   * @param sql
   *          the rewritten SQL with JDBC positional markers
   * @param namedParameterIndexes
   *          map of parameter names to the positional indexes they occupy
   * @param parameterCount
   *          the total number of parameters discovered in the SQL
   */
  private record ParameterParseResult(String sql, Map<String, List<Integer>> namedParameterIndexes,
      int parameterCount) {
  }

  /**
   * Immutable summary of how a prepared statement will use Parquet filtering.
   *
   * @param parquetPredicateAttached
   *          whether a Parquet filter predicate was attached to the reader
   * @param residualFilterPresent
   *          whether residual filtering still runs in Java
   * @param statisticsFilteringEnabled
   *          whether row-group statistics pruning is enabled
   * @param columnIndexFilteringEnabled
   *          whether column-index/page pruning is enabled
   * @param dictionaryFilteringEnabled
   *          whether dictionary pruning is enabled
   * @param bloomFilteringEnabled
   *          whether bloom-filter pruning is enabled
   * @param message
   *          human-readable summary of the pushdown plan
   * @param parquetPredicateSummary
   *          string representation of the Parquet predicate, if any
   * @param residualExpressionSummary
   *          string representation of the residual expression, if any
   */
  public record PushdownInfo(boolean parquetPredicateAttached, boolean residualFilterPresent,
      boolean statisticsFilteringEnabled, boolean columnIndexFilteringEnabled, boolean dictionaryFilteringEnabled,
      boolean bloomFilteringEnabled, String message, String parquetPredicateSummary, String residualExpressionSummary) {

    /**
     * Build a one-line debug summary of the pushdown plan.
     *
     * @return summary text for logging
     */
    public String summary() {
      return "predicateAttached=" + parquetPredicateAttached + ", residual=" + residualFilterPresent + ", stats="
          + statisticsFilteringEnabled + ", columnIndex=" + columnIndexFilteringEnabled + ", dictionary="
          + dictionaryFilteringEnabled + ", bloom=" + bloomFilteringEnabled + ", message=" + message
          + (parquetPredicateSummary == null ? "" : ", predicate=" + parquetPredicateSummary)
          + (residualExpressionSummary == null ? "" : ", residualExpression=" + residualExpressionSummary);
    }
  }

  /**
   * Renders bound values outside quoted regions and SQL comments. The caller
   * validates the bindings before rendering.
   *
   * @return SQL with positional markers replaced by bound literals
   * @throws SQLException
   *           if a bound value cannot be rendered
   */
  private String bindParameters() throws SQLException {
    if (parameterCount == 0) {
      return originalSql;
    }
    StringBuilder rendered = new StringBuilder(originalSql.length() + 32);
    ParseState state = ParseState.NORMAL;
    int foundCount = 0;
    for (int i = 0; i < originalSql.length(); i++) {
      char c = originalSql.charAt(i);
      if (state == ParseState.NORMAL) {
        int end = quotedRegionEnd(originalSql, i);
        if (end >= 0) {
          rendered.append(originalSql, i, end);
          i = end - 1;
          continue;
        }
      }
      boolean consumed = false;
      switch (state) {
        case NORMAL -> {
          if (c == '-' && i + 1 < originalSql.length() && originalSql.charAt(i + 1) == '-') {
            state = ParseState.LINE_COMMENT;
          } else if (c == '/' && i + 1 < originalSql.length() && originalSql.charAt(i + 1) == '*') {
            state = ParseState.BLOCK_COMMENT;
          } else if (c == '?') {
            foundCount++;
            Object value = parameterValues.get(foundCount);
            String clause = rowCountParameterClauses.get(foundCount);
            if (clause != null) {
              value = normalizeRowCountParameter(value, clause);
            }
            rendered.append(renderLiteral(value));
            consumed = true;
          }
        }
        case LINE_COMMENT -> {
          if (c == '\n' || c == '\r') {
            state = ParseState.NORMAL;
          }
        }
        case BLOCK_COMMENT -> {
          if (c == '*' && i + 1 < originalSql.length() && originalSql.charAt(i + 1) == '/') {
            state = ParseState.NORMAL;
            rendered.append(c);
            rendered.append(originalSql.charAt(i + 1));
            i++;
            consumed = true;
          }
        }
        default -> throw new IllegalStateException("Unexpected SQL parse state: " + state);
      }
      if (!consumed) {
        rendered.append(c);
      }
    }
    if (foundCount != parameterCount) {
      throw new SQLException("Expected " + parameterCount + " parameters but found " + foundCount);
    }
    return rendered.toString();
  }

  /**
   * Normalizes numeric row-count parameters without altering other bindings.
   * Integer clauses require a nonnegative integer; a FETCH PERCENT value may be
   * any nonnegative decimal because the effective count is the ceiling of the
   * percentage of the cardinality.
   *
   * @param value
   *          the bound parameter value
   * @param clause
   *          the LIMIT, OFFSET, FETCH, or FETCH PERCENT clause name
   * @return an integer row count, or a decimal percentage for FETCH PERCENT
   * @throws SQLDataException
   *           for invalid row counts, invalid numeric text, or integer overflow
   */
  private Object normalizeRowCountParameter(Object value, String clause) throws SQLDataException {
    if (JSqlParserSupport.FETCH_PERCENT_CLAUSE.equals(clause)) {
      return normalizePercentParameter(value, clause);
    }
    if (!(value instanceof Number) && !(value instanceof String) && !(value instanceof Character)) {
      throw SqlExceptions.invalidRowCount(clause, value);
    }
    BigDecimal decimal;
    try {
      decimal = new BigDecimal(value.toString().trim()).stripTrailingZeros();
    } catch (NumberFormatException e) {
      if (value instanceof String || value instanceof Character) {
        throw new SQLDataException(
            "Invalid numeric text for " + clause + " row count: " + SqlExceptions.diagnosticValue(value), "22018", e);
      }
      throw SqlExceptions.invalidRowCount(clause, value);
    }
    if (decimal.signum() < 0 || decimal.scale() > 0) {
      throw SqlExceptions.invalidRowCount(clause, value);
    }
    if (decimal.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
      throw new SQLDataException(
          clause + " row count exceeds " + Integer.MAX_VALUE + ": " + SqlExceptions.diagnosticValue(value), "22003");
    }
    return decimal.intValueExact();
  }

  /**
   * Normalizes a FETCH PERCENT value: any nonnegative decimal is accepted, and
   * values outside (0, 100] clamp to the engine bounds. Clamping does not change
   * the result: any percentage at or above 100 retains the full result, and any
   * positive percentage down to 1E-12 retains a single row at the largest
   * possible cardinality. The clamp also normalizes a zero of any scale, because
   * rendering expands an extreme exponent — including one on a zero — into a huge
   * digit string.
   *
   * @param value
   *          the bound parameter value
   * @param clause
   *          the FETCH PERCENT clause name
   * @return the clamped nonnegative percentage
   * @throws SQLDataException
   *           for a negative, non-finite, or nonnumeric percentage
   */
  private BigDecimal normalizePercentParameter(Object value, String clause) throws SQLDataException {
    if (!(value instanceof Number) && !(value instanceof String) && !(value instanceof Character)) {
      throw SqlExceptions.invalidRowCount(clause, value);
    }
    BigDecimal decimal;
    try {
      decimal = new BigDecimal(value.toString().trim());
    } catch (NumberFormatException e) {
      if (value instanceof String || value instanceof Character) {
        throw new SQLDataException(
            "Invalid numeric text for " + clause + " value: " + SqlExceptions.diagnosticValue(value), "22018", e);
      }
      throw SqlExceptions.invalidRowCount(clause, value);
    }
    if (decimal.signum() < 0) {
      throw SqlExceptions.invalidRowCount(clause, value);
    }
    return FetchSlicer.clampPercent(decimal);
  }

  private String renderLiteral(Object value) throws SQLException {
    switch (value) {
      case null -> {
        return "NULL";
      }
      case String str -> {
        return "'" + escapeSingleQuotes(str) + "'";
      }
      case Character ch -> {
        return "'" + escapeSingleQuotes(String.valueOf(ch)) + "'";
      }
      case Boolean bool -> {
        return bool ? "TRUE" : "FALSE";
      }
      default -> {
      }
    }
    if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
      return value.toString();
    }
    switch (value) {
      case BigDecimal decimal -> {
        return decimal.toPlainString();
      }
      case Float f -> {
        if (Float.isNaN(f) || Float.isInfinite(f)) {
          throw new SQLException("Floating point parameter cannot be NaN or infinite");
        }
        return f.toString();
      }
      case Double d -> {
        if (Double.isNaN(d) || Double.isInfinite(d)) {
          throw new SQLException("Floating point parameter cannot be NaN or infinite");
        }
        return d.toString();
      }
      case Timestamp ts -> {
        LocalDateTime ldt = ts.toLocalDateTime();
        return renderTimestampLiteral(ldt);
      }
      case Date date -> {
        LocalDate localDate = date.toLocalDate();
        return "DATE '" + DATE_FORMAT.format(localDate) + "'";
      }
      case Time time -> {
        LocalTime lt = DateTimeFunctions.toLocalTime(time);
        return "TIME '" + TIME_FORMAT.format(lt) + "'";
      }
      case LocalDate ld -> {
        return "DATE '" + DATE_FORMAT.format(ld) + "'";
      }
      case LocalTime lt -> {
        return "TIME '" + TIME_FORMAT.format(lt) + "'";
      }
      case LocalDateTime ldt -> {
        return renderTimestampLiteral(ldt);
      }
      case ByteBuffer buffer -> {
        ByteBuffer dup = buffer.duplicate();
        byte[] bytes = new byte[dup.remaining()];
        dup.get(bytes);
        return toHexLiteral(bytes);
      }
      case byte[] bytes -> {
        return toHexLiteral(bytes);
      }
      default -> {
      }
    }
    if (value instanceof InputStream || value instanceof Reader) {
      throw new SQLException("Stream parameters are not supported");
    }
    throw new SQLException("Unsupported parameter type: " + value.getClass().getName());
  }

  /**
   * Renders a timestamp whose year is representable by JDBC without era loss.
   *
   * @param timestamp
   *          local timestamp parameter
   * @return the typed SQL literal
   * @throws SQLDataException
   *           if the year precedes year 1 (22008)
   */
  private String renderTimestampLiteral(LocalDateTime timestamp) throws SQLDataException {
    if (timestamp.getYear() < 1) {
      throw new SQLDataException("TIMESTAMP parameter year out of range: " + timestamp.getYear(), "22008");
    }
    return "TIMESTAMP '" + TIMESTAMP_FORMAT.format(timestamp) + "'";
  }

  /**
   * Encodes bytes as an uppercase SQL binary literal.
   *
   * @param bytes
   *          binary parameter, possibly null
   * @return the SQL literal or NULL
   */
  private String toHexLiteral(byte[] bytes) {
    return bytes == null ? "NULL" : "X'" + HexFormat.of().withUpperCase().formatHex(bytes) + "'";
  }

  /**
   * Escapes single quotes in a string for SQL literals.
   *
   * <p>
   * Precondition: {@code value} must not be {@code null}. This is guaranteed by
   * the caller (renderLiteral). If {@code value} is {@code null}, this method
   * throws {@link IllegalArgumentException}.
   *
   * @param value
   *          the string to escape (must not be null)
   * @return the escaped string
   * @throws IllegalArgumentException
   *           if value is null
   */
  private String escapeSingleQuotes(String value) {
    if (value == null) {
      throw new IllegalArgumentException("value must not be null (guaranteed by renderLiteral)");
    }
    return value.replace("'", "''");
  }

  /** Tracks comment boundaries while shared scanning handles quoted regions. */
  private enum ParseState {
    NORMAL, LINE_COMMENT, BLOCK_COMMENT
  }

  // --- Named Parameter Setters (JParq extension) ---
  /**
   * Binds a String value to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setString(String parameterName, String value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setString(int parameterIndex, String x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds an int value to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setInt(String parameterName, int value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setInt(int parameterIndex, int x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a long value to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setLong(String parameterName, long value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setLong(int parameterIndex, long x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a double value to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setDouble(String parameterName, double value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setDouble(int parameterIndex, double x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a float value to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setFloat(String parameterName, float value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setFloat(int parameterIndex, float x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a boolean value to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setBoolean(String parameterName, boolean value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setBoolean(int parameterIndex, boolean x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a {@link BigDecimal} value to all occurrences of the specified named
   * parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setBigDecimal(String parameterName, BigDecimal value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setBigDecimal(int parameterIndex, BigDecimal x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a {@link Date} value to all occurrences of the specified named
   * parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setDate(String parameterName, Date value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setDate(int parameterIndex, Date x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setDate(int parameterIndex, Date x, Calendar cal) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a {@link Time} value to all occurrences of the specified named
   * parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setTime(String parameterName, Time value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setTime(int parameterIndex, Time x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setTime(int parameterIndex, Time x, Calendar cal) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a {@link Timestamp} value to all occurrences of the specified named
   * parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setTimestamp(String parameterName, Timestamp value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setTimestamp(int parameterIndex, Timestamp x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setTimestamp(int parameterIndex, Timestamp x, Calendar cal) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a byte array to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setBytes(String parameterName, byte[] value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setBytes(int parameterIndex, byte[] x) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds a value to all occurrences of the specified named parameter.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param value
   *          the value to apply
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setObject(String parameterName, Object value) throws SQLException {
    storeNamedParameter(parameterName, value);
  }

  @Override
  public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setObject(int parameterIndex, Object x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setObject(int parameterIndex, Object x, int targetSqlType) {
    storeParameter(parameterIndex, x);
  }

  /**
   * Binds {@code null} to all occurrences of the specified named parameter. The
   * SQL type is accepted for API parity but not used in evaluation.
   *
   * @param parameterName
   *          the name of the parameter without the ':' prefix
   * @param sqlType
   *          the SQL type of the parameter (unused)
   * @throws SQLException
   *           if the parameter name is unknown
   */
  public void setNull(String parameterName, int sqlType) throws SQLException {
    storeNamedParameter(parameterName, null);
  }

  @Override
  public void setNull(int parameterIndex, int sqlType) {
    storeParameter(parameterIndex, null);
  }

  @Override
  public void setNull(int parameterIndex, int sqlType, String typeName) {
    storeParameter(parameterIndex, null);
  }

  @Override
  public void setNString(int parameterIndex, String value) {
    storeParameter(parameterIndex, value);
  }

  @Override
  public void clearParameters() {
    parameterValues.clear();
    boundStatementStale = true;
  }

  @Override
  public void setByte(int parameterIndex, byte x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setShort(int parameterIndex, short x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setAsciiStream(int parameterIndex, InputStream x, int length) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setAsciiStream(int parameterIndex, InputStream x, long length) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setAsciiStream(int parameterIndex, InputStream x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setUnicodeStream(int parameterIndex, InputStream x, int length) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setBinaryStream(int parameterIndex, InputStream x, int length) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setBinaryStream(int parameterIndex, InputStream x, long length) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setBinaryStream(int parameterIndex, InputStream x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setCharacterStream(int parameterIndex, Reader reader, int length) {
    storeParameter(parameterIndex, reader);
  }

  @Override
  public void setCharacterStream(int parameterIndex, Reader reader, long length) {
    storeParameter(parameterIndex, reader);
  }

  @Override
  public void setCharacterStream(int parameterIndex, Reader reader) {
    storeParameter(parameterIndex, reader);
  }

  @Override
  public void setNCharacterStream(int parameterIndex, Reader value, long length) {
    storeParameter(parameterIndex, value);
  }

  @Override
  public void setNCharacterStream(int parameterIndex, Reader value) {
    storeParameter(parameterIndex, value);
  }

  @Override
  public void setRef(int parameterIndex, Ref x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setBlob(int parameterIndex, Blob x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setBlob(int parameterIndex, InputStream inputStream, long length) {
    storeParameter(parameterIndex, inputStream);
  }

  @Override
  public void setBlob(int parameterIndex, InputStream inputStream) {
    storeParameter(parameterIndex, inputStream);
  }

  @Override
  public void setClob(int parameterIndex, Clob x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setClob(int parameterIndex, Reader reader, long length) {
    storeParameter(parameterIndex, reader);
  }

  @Override
  public void setClob(int parameterIndex, Reader reader) {
    storeParameter(parameterIndex, reader);
  }

  @Override
  public void setNClob(int parameterIndex, NClob value) {
    storeParameter(parameterIndex, value);
  }

  @Override
  public void setNClob(int parameterIndex, Reader reader, long length) {
    storeParameter(parameterIndex, reader);
  }

  @Override
  public void setNClob(int parameterIndex, Reader reader) {
    storeParameter(parameterIndex, reader);
  }

  @Override
  public void setArray(int parameterIndex, Array x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setURL(int parameterIndex, URL x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setRowId(int parameterIndex, RowId x) {
    storeParameter(parameterIndex, x);
  }

  @Override
  public void setSQLXML(int parameterIndex, SQLXML xmlObject) {
    storeParameter(parameterIndex, xmlObject);
  }

  /**
   * Queues the current parameter snapshot for batch execution. As this driver is
   * read-only, each batch entry executes the prepared query with the stored
   * parameters and reports {@link Statement#SUCCESS_NO_INFO} as the update count.
   *
   */
  @Override
  public void addBatch() {
    batchedParameters.add(snapshotParameters());
  }

  @Override
  public void addBatch(String sql) throws SQLException {
    throw new SQLFeatureNotSupportedException("Batch operations are not supported by this read-only driver.");
  }

  /**
   * Clears all queued batch parameter sets.
   */
  @Override
  public void clearBatch() {
    batchedParameters.clear();
  }

  /**
   * Executes the queued batch entries sequentially. Each entry reuses the
   * prepared query plan and closes its result set immediately after execution.
   *
   * @return an array containing {@link Statement#SUCCESS_NO_INFO} for each
   *         successful batch entry, or an empty array when no batch entries are
   *         queued
   * @throws SQLException
   *           if a batch entry fails to execute
   */
  @Override
  public int[] executeBatch() throws SQLException {
    if (batchedParameters.isEmpty()) {
      return new int[0];
    }
    int[] updateCounts = new int[batchedParameters.size()];
    int completed = 0;
    try {
      for (Map<Integer, Object> parameters : batchedParameters) {
        restoreParameters(parameters);
        try (ResultSet rs = executeQuery()) {
          updateCounts[completed] = SUCCESS_NO_INFO;
          rs.getMetaData(); // Access to avoid unused warning; result set closes immediately after
        }
        stmt.setCurrentRs(null);
        completed++;
      }
    } catch (SQLException e) {
      int[] partial = new int[completed];
      System.arraycopy(updateCounts, 0, partial, 0, completed);
      stmt.setCurrentRs(null);
      throw new BatchUpdateException("Failed to execute batch entry " + completed, e.getSQLState(), e.getErrorCode(),
          partial, e);
    } finally {
      clearBatch();
    }
    return updateCounts;
  }

  // --- Boilerplate (Standard PreparedStatement methods) ---

  @Override
  public ResultSet getResultSet() {
    return stmt.getResultSet();
  }

  @Override
  public boolean isClosed() {
    return closed || stmt.getConn().isClosed();
  }

  @Override
  public boolean isPoolable() {
    return false;
  }

  @Override
  public void setPoolable(boolean poolable) {
    // Do nothing
  }

  @Override
  public void closeOnCompletion() {
    // Do nothing
  }

  @Override
  public boolean isCloseOnCompletion() {
    return false;
  }

  /**
   * Returns the number of dynamic parameter specifications in the SQL. Used by
   * {@link JParqStatement} to reject marker SQL that a Statement cannot bind.
   *
   * @return the marker count of the prepared SQL
   */
  int parameterCount() {
    return parameterCount;
  }

  // Unused PreparedStatement-specific methods (meta, etc.)
  @Override
  public ResultSetMetaData getMetaData() {
    return null;
  }

  @Override
  public ParameterMetaData getParameterMetaData() {
    return new BasicParameterMetaData(parameterCount);
  }

  @Override
  public int executeUpdate() throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public int executeUpdate(String sql) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public int executeUpdate(String sql, int autoGeneratedKeys) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public int executeUpdate(String sql, int[] columnIndexes) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public int executeUpdate(String sql, String[] columnNames) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public boolean execute() throws SQLException {
    executeQuery();
    return true;
  }

  @Override
  public boolean execute(String sql) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public boolean execute(String sql, int autoGeneratedKeys) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public boolean execute(String sql, int[] columnIndexes) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public boolean execute(String sql, String[] columnNames) throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public int getMaxFieldSize() {
    return 0;
  }

  @Override
  public void setMaxFieldSize(int max) {
  }

  @Override
  public int getMaxRows() {
    return 0;
  }

  @Override
  public void setMaxRows(int max) {
  }

  @Override
  public void setEscapeProcessing(boolean enable) {
  }

  @Override
  public int getQueryTimeout() {
    return 0;
  }

  @Override
  public void setQueryTimeout(int seconds) {
  }

  @Override
  public void cancel() throws SQLException {
    if (boundStatement != null) {
      boundStatement.cancel();
    }
    stmt.cancel();
  }

  @Override
  public SQLWarning getWarnings() {
    return null;
  }

  @Override
  public void clearWarnings() {
  }

  @Override
  public void setCursorName(String name) {
  }

  @Override
  public int getUpdateCount() {
    return 0;
  }

  @Override
  public boolean getMoreResults() {
    return false;
  }

  @Override
  public boolean getMoreResults(int current) {
    return false;
  }

  @Override
  public void setFetchDirection(int direction) {
  }

  @Override
  public int getFetchDirection() {
    return ResultSet.FETCH_FORWARD;
  }

  @Override
  public void setFetchSize(int rows) {
  }

  @Override
  public int getFetchSize() {
    return 0;
  }

  @Override
  public int getResultSetConcurrency() {
    return ResultSet.CONCUR_READ_ONLY;
  }

  @Override
  public int getResultSetType() {
    return ResultSet.TYPE_FORWARD_ONLY;
  }

  @Override
  public ResultSet getGeneratedKeys() {
    return null;
  }

  @Override
  public int getResultSetHoldability() {
    return ResultSet.CLOSE_CURSORS_AT_COMMIT;
  }

  @Override
  public <T> T unwrap(Class<T> iface) {
    return null;
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) {
    return false;
  }

  private static final class BasicParameterMetaData implements ParameterMetaData {
    private final int count;

    BasicParameterMetaData(int count) {
      this.count = count;
    }

    @Override
    public int getParameterCount() {
      return count;
    }

    @Override
    public int isNullable(int param) throws SQLException {
      validateIndex(param);
      return parameterNullableUnknown;
    }

    @Override
    public boolean isSigned(int param) throws SQLException {
      validateIndex(param);
      return true;
    }

    @Override
    public int getPrecision(int param) throws SQLException {
      validateIndex(param);
      return 0;
    }

    @Override
    public int getScale(int param) throws SQLException {
      validateIndex(param);
      return 0;
    }

    @Override
    public int getParameterType(int param) throws SQLException {
      validateIndex(param);
      return Types.VARCHAR;
    }

    @Override
    public String getParameterTypeName(int param) throws SQLException {
      validateIndex(param);
      return "VARCHAR";
    }

    @Override
    public String getParameterClassName(int param) throws SQLException {
      validateIndex(param);
      return String.class.getName();
    }

    @Override
    public int getParameterMode(int param) throws SQLException {
      validateIndex(param);
      return parameterModeIn;
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
      if (iface.isInstance(this)) {
        return iface.cast(this);
      }
      throw new SQLException("No wrapper available for " + iface.getName());
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
      return iface.isInstance(this);
    }

    private void validateIndex(int param) throws SQLException {
      if (param < 1 || param > count) {
        throw new SQLException("Parameter index out of range: " + param + " (1.." + count + ")");
      }
    }
  }
}
