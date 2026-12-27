package se.alipsa.jparq;

import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.ArrayConstructor;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import se.alipsa.jparq.engine.ArrayExpressionSchemas;
import se.alipsa.jparq.engine.ArrayQueryValidation;
import se.alipsa.jparq.engine.BooleanExpressions;
import se.alipsa.jparq.engine.CastExpressions;
import se.alipsa.jparq.engine.ColumnMappingUtil;
import se.alipsa.jparq.engine.CorrelationMappings;
import se.alipsa.jparq.engine.DecimalCasts;
import se.alipsa.jparq.engine.ExpressionBranches;
import se.alipsa.jparq.engine.Identifier;
import se.alipsa.jparq.engine.IntervalExpressionTypes;
import se.alipsa.jparq.engine.MaterializedNames;
import se.alipsa.jparq.engine.NumericExpressionTypes;
import se.alipsa.jparq.engine.Operation;
import se.alipsa.jparq.engine.ScalarExpressionSchemas;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SqlExpressionNormalizer;
import se.alipsa.jparq.engine.SqlParser;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.helper.TemporalValueType;
import se.alipsa.jparq.model.ResultSetMetaDataAdapter;

/** An implementation of the java.sql.ResultSetMetaData interface. */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class JParqResultSetMetaData extends ResultSetMetaDataAdapter implements AvroColumnMetadata {

  private Function<Select, Schema> scalarProjectionSchemas = select -> null;
  private Function<Select, Schema> scalarResultSchemas = select -> null;
  private Function<Select, NumericType> scalarNumericTypes = select -> NumericExpressionTypes
      .numeric(scalarResultSchemas.apply(select));
  private final Schema schema; // may be null if empty file
  private final List<String> labels; // projection labels (aliases if present)
  private final List<String> physicalNames; // underlying physical column names (null for computed)
  private final List<String> canonicalNames; // canonical column names used for schema lookup
  private final String tableName;
  private final String tableSchema;
  private final String tableCatalog;
  private final List<Expression> expressions;
  private final Map<String, Schema.Field> schemaFieldLookup;
  private final CorrelationMappings sourceMappings;

  /**
   * Constructor: labels (aliases) + physical names (null entries allowed).
   *
   * @param schema
   *          the Avro schema (may be null if empty file)
   * @param labels
   *          the column labels (aliases)
   * @param physicalNames
   *          the underlying physical column names (null for computed)
   * @param canonicalNames
   *          canonical column names used internally for schema lookups (may be
   *          {@code null})
   * @param tableName
   *          the table name
   * @param tableSchema
   *          schema that owns the table (may be {@code null})
   * @param tableCatalog
   *          catalog that owns the table (may be {@code null})
   * @param expressions
   *          parsed SELECT-list expressions corresponding to {@code labels}
   */
  public JParqResultSetMetaData(Schema schema, List<String> labels, List<String> physicalNames,
      List<String> canonicalNames, String tableName, String tableSchema, String tableCatalog,
      List<Expression> expressions) {
    this(schema, labels, physicalNames, canonicalNames, tableName, tableSchema, tableCatalog, expressions, null);
  }

  /**
   * Creates metadata using source mappings independently of output aliases.
   *
   * @param schema
   *          source Avro schema, including for empty results
   * @param labels
   *          output labels in projection order
   * @param physicalNames
   *          underlying column names, or {@code null}
   * @param canonicalNames
   *          canonical projection names, or {@code null}
   * @param tableName
   *          table name
   * @param tableSchema
   *          owning schema, or {@code null}
   * @param tableCatalog
   *          owning catalog, or {@code null}
   * @param expressions
   *          SELECT expressions in projection order
   * @param sourceMappings
   *          reader mappings without output aliases, or {@code null} to resolve
   *          directly against schema field names
   */
  public JParqResultSetMetaData(Schema schema, List<String> labels, List<String> physicalNames,
      List<String> canonicalNames, String tableName, String tableSchema, String tableCatalog,
      List<Expression> expressions, CorrelationMappings sourceMappings) {
    this.schema = schema;
    this.labels = labels == null ? List.of() : List.copyOf(labels);
    this.physicalNames = physicalNames == null ? null : Collections.unmodifiableList(new ArrayList<>(physicalNames));
    this.canonicalNames = canonicalNames == null ? null : Collections.unmodifiableList(new ArrayList<>(canonicalNames));
    this.tableName = tableName;
    this.tableSchema = tableSchema;
    this.tableCatalog = tableCatalog;
    this.expressions = expressions == null ? List.of() : List.copyOf(expressions);
    this.schemaFieldLookup = schema == null ? Map.of() : buildSchemaFieldLookup(schema);
    this.sourceMappings = sourceMappings;
  }

  /**
   * Supplies scalar-subquery declaration resolution without executing its rows.
   *
   * @param resolver
   *          independently scoped scalar schema resolver
   * @return this metadata instance
   * @throws SQLException
   *           if a projection has an invalid declaration
   */
  public JParqResultSetMetaData withScalarProjectionSchemas(Function<Select, Schema> resolver) throws SQLException {
    scalarProjectionSchemas = resolver;
    try {
      for (int column = 1; column <= getColumnCount(); column++) {
        intervalColumnSchema(column);
      }
    } catch (RuntimeException failure) {
      throw SqlExceptions.wrap("Invalid projection declaration", failure);
    }
    return this;
  }

  /**
   * Supplies scalar-subquery result resolution so a subquery's projection is
   * classified against the subquery's own source schema.
   *
   * @param resolver
   *          independently scoped scalar result schema resolver
   * @return this metadata instance
   */
  public JParqResultSetMetaData withScalarResultSchemas(Function<Select, Schema> resolver) {
    scalarResultSchemas = resolver;
    return this;
  }

  /**
   * Supplies scalar numeric declarations, including unbounded decimal types.
   *
   * @param resolver
   *          independently scoped numeric projection resolver
   * @return this metadata instance
   */
  public JParqResultSetMetaData withScalarNumericTypes(Function<Select, NumericType> resolver) {
    scalarNumericTypes = resolver;
    return this;
  }

  /**
   * Validates ARRAY declarations and binary CAST operands in every clause using
   * scoped subqueries.
   *
   * @param query
   *          query whose local inputs are described by this metadata
   * @param tables
   *          nested source schema resolver
   * @throws IllegalArgumentException
   *           carrying a JDBC cause for invalid declarations
   */
  void validateArrayDeclarations(SqlParser.Select query, Function<net.sf.jsqlparser.schema.Table, Schema> tables) {
    validateArrayDeclarations(query, tables, false);
  }

  /**
   * Validates ARRAY declarations and binary CAST operands in every clause using
   * scoped subqueries, optionally skipping interval operand validation for bound
   * parameter re-plans.
   *
   * @param query
   *          query whose local inputs are described by this metadata
   * @param tables
   *          nested source schema resolver
   * @param skipIntervalOperands
   *          whether interval operand validation already ran on the
   *          pre-parameter-substitution SQL
   * @throws IllegalArgumentException
   *           carrying a JDBC cause for invalid declarations
   */
  void validateArrayDeclarations(SqlParser.Select query, Function<net.sf.jsqlparser.schema.Table, Schema> tables,
      boolean skipIntervalOperands) {
    List<Expression> clauses = new ArrayList<>(query.expressions());
    clauses.add(query.where());
    clauses.add(query.having());
    clauses.addAll(query.groupByExpressions());
    query.orderBy().forEach(order -> clauses.add(order.expression()));
    query.preOrderBy().forEach(order -> clauses.add(order.expression()));
    for (SqlParser.TableReference input : query.tableReferences()) {
      collectJoinConditions(input, clauses);
    }
    Map<String, Schema> qualifiedSources = qualifiedSources(query, tables);
    for (Expression expression : clauses) {
      ArrayQueryValidation.validate(expression, reference -> {
        Schema schema = sourceSchema(reference);
        if (schema != null) {
          return schema;
        }
        Schema.Field field = qualifiedSourceField(reference, qualifiedSources);
        return field == null ? null : field.schema();
      }, tables, skipIntervalOperands);
    }
  }

  /**
   * Indexes outer inputs by their visible name — the alias when present, since it
   * hides the table name — so correlated subqueries can resolve alias-qualified
   * outer columns through the outer scope.
   *
   * @param query
   *          query whose local inputs are described by this metadata
   * @param tables
   *          nested source schema resolver
   * @return input schemas keyed by normalized visible name
   */
  private static Map<String, Schema> qualifiedSources(SqlParser.Select query,
      Function<net.sf.jsqlparser.schema.Table, Schema> tables) {
    Map<String, Schema> sources = new LinkedHashMap<>();
    for (SqlParser.TableReference input : query.tableReferences()) {
      if (input.tableName() == null) {
        continue;
      }
      Schema inputSchema = tables.apply(new net.sf.jsqlparser.schema.Table(input.tableName()));
      if (inputSchema == null) {
        continue;
      }
      String visibleName = input.tableAlias() != null ? input.tableAlias() : input.tableName();
      sources.putIfAbsent(Identifier.lookupKey(visibleName), inputSchema);
    }
    return sources;
  }

  /**
   * Resolves a qualifier-qualified outer reference against a named input when the
   * merged schema cannot, retaining uncertain references as unknown. An exact
   * (case- and quote-sensitive) match is tried first so quoted mixed-case
   * references resolve against their equally named source field, followed by the
   * case-insensitive fallback used for unquoted names.
   *
   * @param reference
   *          qualified or unqualified source column
   * @param qualifiedSources
   *          input schemas keyed by normalized visible name
   * @return the source field, or {@code null} when the qualifier matches no known
   *         input
   */
  private static Schema.Field qualifiedSourceField(Column reference, Map<String, Schema> qualifiedSources) {
    String qualifier = reference.getTable() == null ? null : reference.getTable().getName();
    if (qualifier == null) {
      return null;
    }
    Schema source = qualifiedSources.get(Identifier.lookupKey(qualifier));
    if (source == null) {
      return null;
    }
    Identifier column = Identifier.of(reference.getColumnName());
    String exactName = column == null ? null : column.text();
    String columnKey = ColumnNameLookup.normalizeKey(reference.getColumnName());
    for (Schema.Field field : source.getFields()) {
      if (field.name().equals(exactName) || ColumnNameLookup.normalizeKey(field.name()).equals(columnKey)) {
        return field;
      }
    }
    return null;
  }

  /**
   * Collects conditions from ordinary joins and parenthesized join groups.
   *
   * @param input
   *          joined input
   * @param clauses
   *          destination expressions
   */
  private static void collectJoinConditions(SqlParser.TableReference input, List<Expression> clauses) {
    clauses.add(input.joinCondition());
    input.joinGroup().forEach(nested -> collectJoinConditions(nested, clauses));
  }

  @Override
  public int getColumnCount() {
    return labels.size();
  }

  /** {@inheritDoc} */
  @Override
  public String columnSqlLabel(int column) {
    String label = labels.get(column - 1);
    Schema.Field field = schema == null || !expressions.isEmpty() ? null : schema.getField(label);
    return field == null ? label : MaterializedNames.sqlLabel(field);
  }

  @Override
  public String getColumnLabel(int column) {
    return MaterializedNames.displayLabel(columnSqlLabel(column));
  }

  @Override
  public String getColumnName(int column) {
    String expressionName = resolveExpressionColumnName(column);
    if (expressionName != null && !expressionName.isBlank()) {
      return MaterializedNames.displayLabel(expressionName);
    }
    int index = column - 1;
    if (physicalNames != null && index >= 0 && index < physicalNames.size()) {
      String phys = physicalNames.get(index);
      if (phys != null && !phys.isBlank()) {
        Schema.Field field = schema == null ? null : schema.getField(phys);
        return MaterializedNames.displayLabel(field == null ? phys : MaterializedNames.sqlLabel(field));
      }
    }
    if (index >= 0 && index < labels.size()) {
      return getColumnLabel(column);
    }
    return "column_" + column;
  }

  @Override
  public String getTableName(int column) {
    return tableName;
  }

  @Override
  public String getSchemaName(int column) {
    return tableSchema == null ? "" : tableSchema;
  }

  @Override
  public String getCatalogName(int column) {
    return tableCatalog == null ? "" : tableCatalog;
  }

  private String resolveExpressionColumnName(int column) {
    if (expressions == null || expressions.isEmpty()) {
      return null;
    }
    int index = column - 1;
    if (index < 0 || index >= expressions.size()) {
      return null;
    }
    Expression expression = expressions.get(index);
    if (expression instanceof Column columnExpression) {
      return columnExpression.getColumnName();
    }
    return null;
  }

  @Override
  public int getColumnType(int column) {
    TemporalValueType temporal = temporalType(column);
    if (temporal != null) {
      return temporal.jdbcType();
    }
    if (isIntervalColumn(column)) {
      return Types.OTHER;
    }
    NumericType numeric = numericType(column);
    if (numeric != null) {
      return numeric.jdbcType();
    }
    Schema declaration = declaredProjectionSchema(column);
    if (declaration != null) {
      return publicColumnType(declaration);
    }
    int computedType = resolveComputedColumnType(column);
    // A computed Boolean alias may have the same name as a source field.
    if (computedType == Types.BOOLEAN) {
      return computedType;
    }
    if (projectionCast(column) != null) {
      return Types.OTHER;
    }
    Schema.Field field = resolveField(column);
    if (field == null) {
      return computedType;
    }
    return publicColumnType(field.schema());
  }

  /**
   * Keeps untyped NULL schemas internal while exposing JDBC OTHER consistently.
   *
   * @param valueSchema
   *          declared or source value schema
   * @return public JDBC column type
   */
  private static int publicColumnType(Schema valueSchema) {
    int type = JdbcTypeMapper.mapSchemaToJdbcType(valueSchema);
    return type == Types.NULL ? Types.OTHER : type;
  }

  /**
   * Resolves datetime value functions, datetime/interval arithmetic, and derived
   * MIN/MAX schemas without evaluating the statement clock.
   *
   * @param column
   *          one-based output column
   * @return temporal descriptor, or null for other expressions
   */
  private TemporalValueType temporalType(int column) {
    return temporalValueType(unwrap(expressionAtColumn(column)));
  }

  /**
   * Resolves native datetime descriptors without evaluating the statement clock.
   * Datetime/interval arithmetic follows its datetime operand so its value class
   * and precision survive materialization; single-argument MIN and MAX follow
   * their source column; bare time keywords such as LOCALTIMESTAMP and
   * CURRENT_TIMESTAMP map directly to their descriptor.
   *
   * @param expression
   *          unwrapped expression
   * @return temporal descriptor, or null for other expressions
   */
  private TemporalValueType temporalValueType(Expression expression) {
    if (expression instanceof BinaryExpression binary
        && (binary instanceof Addition || binary instanceof Subtraction)) {
      TemporalValueType left = temporalValueType(unwrap(binary.getLeftExpression()));
      if (left != null && IntervalExpressionTypes.isInterval(binary.getRightExpression(), this::sourceSchema,
          scalarProjectionSchemas)) {
        return left;
      }
      TemporalValueType right = binary instanceof Addition
          ? temporalValueType(unwrap(binary.getRightExpression()))
          : null;
      return right != null
          && IntervalExpressionTypes.isInterval(binary.getLeftExpression(), this::sourceSchema, scalarProjectionSchemas)
              ? right
              : null;
    }
    if (expression instanceof net.sf.jsqlparser.expression.Function function
        && ("MIN".equalsIgnoreCase(function.getName()) || "MAX".equalsIgnoreCase(function.getName()))
        && function.getParameters() != null && function.getParameters().size() == 1) {
      Expression argument = unwrap(function.getParameters().getFirst());
      if (argument instanceof Column reference) {
        Schema.Field field = resolveSourceField(reference);
        return field == null ? null : TemporalValueType.fromSchema(field.schema());
      }
    }
    TimeKeyExpression keyword = expression instanceof Column reference
        ? SqlExpressionNormalizer.timeKeyword(reference)
        : expression instanceof TimeKeyExpression time ? time : null;
    if (keyword == null) {
      return null;
    }
    return switch (keyword.getStringValue().toUpperCase(Locale.ROOT)) {
      case "LOCALTIME" -> TemporalValueType.LOCAL_TIME;
      case "LOCALTIMESTAMP" -> TemporalValueType.LOCAL_TIMESTAMP;
      case "CURRENT_TIME" -> TemporalValueType.OFFSET_TIME;
      case "CURRENT_TIMESTAMP" -> TemporalValueType.OFFSET_TIMESTAMP;
      default -> null;
    };
  }

  /**
   * Tests whether an unwrapped column expression is a native-precision time
   * keyword - LOCALTIME or CURRENT_TIME - whose digits depend on the execution
   * instant (#537).
   *
   * @param expression
   *          unwrapped column expression
   * @return whether the expression is LOCALTIME or CURRENT_TIME
   */
  private static boolean isNativeTimeKeyword(Expression expression) {
    TimeKeyExpression keyword = expression instanceof Column reference
        ? SqlExpressionNormalizer.timeKeyword(reference)
        : expression instanceof TimeKeyExpression time ? time : null;
    if (keyword == null) {
      return false;
    }
    String name = keyword.getStringValue().toUpperCase(Locale.ROOT);
    return "LOCALTIME".equals(name) || "CURRENT_TIME".equals(name);
  }

  /**
   * Resolves interval expressions against input declarations.
   *
   * @param column
   *          one-based output column
   * @return whether the output has interval type
   */
  private boolean isIntervalColumn(int column) {
    return intervalColumnSchema(column) != null;
  }

  /**
   * Resolves the common field range and precision for an output expression.
   *
   * @param column
   *          one-based output position
   * @return interval column declaration, or null
   */
  private Schema intervalColumnSchema(int column) {
    return IntervalExpressionTypes.resolve(expressionAtColumn(column), this::sourceSchema, scalarProjectionSchemas);
  }

  /**
   * Resolves a source column's schema without consulting result aliases.
   *
   * @param reference
   *          qualified or unqualified source column
   * @return source schema, or null when unresolved
   */
  private Schema sourceSchema(Column reference) {
    Schema.Field field = resolveSourceField(reference);
    return field == null ? null : field.schema();
  }

  /**
   * Resolves a scalar or conditional declaration, leaving incompatible datetime
   * combinations to value inference (#431).
   *
   * @param expression
   *          expression whose declaration is needed
   * @return declared schema, or null when unknown or incompatible
   */
  private Schema resolvedExpressionSchema(Expression expression) {
    try {
      return ArrayExpressionSchemas.resolve(expression, this::sourceSchema, scalarResultSchemas);
    } catch (IllegalArgumentException incompatible) {
      // Preserve value inference for mixed DATE/TIMESTAMP operands (#431).
      return null;
    }
  }

  /**
   * Retains physical and declared computed value schemas during materialization.
   * The LOCALTIME and CURRENT_TIME keyword descriptors carry the native-precision
   * marker, because their digits depend on the execution instant (#537): a
   * combined set-operation declaration then takes its digit count from the other
   * side instead of counting this one as zero (#732 review).
   *
   * @param column
   *          one-based output column index
   * @return declared value schema, or null when its type is unknown
   */
  @Override
  public Schema columnValueSchema(int column) {
    TemporalValueType temporal = temporalType(column);
    if (temporal != null) {
      Schema schema = temporal.schema();
      if (isNativeTimeKeyword(unwrap(expressionAtColumn(column)))) {
        schema.addProp("jparq.temporal.nativePrecision", "true");
      }
      return schema;
    }
    Schema interval = intervalColumnSchema(column);
    if (interval != null) {
      return interval;
    }
    if (resolveComputedColumnType(column) == Types.BOOLEAN) {
      return Schema.create(Schema.Type.BOOLEAN);
    }
    NumericType numeric = numericType(column);
    if (numeric != null) {
      return numeric.schema();
    }
    Schema declaration = declaredProjectionSchema(column);
    if (declaration != null) {
      return declaration;
    }
    if (projectionCast(column) != null) {
      return null;
    }
    Schema.Field field = resolveField(column);
    if (field != null) {
      return JdbcTypeMapper.nonNullSchema(field.schema());
    }
    if (resolveComputedColumnType(column) != Types.ARRAY) {
      return null;
    }
    return ArrayExpressionSchemas.resolve(expressionAtColumn(column), this::sourceSchema);
  }

  /**
   * Resolves literal and CAST declarations independently of returned rows, scalar
   * subqueries against the subquery's own source schema, and datetime/interval
   * arithmetic from its datetime operand. Window and aggregate MIN/MAX retain
   * their operand declarations, so an empty input does not erase the argument's
   * declared type (#320).
   *
   * @param column
   *          one-based output column
   * @return declared schema, or null for other expressions
   */
  private Schema declaredProjectionSchema(int column) {
    Expression expression = unwrap(expressionAtColumn(column));
    if (expression instanceof Select select) {
      return scalarResultSchemas.apply(select);
    }
    if (expression instanceof AnalyticExpression analytic
        && ("MIN".equalsIgnoreCase(analytic.getName()) || "MAX".equalsIgnoreCase(analytic.getName()))) {
      return resolvedExpressionSchema(analytic);
    }
    Expression argument = extremumArgument(expression);
    if (argument != null) {
      return resolvedExpressionSchema(argument);
    }
    Schema scalar = ScalarExpressionSchemas.resolve(expressionAtColumn(column),
        name -> resolveSourceField(new Column(name)) != null);
    if (scalar != null) {
      return scalar;
    }
    if (!(expression instanceof CaseExpression) && !ExpressionBranches.isCoalesce(expression)) {
      return temporalArithmeticSchema(expression);
    }
    Schema result = resolvedExpressionSchema(expression);
    Schema root = JdbcTypeMapper.nonNullSchema(result);
    boolean array = root != null && root.getType() == Schema.Type.ARRAY;
    int type = JdbcTypeMapper.mapSchemaToJdbcType(JdbcTypeMapper.innermostElementType(result));
    return type == Types.TIMESTAMP || TemporalValueType.hasTimeZone(result)
        || array && (type == Types.DATE || type == Types.TIME) ? result : null;
  }

  /**
   * Resolves datetime/interval arithmetic declarations against source columns,
   * widening fractional-second precision to the wider of the two operands.
   * Numeric and interval-only arithmetic keep their dedicated resolvers.
   *
   * @param expression
   *          unwrapped projection expression
   * @return scalar datetime declaration, or null for other expressions
   */
  private Schema temporalArithmeticSchema(Expression expression) {
    if (!(expression instanceof BinaryExpression binary)
        || !(binary instanceof Addition) && !(binary instanceof Subtraction)) {
      return null;
    }
    Schema root = JdbcTypeMapper.nonNullSchema(resolvedExpressionSchema(binary));
    if (root == null) {
      return null;
    }
    int type = JdbcTypeMapper.mapSchemaToJdbcType(root);
    return type == Types.DATE || type == Types.TIME || type == Types.TIMESTAMP || type == Types.TIME_WITH_TIMEZONE
        || type == Types.TIMESTAMP_WITH_TIMEZONE ? root : null;
  }

  /**
   * Identifies a top-level MIN or MAX with exactly one argument.
   *
   * @param expression
   *          unwrapped projection expression
   * @return the aggregate's argument, or null for other expressions
   */
  private static Expression extremumArgument(Expression expression) {
    if (expression instanceof net.sf.jsqlparser.expression.Function function
        && ("MIN".equalsIgnoreCase(function.getName()) || "MAX".equalsIgnoreCase(function.getName()))
        && function.getParameters() != null && function.getParameters().size() == 1) {
      return function.getParameters().getFirst();
    }
    return null;
  }

  /**
   * Resolves a declared CAST or cast-style CONVERT using bound source columns.
   *
   * @param column
   *          one-based projection position
   * @return equivalent CAST, or null for other expressions
   */
  CastExpression projectionCast(int column) {
    return CastExpressions.asCast(expressionAtColumn(column), name -> resolveSourceField(new Column(name)) != null);
  }

  @Override
  public String getColumnTypeName(int column) {
    if (isIntervalColumn(column)) {
      return "INTERVAL";
    }
    return java.sql.JDBCType.valueOf(getColumnType(column)).getName();
  }

  /** {@inheritDoc} */
  @Override
  public int getPrecision(int column) {
    NumericType numeric = numericType(column);
    LogicalTypes.Decimal decimal = decimalType(column);
    return NumericType.jdbcPrecision(getColumnType(column),
        numeric != null ? numeric.precision() : decimal == null ? 0 : decimal.getPrecision());
  }

  /** {@inheritDoc} */
  @Override
  public int getScale(int column) {
    NumericType numeric = numericType(column);
    LogicalTypes.Decimal decimal = decimalType(column);
    return numeric != null ? numeric.scale() : decimal == null ? 0 : decimal.getScale();
  }

  /**
   * Resolves the decimal logical type of an explicit cast, a declared scalar
   * projection, or a projected source field.
   *
   * @param column
   *          the one-based output column index
   * @return the decimal type, or null when no decimal bounds are available
   */
  private LogicalTypes.Decimal decimalType(int column) {
    LogicalTypes.Decimal declared = declaredDecimalType(column);
    if (declared != null) {
      return declared;
    }
    if (getColumnType(column) != Types.DECIMAL && getColumnType(column) != Types.NUMERIC) {
      return null;
    }
    Schema declaredValue = JdbcTypeMapper.nonNullSchema(declaredProjectionSchema(column));
    if (declaredValue != null && declaredValue.getLogicalType() instanceof LogicalTypes.Decimal decimal) {
      return decimal;
    }
    Schema.Field field = resolveField(column);
    Schema valueSchema = field == null ? null : JdbcTypeMapper.nonNullSchema(field.schema());
    return valueSchema != null && valueSchema.getLogicalType() instanceof LogicalTypes.Decimal decimal ? decimal : null;
  }

  /**
   * Resolves explicitly declared precision and scale for a decimal cast.
   *
   * @param column
   *          the one-based output column index
   * @return the declared decimal type, or null without an explicit precision
   */
  private LogicalTypes.Decimal declaredDecimalType(int column) {
    CastExpression cast = projectionCast(column);
    return cast == null ? null : DecimalCasts.declaredType(cast);
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public String getColumnClassName(int column) {
    TemporalValueType temporal = temporalType(column);
    if (temporal != null) {
      return temporal.className();
    }
    if (isIntervalColumn(column)) {
      return TemporalInterval.class.getName();
    }
    if (numericType(column) != null) {
      return JdbcTypeMapper.mapJdbcTypeToClassName(getColumnType(column));
    }
    Schema declaration = declaredProjectionSchema(column);
    if (declaration != null) {
      return JdbcTypeMapper.mapSchemaToJavaClassName(declaration);
    }
    if (getColumnType(column) == Types.BOOLEAN) {
      return JdbcTypeMapper.mapJdbcTypeToClassName(getColumnType(column));
    }
    if (projectionCast(column) != null) {
      return Object.class.getName();
    }
    Schema.Field field = resolveField(column);
    if (field != null) {
      return JdbcTypeMapper.mapSchemaToJavaClassName(field.schema());
    }
    String computedClassName = resolveComputedColumnClassName(column);
    if (computedClassName != null) {
      return computedClassName;
    }
    return JdbcTypeMapper.mapJdbcTypeToClassName(getColumnType(column));
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * Parquet repetition is mapped to JDBC nullability using the derived Avro
   * schema: REQUIRED fields are {@link java.sql.ResultSetMetaData#columnNoNulls},
   * OPTIONAL unions and REPEATED arrays are
   * {@link java.sql.ResultSetMetaData#columnNullable}. Scalar subquery columns
   * are always {@link java.sql.ResultSetMetaData#columnNullable} because the SQL
   * standard defines the result as NULL when no row is found. Window COUNT is
   * never nullable; SUM, AVG, MIN, and MAX are nullable because an empty frame
   * returns NULL, independently of the output alias. Other computed columns or
   * missing schema information fall back to
   * {@link java.sql.ResultSetMetaData#columnNullableUnknown}.
   *
   * @param column
   *          the 1-based column index from the result set
   * @return the JDBC nullability constant for the column
   */
  @Override
  public int isNullable(int column) {
    // The SQL standard defines a scalar subquery's value as NULL when the
    // subquery finds no rows, so its projection is always nullable even when
    // its alias matches a non-null outer column.
    if (unwrap(expressionAtColumn(column)) instanceof Select) {
      return columnNullable;
    }
    if (unwrap(expressionAtColumn(column)) instanceof AnalyticExpression analytic
        && NumericExpressionTypes.isAggregate(analytic.getName())) {
      return "COUNT".equalsIgnoreCase(analytic.getName()) ? columnNoNulls : columnNullable;
    }
    Schema.Field field = resolveField(column);
    if (field == null) {
      return columnNullableUnknown;
    }
    Schema fieldSchema = field.schema();
    if (JdbcTypeMapper.isNullable(fieldSchema)) {
      return columnNullable;
    }
    Schema nonNullSchema = JdbcTypeMapper.nonNullSchema(fieldSchema);
    if (nonNullSchema != null && nonNullSchema.getType() == Schema.Type.ARRAY) {
      return columnNullable;
    }
    return columnNoNulls;
  }

  /**
   * Resolve the Avro schema field associated with the supplied column index.
   * Canonical column names are preferred to ensure consistent lookups when joins
   * introduce disambiguated field names.
   *
   * @param column
   *          the 1-based column index from the result set
   * @return the matching {@link Schema.Field}, or {@code null} when the column is
   *         computed
   */
  private Schema.Field resolveField(int column) {
    Expression expression = unwrap(expressionAtColumn(column));
    if (numericType(column) != null && !(expression instanceof Column)
        || expression instanceof Subtraction && resolveComputedColumnType(column) == Types.BIGINT) {
      return null;
    }
    if (schema == null) {
      return null;
    }
    String canonical = canonicalName(column);
    Schema.Field field = fieldBySchemaName(canonical);
    if (field != null) {
      return field;
    }
    return fieldBySchemaName(getColumnLabel(column));
  }

  /**
   * Resolves numeric expressions against source fields independently of aliases.
   *
   * @param column
   *          one-based projection index
   * @return the declared numeric result type, or null
   */
  NumericType numericType(int column) {
    Expression expression = unwrap(expressionAtColumn(column));
    if (expression instanceof Column
        || expression instanceof net.sf.jsqlparser.expression.Function && !ExpressionBranches.isCoalesce(expression)) {
      return null;
    }
    return numericExpressionType(expression);
  }

  /**
   * Resolves a numeric expression using the source column declarations.
   *
   * @param expression
   *          projected expression, including scalar function wrappers
   * @return the numeric declaration, or null when unresolved
   */
  NumericType numericExpressionType(Expression expression) {
    CastExpression cast = CastExpressions.asCast(expression, name -> resolveSourceField(new Column(name)) != null);
    return NumericExpressionTypes.resolve(cast == null ? expression : cast, reference -> {
      Schema.Field field = resolveSourceField(reference);
      return NumericExpressionTypes.numeric(field == null ? null : field.schema());
    }, scalarResultSchemas, scalarNumericTypes);
  }

  /**
   * Resolves the unbounded decimal argument of a top-level MIN or MAX, which the
   * value-schema channel cannot express because unbounded decimals carry no Avro
   * bounds (#320).
   *
   * @param column
   *          one-based output column
   * @return the argument's unbounded decimal type, or null otherwise
   */
  NumericType unboundedExtremumArgumentType(int column) {
    Expression argument = extremumArgument(unwrap(expressionAtColumn(column)));
    if (argument == null) {
      return null;
    }
    NumericType numeric = numericExpressionType(argument);
    if (numeric == null || numeric.jdbcType() != Types.DECIMAL || numeric.precision() != 0) {
      return null;
    }
    return numeric;
  }

  /**
   * Reports the implementation-defined decimal bounds of an exact quotient
   * projection whose operands have declared types, so aggregate division metadata
   * is available independently of returned rows (ISO/IEC 9075-2 6.27 SR 1d,
   * #381). Quotient values keep the scale DECIMAL64 division computes, so these
   * bounds are reporting-only.
   *
   * @param column
   *          one-based output column index
   * @return the quotient's reported decimal bounds, or null when the column is
   *         not a division of two declared numeric expressions
   */
  NumericType divisionReportedType(int column) {
    Expression expression = unwrap(expressionAtColumn(column));
    if (!(expression instanceof BinaryExpression binary)
        || NumericExpressionTypes.operation(expression) != Operation.DIV) {
      return null;
    }
    NumericType left = numericExpressionType(binary.getLeftExpression());
    NumericType right = numericExpressionType(binary.getRightExpression());
    return left == null || right == null ? null : left.divisionReport(right);
  }

  private String canonicalName(int column) {
    return ColumnNameLookup.canonicalName(canonicalNames, physicalNames, labels, column);
  }

  /**
   * Determine the JDBC type for a computed column when no Avro schema field is
   * available, including Boolean predicates, arrays, and analytic functions.
   *
   * @param column
   *          the 1-based column index from the result set
   * @return the resolved {@link java.sql.Types JDBC type}
   */
  private int resolveComputedColumnType(int column) {
    return computedColumnType(unwrap(expressionAtColumn(column)));
  }

  /**
   * Determine the JDBC type of a computed expression when no Avro schema field is
   * available, including Boolean predicates, arrays, scalar subqueries, and
   * analytic functions.
   *
   * @param expression
   *          the computed projection expression
   * @return the resolved {@link java.sql.Types JDBC type}
   */
  private int computedColumnType(Expression expression) {
    if (BooleanExpressions.isBoolean(expression, reference -> {
      Schema.Field field = resolveSourceField(reference);
      return field != null && JdbcTypeMapper.mapSchemaToJdbcType(field.schema()) == Types.BOOLEAN;
    })) {
      return Types.BOOLEAN;
    }
    return switch (expression) {
      case Subtraction subtraction when isDateExpression(subtraction.getLeftExpression())
          && isDateExpression(subtraction.getRightExpression()) ->
        Types.BIGINT;
      case AnalyticExpression analytic -> resolveAnalyticFunctionType(analytic);
      case ArrayConstructor arrayConstructor -> Types.ARRAY;
      case Select select -> isArrayConstructor(unwrap(scalarSubqueryProjection(select))) ? Types.ARRAY : Types.OTHER;
      case net.sf.jsqlparser.expression.Function func when func.getName() != null
          && "ARRAY".equalsIgnoreCase(func.getName()) ->
        Types.ARRAY;
      case null, default -> Types.OTHER;
    };
  }

  /**
   * Determines whether an expression constructs an array independently of any
   * table data, i.e. an {@code ARRAY[...]} constructor or an {@code ARRAY(...)}
   * function. Scalar subquery projections are classified only when they build
   * such a constructor, so inner column references are never resolved against the
   * outer query's schema.
   *
   * @param expression
   *          projection expression to inspect (may be {@code null})
   * @return {@code true} when the expression is an array constructor
   */
  private static boolean isArrayConstructor(Expression expression) {
    return expression instanceof ArrayConstructor || expression instanceof net.sf.jsqlparser.expression.Function func
        && func.getName() != null && "ARRAY".equalsIgnoreCase(func.getName());
  }

  /**
   * Extracts the first projected expression of a scalar subquery, unwrapping
   * parentheses and set operations.
   *
   * @param select
   *          the subquery to inspect
   * @return the first projection expression, or {@code null} when the shape is
   *         unsupported or projects nothing
   */
  private static Expression scalarSubqueryProjection(Select select) {
    Select unwrapped = select;
    while (unwrapped instanceof net.sf.jsqlparser.statement.select.ParenthesedSelect parenthesed) {
      unwrapped = parenthesed.getSelect();
    }
    if (unwrapped instanceof net.sf.jsqlparser.statement.select.SetOperationList set && !set.getSelects().isEmpty()) {
      unwrapped = set.getSelects().getFirst();
    }
    if (!(unwrapped instanceof net.sf.jsqlparser.statement.select.PlainSelect plain)
        || plain.getSelectItems().isEmpty()) {
      return null;
    }
    return plain.getSelectItems().getFirst().getExpression();
  }

  /**
   * Recognizes DATE operands without evaluating row values.
   *
   * @param expression
   *          operand expression
   * @return whether its declared type is DATE
   */
  private boolean isDateExpression(Expression expression) {
    if (expression instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      return isDateExpression(list.getFirst());
    }
    if (expression instanceof TimeKeyExpression key) {
      return "CURRENT_DATE".equalsIgnoreCase(key.getStringValue())
          || "CURRENT_DATE()".equalsIgnoreCase(key.getStringValue());
    }
    if (expression instanceof net.sf.jsqlparser.expression.Function function) {
      return "CURRENT_DATE".equalsIgnoreCase(function.getName());
    }
    if (expression instanceof DateValue) {
      return true;
    }
    if (expression instanceof DateTimeLiteralExpression literal) {
      return literal.getType() == DateTimeLiteralExpression.DateTime.DATE;
    }
    if (expression instanceof CastExpression cast) {
      return cast.getColDataType() != null && "DATE".equalsIgnoreCase(cast.getColDataType().getDataType());
    }
    if (expression instanceof Column column) {
      Schema.Field field = resolveSourceField(column);
      return field != null && JdbcTypeMapper.mapSchemaToJdbcType(field.schema()) == Types.DATE;
    }
    return false;
  }

  private String resolveComputedColumnClassName(int column) {
    return computedColumnClassName(unwrap(expressionAtColumn(column)));
  }

  /**
   * Resolve the Java class name of a computed expression when no Avro schema
   * field is available, deriving scalar subqueries from their projection.
   *
   * @param expression
   *          the computed projection expression
   * @return the fully qualified class name, or {@code null} when it cannot be
   *         determined
   */
  private String computedColumnClassName(Expression expression) {
    return switch (expression) {
      case AnalyticExpression analytic -> resolveAnalyticFunctionClassName(analytic);
      case ArrayConstructor arrayConstructor -> Object[].class.getName();
      case Select select ->
        isArrayConstructor(unwrap(scalarSubqueryProjection(select))) ? Object[].class.getName() : null;
      case net.sf.jsqlparser.expression.Function func when func.getName() != null
          && "ARRAY".equalsIgnoreCase(func.getName()) ->
        Object[].class.getName();
      case null, default -> null;
    };
  }

  /**
   * Removes single-expression parentheses for type recognition.
   *
   * @param expression
   *          expression to inspect
   * @return the enclosed expression, or the original expression
   */
  private static Expression unwrap(Expression expression) {
    return se.alipsa.jparq.engine.ExpressionEvaluator.unwrapParenthesis(expression);
  }

  private Expression expressionAtColumn(int column) {
    if (expressions == null || expressions.isEmpty()) {
      return null;
    }
    int index = column - 1;
    if (index < 0 || index >= expressions.size()) {
      return null;
    }
    return expressions.get(index);
  }

  /**
   * Resolve the JDBC type returned by an analytic window function.
   *
   * @param analytic
   *          the analytic expression describing the computed column
   * @return the JDBC type reported for the analytic function
   */
  private int resolveAnalyticFunctionType(AnalyticExpression analytic) {
    String functionName = analytic.getName();
    if (functionName == null) {
      return Types.OTHER;
    }
    String normalizedFunction = functionName.toUpperCase(Locale.ROOT);
    return switch (normalizedFunction) {
      case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE" -> Types.BIGINT;
      case "PERCENT_RANK", "CUME_DIST" -> Types.DOUBLE;
      case "LAG", "LEAD" -> resolveNavigationResultType(analytic);
      default -> Types.OTHER;
    };
  }

  private String resolveAnalyticFunctionClassName(AnalyticExpression analytic) {
    String functionName = analytic.getName();
    if (functionName == null) {
      return null;
    }
    String normalizedFunction = functionName.toUpperCase(Locale.ROOT);
    return switch (normalizedFunction) {
      case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE" -> Long.class.getName();
      case "PERCENT_RANK", "CUME_DIST" -> Double.class.getName();
      case "LAG", "LEAD" -> resolveNavigationResultClassName(analytic);
      default -> null;
    };
  }

  /**
   * Resolve the JDBC type for navigation analytic functions such as {@code LAG}
   * and {@code LEAD} based on the referenced column.
   *
   * @param analytic
   *          the analytic expression describing the navigation function
   * @return the JDBC type of the referenced column, or {@link Types#OTHER} when
   *         it cannot be determined
   */
  private int resolveNavigationResultType(AnalyticExpression analytic) {
    if (schema == null) {
      return Types.OTHER;
    }
    Expression argument = analytic.getExpression();
    if (!(argument instanceof Column lagColumn)) {
      return Types.OTHER;
    }
    Schema.Field baseField = resolveSourceField(lagColumn);
    if (baseField == null) {
      return Types.OTHER;
    }
    return JdbcTypeMapper.mapSchemaToJdbcType(baseField.schema());
  }

  private String resolveNavigationResultClassName(AnalyticExpression analytic) {
    if (schema == null) {
      return null;
    }
    Expression argument = analytic.getExpression();
    if (!(argument instanceof Column lagColumn)) {
      return null;
    }
    Schema.Field baseField = resolveSourceField(lagColumn);
    if (baseField == null) {
      return null;
    }
    return JdbcTypeMapper.mapSchemaToJavaClassName(baseField.schema());
  }

  /**
   * Resolves a source reference without consulting result labels. Unknown or
   * ambiguous references cannot establish a computed expression's type.
   *
   * @param column
   *          qualified or unqualified source column
   * @return the source field, or {@code null} when resolution is uncertain
   */
  private Schema.Field resolveSourceField(Column column) {
    if (schema == null || column == null || column.getColumnName() == null || column.getColumnName().isBlank()) {
      return null;
    }
    String name = column.getColumnName();
    String qualifier = column.getTable() == null ? null : column.getTable().getName();
    if (sourceMappings != null && (!sourceMappings.qualifierColumnMapping().isEmpty()
        || !sourceMappings.unqualifiedColumnMapping().isEmpty())) {
      try {
        String canonical = ColumnMappingUtil.canonicalFieldName(qualifier, name,
            sourceMappings.qualifierColumnMapping(), sourceMappings.unqualifiedColumnMapping(), Map.of());
        return fieldBySchemaName(canonical);
      } catch (IllegalArgumentException unresolved) {
        return null;
      }
    }
    Identifier owner = Identifier.of(qualifier);
    if (owner != null) {
      return fieldBySchemaName(owner.text() + "__" + Identifier.of(name).text());
    }
    return fieldBySchemaName(name);
  }

  private Schema.Field fieldBySchemaName(String name) {
    if (schema == null || name == null) {
      return null;
    }
    Schema.Field field = schemaFieldLookup.get(ColumnNameLookup.normalizeKey(name));
    if (field != null) {
      return field;
    }
    return schema.getField(name);
  }

  private Map<String, Schema.Field> buildSchemaFieldLookup(Schema sourceSchema) {
    if (sourceSchema == null) {
      return Map.of();
    }
    Map<String, Schema.Field> map = new LinkedHashMap<>();
    for (Schema.Field field : sourceSchema.getFields()) {
      String key = ColumnNameLookup.normalizeKey(field.name());
      if (!key.isEmpty()) {
        map.putIfAbsent(key, field);
      }
    }
    return Collections.unmodifiableMap(map);
  }

}
