package se.alipsa.jparq.engine;

import static se.alipsa.jparq.engine.SqlExceptions.syntaxFailure;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.JDBCType;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.ArrayConstructor;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.CollateExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.ExtractExpression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.IntervalExpression;
import net.sf.jsqlparser.expression.JsonFunction;
import net.sf.jsqlparser.expression.JsonFunctionExpression;
import net.sf.jsqlparser.expression.JsonFunctionType;
import net.sf.jsqlparser.expression.JsonKeyValuePair;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TranscodingFunction;
import net.sf.jsqlparser.expression.TrimFunction;
import net.sf.jsqlparser.expression.WhenClause;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Concat;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.arithmetic.Modulo;
import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.create.table.ColDataType;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.engine.TemporalOperands.Elements;
import se.alipsa.jparq.engine.TemporalOperands.Operand;
import se.alipsa.jparq.engine.function.AggregateFunctions;
import se.alipsa.jparq.engine.function.ArrayFunctions;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.engine.function.FunctionSupport;
import se.alipsa.jparq.engine.function.JsonFunctions;
import se.alipsa.jparq.engine.function.StringFunctions;
import se.alipsa.jparq.engine.window.WindowState;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.LiteralConverter;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.helper.TemporalValueType;

/**
 * Evaluates SELECT-list expressions (e.g. computed columns, {@code CASE}
 * expressions and supported SQL functions such as {@code COALESCE},
 * {@code CAST}, and SQL numeric functions) against a {@link GenericRecord}.
 */
public final class ValueExpressionEvaluator {

  private final Map<String, Schema> fieldSchemas;
  private final Map<Expression, NumericType> numericTypes = new IdentityHashMap<>();
  private final Map<Expression, Optional<Schema>> intervalTypes = new IdentityHashMap<>();
  private final Map<Expression, Optional<Schema>> valueSchemas = new IdentityHashMap<>();
  private final Map<CastExpression, Optional<DateTimeFunctions.BinaryCast>> binaryCasts = new IdentityHashMap<>();
  private final Map<CastExpression, Optional<IntervalCasts.Converter>> intervalCasts = new IdentityHashMap<>();
  private final Map<CastExpression, Boolean> characterCastTargets = new IdentityHashMap<>();
  private final Map<TranscodingFunction, CastExpression> convertCasts = new IdentityHashMap<>();
  private final Map<String, String> caseInsensitiveIndex;
  private final Schema schema;
  private final SubqueryExecutor subqueryExecutor;
  private final List<String> outerQualifiers;
  private final Map<String, Map<String, String>> qualifierColumnMapping;
  private final Map<String, String> unqualifiedColumnMapping;
  private final Map<String, Map<String, String>> correlationContext;
  private final Map<String, Map<String, String>> effectiveQualifierMapping;
  private final WindowState windowState;
  private final FunctionSupport functionSupport;
  private ExpressionEvaluator conditionEvaluator;
  /** Branch decoder retained across rows so JSON validation stays enabled. */
  private final BiFunction<Expression, GenericRecord, Object> jsonBranchOperand = (branch,
      row) -> declaredOperand(branch, row, true);
  /** Branch decoder retained across rows for engine-value evaluation. */
  private final BiFunction<Expression, GenericRecord, Object> engineBranchOperand = (branch,
      row) -> declaredOperand(branch, row, false);

  /**
   * Create an evaluator bound to the supplied Avro {@link Schema}.
   *
   * @param schema
   *          the Avro schema describing the available columns
   */
  public ValueExpressionEvaluator(Schema schema) {
    this(schema, null, CorrelationMappings.empty(), WindowState.empty());
  }

  /**
   * Create an evaluator bound to the supplied Avro {@link Schema} with optional
   * subquery execution support.
   *
   * @param schema
   *          the Avro schema describing the available columns
   * @param subqueryExecutor
   *          executor used for scalar subqueries (may be {@code null})
   */
  public ValueExpressionEvaluator(Schema schema, SubqueryExecutor subqueryExecutor) {
    this(schema, subqueryExecutor, CorrelationMappings.empty(), WindowState.empty());
  }

  /**
   * Create an evaluator bound to the supplied Avro {@link Schema} with optional
   * subquery execution support and correlated outer qualifiers.
   *
   * @param schema
   *          the Avro schema describing the available columns
   * @param subqueryExecutor
   *          executor used for scalar subqueries (may be {@code null})
   * @param outerQualifiers
   *          table names or aliases that belong to the outer query scope
   * @param qualifierColumnMapping
   *          mapping of qualifier (table/alias) to canonical column names used
   *          when resolving {@link Column} references inside expressions (may be
   *          {@code null})
   * @param unqualifiedColumnMapping
   *          mapping of unqualified column names to canonical names for
   *          expressions referencing columns that are unique across all tables
   *          (may be {@code null})
   */
  public ValueExpressionEvaluator(Schema schema, SubqueryExecutor subqueryExecutor, List<String> outerQualifiers,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping) {
    this(schema, subqueryExecutor,
        CorrelationMappings.of(outerQualifiers, qualifierColumnMapping, unqualifiedColumnMapping), WindowState.empty());
  }

  /**
   * Create an evaluator bound to the supplied Avro {@link Schema} with optional
   * subquery execution support, correlated outer qualifiers, and precomputed
   * analytic window state.
   *
   * @param schema
   *          the Avro schema describing the available columns
   * @param subqueryExecutor
   *          executor used for scalar subqueries (may be {@code null})
   * @param mappings
   *          correlation-related mappings for resolving qualified and unqualified
   *          column references
   * @param windowState
   *          precomputed analytic function results available to projection
   *          expressions
   */
  public ValueExpressionEvaluator(Schema schema, SubqueryExecutor subqueryExecutor, CorrelationMappings mappings,
      WindowState windowState) {
    Map<String, Schema> fs = new HashMap<>();
    Map<String, String> ci = MaterializedNames.lookupIndex(schema);
    for (Schema.Field f : schema.getFields()) {
      fs.put(f.name(), f.schema());
    }
    this.fieldSchemas = Map.copyOf(fs);
    this.caseInsensitiveIndex = Map.copyOf(ci);
    this.schema = schema;
    this.subqueryExecutor = subqueryExecutor;
    this.outerQualifiers = mappings.outerQualifiers() == null ? List.of() : List.copyOf(mappings.outerQualifiers());
    this.qualifierColumnMapping = ColumnMappingUtil.normaliseQualifierMapping(mappings.qualifierColumnMapping());
    this.unqualifiedColumnMapping = ColumnMappingUtil.normaliseUnqualifiedMapping(mappings.unqualifiedColumnMapping());
    Map<String, Map<String, String>> ctx = mappings.correlationContext() == null
        ? Map.of()
        : mappings.correlationContext();
    this.correlationContext = ColumnMappingUtil.normaliseQualifierMapping(ctx);
    this.effectiveQualifierMapping = mergeQualifierMappings(this.qualifierColumnMapping, this.correlationContext);
    this.windowState = windowState == null ? WindowState.empty() : windowState;
    this.functionSupport = new FunctionSupport(subqueryExecutor, correlationQualifiers(), correlationColumns(),
        this.correlationContext, this::resolveCorrelatedValue, this::evalInternal, this::evalOperand);
  }

  /**
   * Create an evaluator bound to the supplied Avro {@link Schema} with optional
   * subquery execution support, correlated outer qualifiers, and precomputed
   * analytic window state.
   *
   * @param schema
   *          the Avro schema describing the available columns
   * @param subqueryExecutor
   *          executor used for scalar subqueries (may be {@code null})
   * @param outerQualifiers
   *          table names or aliases that belong to the outer query scope
   * @param qualifierColumnMapping
   *          mapping of qualifier (table/alias) to canonical column names used
   *          when resolving {@link Column} references inside expressions (may be
   *          {@code null})
   * @param unqualifiedColumnMapping
   *          mapping of unqualified column names to canonical names for
   *          expressions referencing columns that are unique across all tables
   *          (may be {@code null})
   * @param correlationContext
   *          qualifier-aware correlation context used to resolve correlated
   *          columns in subqueries. This context is built from projection labels
   *          and canonical column names so that scalar and EXISTS subqueries can
   *          reference outer aliases even when they differ from the underlying
   *          field names.
   * @param windowState
   *          precomputed analytic function results available to projection
   *          expressions
   * @deprecated Use
   *             {@link #ValueExpressionEvaluator(Schema, SubqueryExecutor, CorrelationMappings, WindowState)}
   *             instead
   */
  @Deprecated(since = "0.6.0", forRemoval = true)
  public ValueExpressionEvaluator(Schema schema, SubqueryExecutor subqueryExecutor, List<String> outerQualifiers,
      Map<String, Map<String, String>> qualifierColumnMapping, Map<String, String> unqualifiedColumnMapping,
      Map<String, Map<String, String>> correlationContext, WindowState windowState) {
    this(schema, subqueryExecutor,
        new CorrelationMappings(outerQualifiers, qualifierColumnMapping, unqualifiedColumnMapping, correlationContext),
        windowState);
  }

  /**
   * Evaluate a projection expression and return the resulting value.
   *
   * @param expression
   *          the expression to evaluate
   * @param record
   *          the current {@link GenericRecord}
   * @return the computed value (may be {@code null})
   * @throws IllegalArgumentException
   *           if an expression is unsupported or a unary sign has an invalid
   *           operand; the cause carries SQLState 42000 for unsupported types or
   *           expressions, 22018 for numeric conversion failures, or 22003 for
   *           BIGINT overflow
   */
  public Object eval(Expression expression, GenericRecord record) {
    return evalInternal(ExpressionEvaluator.unwrapParenthesis(expression), record);
  }

  /**
   * Evaluates a value while retaining temporal source metadata for predicates.
   *
   * @param expression
   *          value expression
   * @param record
   *          current row
   * @return engine value and its temporal declaration
   * @throws IllegalArgumentException
   *           if evaluation or temporal conversion fails
   */
  public Operand evalOperand(Expression expression, GenericRecord record) {
    Operand source = declaredOperand(expression, record, false);
    if (ExpressionEvaluator.unwrapParenthesis(expression) instanceof TimeKeyExpression
        && source.value() instanceof LocalDateTime) {
      return new Operand(source.value(), TemporalValueType.LOCAL_TIMESTAMP.schema());
    }
    return new Operand(source.engineValue(), source.declaration());
  }

  /**
   * Retains original local fields when a predicate will promote them to an
   * offset.
   *
   * @param expression
   *          predicate operand
   * @param record
   *          current row
   * @return value and declaration suitable for source-aware comparisons
   */
  public Operand evalPredicateOperand(Expression expression, GenericRecord record) {
    Operand source = declaredOperand(expression, record, false);
    Schema declaration = JdbcTypeMapper.nonNullSchema(source.declaration());
    if (source.value() instanceof LocalDateTime && declaration != null && AvroCoercions.isLocalTimestamp(declaration)) {
      return source;
    }
    if (ExpressionEvaluator.unwrapParenthesis(expression) instanceof TimeKeyExpression
        && source.value() instanceof LocalDateTime) {
      return new Operand(source.value(), TemporalValueType.LOCAL_TIMESTAMP.schema());
    }
    return new Operand(source.engineValue(), source.declaration());
  }

  /**
   * Attaches source metadata to an already evaluated grouping operand. Physical
   * column bindings retain decoded local fields without reevaluating expressions.
   *
   * @param expression
   *          evaluated expression
   * @param value
   *          ordinary engine value
   * @param record
   *          source row
   * @return original source fields and declaration
   */
  public Operand sourceOperand(Expression expression, Object value, GenericRecord record) {
    Expression shape = ExpressionEvaluator.unwrapParenthesis(expression);
    Schema declaration = valueSchema(shape);
    Schema leaf = JdbcTypeMapper.innermostElementType(declaration);
    if (shape instanceof Column column && SqlExpressionNormalizer.timeKeyword(column) == null && leaf != null
        && AvroCoercions.isLocalTimestamp(leaf)) {
      return correlatedOperand(resolveColumnName(column), record);
    }
    return new Operand(value, declaration);
  }

  /**
   * Evaluates an aggregate input once, retaining original column fields and its
   * declaration. Computed expressions keep their ordinary engine semantics.
   *
   * @param expression
   *          aggregate input expression
   * @param record
   *          source row
   * @return evaluated source fields and declaration
   * @throws IllegalArgumentException
   *           if expression evaluation or column resolution fails
   */
  public Operand sourceOperand(Expression expression, GenericRecord record) {
    Expression shape = ExpressionEvaluator.unwrapParenthesis(expression);
    if (shape instanceof Column column && SqlExpressionNormalizer.timeKeyword(column) == null) {
      return correlatedOperand(resolveColumnName(column), record);
    }
    return new Operand(eval(shape, record), valueSchema(shape));
  }

  /**
   * Evaluates a selected LAG/LEAD default in the value expression's SQL type.
   * Timestamp sources retain their storage provenance when they already have that
   * SQL type, so local defaults are not mistaken for stored UTC instants.
   *
   * @param valueExpression
   *          window value expression
   * @param defaultExpression
   *          selected default, or null for the implicit NULL
   * @param record
   *          current row
   * @return converted default with its source declaration
   * @throws IllegalArgumentException
   *           if the default cannot be converted
   */
  public Operand navigationDefault(Expression valueExpression, Expression defaultExpression, GenericRecord record) {
    Schema target = valueSchema(valueExpression);
    if (defaultExpression == null) {
      return new Operand(null, target);
    }
    Operand source = sourceOperand(defaultExpression, record);
    if (target == null || source.value() == null) {
      return source;
    }
    int type = JdbcTypeMapper.mapSchemaToJdbcType(target);
    NumericType numeric = numericType(valueExpression);
    if (numeric != null) {
      try {
        Object value = source.engineValue();
        if (numeric.jdbcType() != Types.DECIMAL) {
          NumericCastTarget numericTarget = NumericCastTarget.fromJdbcType(numeric.jdbcType());
          return new Operand(NumericCasts.convert(value, numericTarget, numericTarget.name()), target);
        }
        return new Operand(
            numeric.convert(NumericCasts.toBigDecimal(value).setScale(numeric.scale(), RoundingMode.DOWN)), target);
      } catch (SQLException failure) {
        throw new IllegalArgumentException("Cannot convert navigation default", failure);
      }
    }
    TemporalValueType temporal = TemporalValueType.fromSchema(target);
    if (temporal == TemporalValueType.OFFSET_TIMESTAMP || temporal == TemporalValueType.OFFSET_TIME) {
      return TemporalOperands.promote(source, target);
    }
    Object value = source.engineValue();
    if (type == JdbcTypeMapper.mapSchemaToJdbcType(source.declaration())
        && (temporal == null || value.getClass().getName().equals(temporal.className()))) {
      return source;
    }
    var cast = new CastExpression();
    var dataType = new ColDataType();
    dataType.setDataType(JDBCType.valueOf(type).getName());
    cast.setColDataType(dataType);
    Object converted = DateTimeFunctions.castLiteral(cast, value);
    if (temporal == TemporalValueType.LOCAL_TIMESTAMP || temporal == TemporalValueType.LOCAL_TIME) {
      converted = temporal.normalize(converted);
    }
    Schema declaration = type == Types.TIMESTAMP && AvroCoercions.utcTimestamp(target)
        && !(value instanceof OffsetDateTime) ? TemporalValueType.JDBC_LOCAL_TIMESTAMP.schema() : target;
    return new Operand(converted, declaration);
  }

  /**
   * Applies the expression's common interval declaration after lazy evaluation.
   *
   * @param expression
   *          expression whose result type is known independently of its branch
   * @param record
   *          current input row
   * @return computed value with the expression's common interval declaration
   */
  private Object evalInternal(Expression expression, GenericRecord record) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    Object value = evalUnconverted(unwrapped, record);
    if (value instanceof TemporalInterval interval) {
      Schema declaration = intervalSchema(unwrapped);
      return declaration == null ? interval : se.alipsa.jparq.helper.IntervalType.project(interval, declaration);
    }
    return value;
  }

  /**
   * Resolves a common interval declaration once for an expression.
   *
   * @param expression
   *          interval expression
   * @return declaration, or null when unknown
   */
  private Schema intervalSchema(Expression expression) {
    return intervalTypes
        .computeIfAbsent(expression, shape -> Optional.ofNullable(IntervalExpressionTypes.resolve(shape, column -> {
          try {
            String name = resolveColumnName(column);
            return name == null ? null : fieldSchemas.get(name);
          } catch (IllegalArgumentException unresolved) {
            return null;
          }
        }, select -> subqueryExecutor == null ? null : subqueryExecutor.projectionSchema(select)))).orElse(null);
  }

  /**
   * Evaluates an interval value expression: the operand is evaluated against the
   * current row and interpreted in the declared single-field unit. A declared
   * fractional-second precision truncates the amount to the declared digits,
   * matching the standard's numeric-to-interval conversion.
   *
   * @param interval
   *          the interval expression with an expression operand
   * @param record
   *          the current input row
   * @return the interval value, or null for a null operand
   * @throws IllegalArgumentException
   *           carrying SQLState 0A000 when the declared unit is unsupported or
   *           compound, SQLState 42000 when the operand is a known nonnumeric
   *           expression, SQLState 22018 when the evaluated operand is not
   *           numeric, SQLState 22003 when the amount cannot be represented or an
   *           approximate SECOND operand is not finite, and SQLState 22007 when a
   *           fractional amount is given for a whole-number field
   */
  private Object evaluateIntervalExpression(IntervalExpression interval, GenericRecord record) {
    DateTimeFunctions.IntervalOperand operand = DateTimeFunctions.intervalOperand(interval);
    Object value = evalInternal(operand.operand(), record);
    if (value == null) {
      return null;
    }
    BigDecimal amount = operandAmount(value, operand.qualifier());
    Integer precision = operand.declaredPrecision();
    if (precision != null && operand.qualifier() == IntervalQualifier.SECOND && amount.scale() > precision) {
      amount = amount.setScale(precision, RoundingMode.DOWN);
    }
    try {
      TemporalInterval result = TemporalInterval.ofAmount(amount, operand.qualifier());
      return precision == null ? result : result.withFractionalPrecision(precision);
    } catch (ArithmeticException | IllegalArgumentException failure) {
      String message = "Invalid INTERVAL value: " + SqlExceptions.diagnosticValue(value) + ": " + failure.getMessage();
      SQLException classified = failure instanceof ArithmeticException
          ? new SQLDataException(message, "22003", failure)
          : new SQLDataException(message, "22007", failure);
      throw new IllegalArgumentException(message, classified);
    }
  }

  /**
   * Converts the evaluated operand to a numeric amount. Approximate SECOND values
   * are rounded to nanosecond precision, since binary noise in a double must not
   * make an otherwise representable amount fail; whole-number units interpret the
   * raw value so near-integers stay fractional. Other non-numeric values are
   * rejected.
   *
   * @param value
   *          the evaluated operand, not null
   * @param unit
   *          the declared interval unit
   * @return the numeric amount
   * @throws IllegalArgumentException
   *           carrying SQLState 22003 when a double or float is not finite, or
   *           SQLState 22018 when the value is not numeric
   */
  private static BigDecimal operandAmount(Object value, IntervalQualifier unit) {
    if (value instanceof Double doubleValue && !Double.isFinite(doubleValue)
        || value instanceof Float floatValue && !Float.isFinite(floatValue)) {
      String message = "Invalid INTERVAL value: " + SqlExceptions.diagnosticValue(value) + ": value is not finite";
      throw new IllegalArgumentException(message, new SQLDataException(message, "22003", null));
    }
    if (!(value instanceof Number)) {
      String message = "Invalid INTERVAL value: " + SqlExceptions.diagnosticValue(value) + ": operand is not numeric";
      throw new IllegalArgumentException(message, new SQLDataException(message, "22018", null));
    }
    BigDecimal amount = NumericCasts.toBigDecimal(value);
    if (unit == IntervalQualifier.SECOND && (value instanceof Double || value instanceof Float)) {
      amount = amount.setScale(9, RoundingMode.HALF_UP);
    }
    return amount;
  }

  private Object evalUnconverted(Expression expression, GenericRecord record) {
    if (expression instanceof ParenthesedExpressionList<?> pel) {
      int n = pel.size();
      if (n == 0) {
        return null;
      }
      if (n == 1) {
        return evalInternal(pel.getFirst(), record);
      }
      List<Object> vals = new ArrayList<>(n);
      for (Expression e : pel) {
        vals.add(evalInternal(e, record));
      }
      return vals;
    }

    if (expression instanceof CaseExpression caseExpr) {
      Schema declaration = valueSchema(caseExpr);
      if (declaration != null && TemporalOperands.timestampResult(declaration)) {
        return declaredOperand(caseExpr, record, false).engineValue();
      }
      return numericBranch(caseExpr, evaluateCase(caseExpr, record), "CASE");
    }

    if (expression instanceof TimeKeyExpression tk) {
      return DateTimeFunctions.evaluateTimeKey(tk);
    }
    if (expression instanceof CastExpression cast) {
      return evaluateCastOperand(cast, record);
    }
    if (expression instanceof SignedExpression se) {
      return LiteralConverter.applySign(evalInternal(se.getExpression(), record), se);
    }
    if (expression instanceof Concat concat) {
      return concatenate(concat.getLeftExpression(), concat.getRightExpression(), record);
    }
    if (expression instanceof Addition add) {
      return arithmetic(add.getLeftExpression(), add.getRightExpression(), record, Operation.ADD);
    }
    if (expression instanceof Subtraction sub) {
      return arithmetic(sub.getLeftExpression(), sub.getRightExpression(), record, Operation.SUB);
    }
    if (expression instanceof Multiplication mul) {
      return arithmetic(mul.getLeftExpression(), mul.getRightExpression(), record, Operation.MUL);
    }
    if (expression instanceof Division div) {
      return arithmetic(div.getLeftExpression(), div.getRightExpression(), record, Operation.DIV);
    }
    if (expression instanceof Modulo mod) {
      return arithmetic(mod.getLeftExpression(), mod.getRightExpression(), record, Operation.MOD);
    }
    if (expression instanceof Column col) {
      // Direct evaluator callers can supply raw JSqlParser expressions without
      // statement normalization. Apply the same keyword conversion for them.
      TimeKeyExpression tk = SqlExpressionNormalizer.timeKeyword(col);
      if (tk != null) {
        return DateTimeFunctions.evaluateTimeKey(tk);
      }
      return columnValue(col, record);
    }
    if (expression instanceof ExtractExpression extract) {
      Object value = evalInternal(extract.getExpression(), record);
      return numericBranch(extract, DateTimeFunctions.extract(extract.getName(), value), "EXTRACT");
    }
    if (expression instanceof IntervalExpression interval) {
      if (interval.getExpression() == null) {
        return DateTimeFunctions.toInterval(interval);
      }
      return evaluateIntervalExpression(interval, record);
    }
    if (expression instanceof TrimFunction trim) {
      return functionSupport.evaluate(trim, record);
    }
    if (expression instanceof CollateExpression collate) {
      return evalInternal(collate.getLeftExpression(), record);
    }
    if (expression instanceof ArrayConstructor array) {
      Schema declaration = valueSchema(array);
      if (declaration != null && TemporalOperands.offsetArray(declaration)) {
        return declaredOperand(array, record, false).engineValue();
      }
      return functionSupport.evaluate(array, record);
    }
    if (BooleanExpressions.isPredicate(expression)) {
      return conditionEvaluator(record).evalTruth(expression, record);
    }
    if (expression instanceof JsonFunction json) {
      return evaluateJsonFunction(json, record);
    }
    if (expression instanceof TranscodingFunction convert) {
      return evaluateConvert(convert, record);
    }
    if (expression instanceof Function func) {
      if (func.getName() != null && "INTERVAL".equalsIgnoreCase(func.getName())) {
        // jsqlparser renders INTERVAL (expression) with a non-interval unit as
        // a bare function, so the unit can never be resolved.
        String message = "Unsupported interval expression operand: " + SqlExceptions.describe(func);
        throw SqlExceptions.unsupportedFeature(message);
      }
      if (ExpressionBranches.isCoalesce(func)) {
        Schema declaration = valueSchema(func);
        if (declaration != null && TemporalOperands.timestampResult(declaration)) {
          return declaredOperand(func, record, false).engineValue();
        }
        return numericBranch(func, functionSupport.evaluate(func, record), "COALESCE");
      }
      if (ArrayExpressionSchemas.isArrayConstructor(func)) {
        Schema declaration = valueSchema(func);
        if (declaration != null && TemporalOperands.offsetArray(declaration)) {
          return declaredOperand(func, record, false).engineValue();
        }
      }
      return functionSupport.evaluate(func, record);
    }
    if (expression instanceof AnalyticExpression analytic) {
      return evaluateAnalytic(analytic, record);
    }
    if (expression instanceof Select subSelect) {
      return evaluateScalarSubquery(subSelect, record);
    }
    if (LiteralConverter.isLiteral(expression)) {
      return LiteralConverter.toLiteral(expression);
    }
    throw syntaxFailure("Unsupported expression: " + SqlExceptions.describe(expression));
  }

  private Object evaluateConvert(TranscodingFunction convert, GenericRecord record) {
    if (convert.isTranscodeStyle()) {
      Object value = evalInternal(convert.getExpression(), record);
      return StringFunctions.convertCharset(value, convert.getTranscodingName());
    }
    CastExpression cast = convertCasts.computeIfAbsent(convert, this::convertCast);
    return evaluateCastOperand(cast, record);
  }

  /**
   * Applies source-aware promotion for casts to offset datetime types.
   *
   * @param cast
   *          target cast expression
   * @param record
   *          current input row
   * @return converted value, possibly null
   * @throws IllegalArgumentException
   *           if the source cannot be converted to the target type
   */
  private Object evaluateCastOperand(CastExpression cast, GenericRecord record) {
    Schema target = valueSchema(cast);
    TemporalValueType temporal = TemporalValueType.fromSchema(target);
    if (temporal == TemporalValueType.OFFSET_TIMESTAMP || temporal == TemporalValueType.OFFSET_TIME) {
      Operand source = declaredOperand(cast.getLeftExpression(), record, false);
      if (temporal == TemporalValueType.OFFSET_TIME && (source.value() instanceof Timestamp
          || source.value() instanceof LocalDateTime || source.value() instanceof OffsetDateTime)) {
        OffsetDateTime timestamp = (OffsetDateTime) TemporalOperands
            .promote(source, TemporalValueType.OFFSET_TIMESTAMP.schema()).engineValue();
        source = new Operand(timestamp.toOffsetTime(), TemporalValueType.OFFSET_TIME.schema());
      }
      boolean compatible = temporal == TemporalValueType.OFFSET_TIMESTAMP
          ? source.value() instanceof Timestamp || source.value() instanceof LocalDateTime
              || source.value() instanceof OffsetDateTime
          : source.value() instanceof Time || source.value() instanceof LocalTime
              || source.value() instanceof OffsetTime;
      if (source.value() != null && !compatible) {
        source = new Operand(evaluateCast(cast, source.value()), null);
      }
      Object promoted = TemporalOperands.promote(source, target).engineValue();
      if (promoted instanceof OffsetDateTime timestamp) {
        return timestamp.withNano(DateTimeFunctions.castFractionalNanos(cast, timestamp.getNano(), 6));
      }
      if (promoted instanceof OffsetTime time) {
        return time.withNano(DateTimeFunctions.castFractionalNanos(cast, time.getNano(), 0));
      }
      return promoted;
    }
    Object value = evalInternal(cast.getLeftExpression(), record);
    // Only time values consume a source precision; gating on the value shape
    // keeps every other character cast free of declaration lookups, and the
    // answer is cached per cast expression for the time values that remain.
    boolean timeValue = value instanceof Time || value instanceof LocalTime || value instanceof OffsetTime;
    return evaluateCast(cast, value,
        timeValue && characterCastTarget(cast) ? characterTimePrecision(cast, value) : null);
  }

  /**
   * Identifies CAST targets whose converted value is character text, the only
   * targets that consume the source TIME precision fixing the fraction digit
   * count of the text. The answer is cached per cast expression, the same way the
   * binary and interval casts are, so repeated rows do not re-parse the target
   * type name.
   *
   * @param cast
   *          cast expression
   * @return whether the target is a character type
   */
  private boolean characterCastTarget(CastExpression cast) {
    return characterCastTargets.computeIfAbsent(cast, ValueExpressionEvaluator::isCharacterCastTarget);
  }

  /**
   * Determines whether a CAST target declares a character type whose converted
   * value is character text.
   *
   * @param cast
   *          cast expression
   * @return whether the target is a character type
   */
  private static boolean isCharacterCastTarget(CastExpression cast) {
    ColDataType type = cast.getColDataType();
    if (type == null) {
      return false;
    }
    JDBCType declared = ScalarExpressionSchemas.declaredJdbcType(type.getDataType());
    return declared != null && (JdbcTypeMapper.isCharacterType(declared.getVendorTypeNumber())
        || declared == JDBCType.CLOB || declared == JDBCType.NCLOB);
  }

  /**
   * Resolves the source declared precision fixing the fraction digit count of
   * TIME character text from the operand's declared schema. The lookup is shared
   * with the literal folder so both routes render the same text; see
   * {@link ScalarExpressionSchemas#characterTextPrecision(Object, Schema)}.
   *
   * @param cast
   *          character CAST whose operand produced the value
   * @param value
   *          evaluated operand
   * @return fractional-second digit count for time text, or null for the shortest
   *         form
   */
  private Integer characterTimePrecision(CastExpression cast, Object value) {
    return ScalarExpressionSchemas.characterTextPrecision(value, valueSchema(cast.getLeftExpression()));
  }

  /**
   * Converts a current row value using cached interval or binary rules or the
   * ordinary CAST path.
   *
   * @param cast
   *          stable CAST expression
   * @param value
   *          current row value
   * @return converted value, possibly null
   * @throws IllegalArgumentException
   *           if the conversion is invalid
   */
  private Object evaluateCast(CastExpression cast, Object value) {
    return evaluateCast(cast, value, null);
  }

  /**
   * Converts a current row value using cached interval or binary rules or the
   * ordinary CAST path.
   *
   * @param cast
   *          stable CAST expression
   * @param value
   *          current row value
   * @param timePrecision
   *          source declared TIME precision fixing the fraction digit count of
   *          time character text, or null for the shortest valid form
   * @return converted value, possibly null
   * @throws IllegalArgumentException
   *           if the conversion is invalid
   */
  private Object evaluateCast(CastExpression cast, Object value, Integer timePrecision) {
    IntervalCasts.Converter interval = intervalCasts
        .computeIfAbsent(cast, shape -> Optional.ofNullable(IntervalCasts.compile(shape))).orElse(null);
    if (interval != null) {
      return interval.convert(value);
    }
    DateTimeFunctions.BinaryCast binary = binaryCasts
        .computeIfAbsent(cast, shape -> Optional.ofNullable(DateTimeFunctions.compileBinaryCast(shape))).orElse(null);
    return binary == null ? DateTimeFunctions.castLiteral(cast, value, timePrecision) : binary.convert(value);
  }

  /**
   * Resolves one stable CAST shape for a cast-style CONVERT expression.
   *
   * @param convert
   *          parsed CONVERT expression
   * @return equivalent CAST shape retaining the operand and declaration
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 if the arguments are ambiguous
   */
  private CastExpression convertCast(TranscodingFunction convert) {
    return CastExpressions.requireCast(convert, this::looksLikeSchemaColumn);
  }

  private boolean looksLikeSchemaColumn(String name) {
    if (name == null) {
      return false;
    }
    String normalized = Identifier.lookupKey(name);
    return normalized != null && caseInsensitiveIndex.containsKey(normalized);
  }

  private Object evaluateAnalytic(AnalyticExpression analytic, GenericRecord record) {
    if (windowState == null || windowState.isEmpty()) {
      throw new IllegalArgumentException(
          "Analytic functions require precomputed window state: " + SqlExceptions.describe(analytic));
    }
    String name = analytic.getName();
    if (name == null) {
      throw new IllegalArgumentException("Analytic function is missing a name: " + SqlExceptions.describe(analytic));
    }
    if ("ROW_NUMBER".equalsIgnoreCase(name)) {
      return windowState.rowNumber(analytic, record);
    }
    if ("RANK".equalsIgnoreCase(name)) {
      return windowState.rank(analytic, record);
    }
    if ("DENSE_RANK".equalsIgnoreCase(name)) {
      return windowState.denseRank(analytic, record);
    }
    if ("PERCENT_RANK".equalsIgnoreCase(name)) {
      return windowState.percentRank(analytic, record);
    }
    if ("CUME_DIST".equalsIgnoreCase(name)) {
      return windowState.cumeDist(analytic, record);
    }
    if ("NTILE".equalsIgnoreCase(name)) {
      return windowState.ntile(analytic, record);
    }
    if ("COUNT".equalsIgnoreCase(name)) {
      return windowState.count(analytic, record);
    }
    if ("SUM".equalsIgnoreCase(name)) {
      return windowState.sum(analytic, record);
    }
    if ("AVG".equalsIgnoreCase(name)) {
      return windowState.avg(analytic, record);
    }
    if ("MIN".equalsIgnoreCase(name)) {
      return windowState.min(analytic, record);
    }
    if ("MAX".equalsIgnoreCase(name)) {
      return windowState.max(analytic, record);
    }
    if ("LAG".equalsIgnoreCase(name)) {
      return windowState.lag(analytic, record);
    }
    if ("LEAD".equalsIgnoreCase(name)) {
      return windowState.lead(analytic, record);
    }
    if ("NTH_VALUE".equalsIgnoreCase(name)) {
      return windowState.nthValue(analytic, record);
    }
    if ("FIRST_VALUE".equalsIgnoreCase(name)) {
      return windowState.firstValue(analytic, record);
    }
    if ("LAST_VALUE".equalsIgnoreCase(name)) {
      return windowState.lastValue(analytic, record);
    }
    throw new IllegalArgumentException("Unsupported analytic function: " + SqlExceptions.describe(analytic));
  }

  private Object evaluateScalarSubquery(Select subSelect, GenericRecord record) {
    if (subqueryExecutor == null) {
      throw new IllegalStateException("Scalar subqueries require a subquery executor");
    }
    SubqueryExecutor.SubqueryResult result = subqueryExecutor.executeCorrelated(subSelect, correlationQualifiers(),
        correlationColumns(), correlationContext,
        (qualifier, column) -> resolveCorrelatedValue(qualifier, column, record));
    return result.scalarValue();
  }

  /**
   * Evaluates the selected CASE result using ordinary SQL value decoding.
   *
   * @param caseExpr
   *          CASE expression
   * @param record
   *          current input row
   * @return selected value, or null without a matching branch
   */
  private Object evaluateCase(CaseExpression caseExpr, GenericRecord record) {
    return evaluateCase(caseExpr, record, this::evalInternal);
  }

  /**
   * Selects a CASE branch once and evaluates it with the requested value decoder.
   * Conditions and switch operands keep their ordinary SQL evaluation.
   *
   * @param caseExpr
   *          CASE expression
   * @param record
   *          current input row
   * @param resultEvaluator
   *          selected result evaluator
   * @return selected value, or null without a matching branch
   */
  private Object evaluateCase(CaseExpression caseExpr, GenericRecord record,
      BiFunction<Expression, GenericRecord, Object> resultEvaluator) {
    boolean isSimpleCase = caseExpr.getSwitchExpression() != null;
    Operand switchValue = isSimpleCase ? evalOperand(caseExpr.getSwitchExpression(), record) : null;

    List<WhenClause> whenClauses = caseExpr.getWhenClauses();
    if (whenClauses != null) {
      for (WhenClause clause : whenClauses) {
        if (isSimpleCase) {
          Operand whenValue = evalOperand(clause.getWhenExpression(), record);
          if (valuesEqual(switchValue, whenValue)) {
            return resultEvaluator.apply(clause.getThenExpression(), record);
          }
        } else if (evaluateCondition(clause.getWhenExpression(), record)) {
          return resultEvaluator.apply(clause.getThenExpression(), record);
        }
      }
    }

    Expression elseExpr = caseExpr.getElseExpression();
    if (elseExpr == null) {
      return null;
    }
    return resultEvaluator.apply(elseExpr, record);
  }

  /**
   * Evaluates a CASE WHEN condition using the SQL TRUE selection boundary.
   *
   * @param condition
   *          the WHEN condition (may be {@code null})
   * @param record
   *          the current record
   * @return {@code true} only when the condition is SQL TRUE; UNKNOWN and
   *         {@code null} conditions do not match
   */
  private boolean evaluateCondition(Expression condition, GenericRecord record) {
    return condition != null && conditionEvaluator(record).eval(condition, record);
  }

  /**
   * Lazily creates the predicate evaluator shared by CASE WHEN and Boolean
   * values.
   *
   * @param record
   *          the current record, used to resolve the schema when the evaluator
   *          was created without one
   * @return the shared evaluator, carrying this evaluator's window state so
   *         analytic expressions keep working inside predicates
   */
  private ExpressionEvaluator conditionEvaluator(GenericRecord record) {
    if (conditionEvaluator == null) {
      Schema schemaToUse = schema != null ? schema : record.getSchema();
      conditionEvaluator = new ExpressionEvaluator(schemaToUse, subqueryExecutor, outerQualifiers,
          qualifierColumnMapping, unqualifiedColumnMapping, windowState);
    }
    return conditionEvaluator;
  }

  /**
   * Matches simple CASE operands after source-aware datetime promotion.
   *
   * @param left
   *          switch operand
   * @param right
   *          WHEN operand
   * @return whether both values are non-null and compare as equal
   */
  private static boolean valuesEqual(Operand left, Operand right) {
    if (left.value() == null || right.value() == null) {
      return false;
    }
    try {
      return Integer.valueOf(0).equals(TemporalOperands.compare(left, right));
    } catch (RuntimeException e) {
      if (SqlExceptions.findSqlStateFailure(e) != null) {
        throw e;
      }
      return left.value().equals(right.value());
    }
  }

  private Object evaluateJsonFunction(JsonFunction json, GenericRecord record) {
    JsonFunctionType type = json.getType();
    if (type == JsonFunctionType.VALUE || type == JsonFunctionType.QUERY) {
      if (json.getReturningType() != null || json.getOnEmptyBehavior() != null || json.getOnErrorBehavior() != null
          || !json.getPassingExpressions().isEmpty() || !json.getAdditionalQueryPathArguments().isEmpty()
          || json.getWrapperType() != null || json.getQuotesType() != null) {
        throw new IllegalArgumentException("Unsupported JSON_" + type
            + " clause: RETURNING, ON EMPTY, ON ERROR, PASSING, extra paths, wrappers, and quotes are not supported");
      }
      Object document = evalInternal(json.getInputExpression().getExpression(), record);
      Object path = evalInternal(json.getJsonPathExpression(), record);
      return type == JsonFunctionType.VALUE
          ? JsonFunctions.jsonValue(document, path)
          : JsonFunctions.jsonQuery(document, path);
    }
    if (type == JsonFunctionType.OBJECT || type == JsonFunctionType.POSTGRES_OBJECT
        || type == JsonFunctionType.MYSQL_OBJECT) {
      List<Object> args = new ArrayList<>();
      for (JsonKeyValuePair pair : json.getKeyValuePairs()) {
        Object keyObj = pair.getKey();
        String key = null;
        if (keyObj instanceof Expression keyExpr) {
          key = toStringValue(evalInternal(keyExpr, record));
        } else if (keyObj instanceof String keyText) {
          key = LiteralConverter.decodeStringLiteral(new StringValue(keyText));
        } else if (keyObj != null) {
          key = SqlText.valueOf(keyObj);
        }
        if (key == null) {
          continue;
        }
        Object valueObj = pair.getValue();
        Object value;
        if (valueObj instanceof Expression valueExpr) {
          value = evaluateJsonValue(valueExpr, record);
        } else {
          value = valueObj;
        }
        args.add(key);
        args.add(value);
      }
      return JsonFunctions.jsonObject(args);
    }
    if (type == JsonFunctionType.ARRAY) {
      List<Object> values = new ArrayList<>();
      for (JsonFunctionExpression expr : json.getExpressions()) {
        values.add(evaluateJsonValue(expr.getExpression(), record));
      }
      return JsonFunctions.jsonArray(values);
    }
    throw syntaxFailure("Unsupported JSON function: " + SqlExceptions.describe(json));
  }

  /**
   * Retains source schemas for temporal constructor values and nested containers.
   *
   * @param expression
   *          constructor value expression
   * @param record
   *          current input row
   * @return JSON value with its declared temporal semantics
   */
  private Object evaluateJsonValue(Expression expression, GenericRecord record) {
    return declaredOperand(expression, record).node();
  }

  /**
   * Evaluates temporal ARRAY and JSON arguments once, keeping selected branches'
   * declarations before any required offset promotion.
   *
   * @param expression
   *          value expression
   * @param record
   *          current input row
   * @return evaluated value and source declaration
   */
  private Operand declaredOperand(Expression expression, GenericRecord record) {
    return declaredOperand(expression, record, true);
  }

  /**
   * Retains source declarations, leaving engine ARRAY validation to its
   * normalizer.
   *
   * @param expression
   *          value expression
   * @param record
   *          current row
   * @param validateArrays
   *          whether JSON must perform the shared runtime checks
   * @return evaluated operand with its source declaration
   */
  private Operand declaredOperand(Expression expression, GenericRecord record, boolean validateArrays) {
    Expression unwrapped = ExpressionEvaluator.unwrapParenthesis(expression);
    if (unwrapped instanceof AnalyticExpression analytic && windowState != null && !windowState.isEmpty()
        && ("LAG".equalsIgnoreCase(analytic.getName()) || "LEAD".equalsIgnoreCase(analytic.getName()))) {
      return windowState.navigationSource(analytic, record);
    }
    if (unwrapped instanceof Function function && CorrelatedBindings.matches(function)) {
      return CorrelatedBindings.source(function);
    }
    if (unwrapped instanceof CaseExpression choice && numericType(choice) == null
        && intervalSchema(unwrapped) == null) {
      return temporalBranch(unwrapped,
          (Operand) evaluateCase(choice, record, validateArrays ? jsonBranchOperand : engineBranchOperand),
          validateArrays);
    }
    if (unwrapped instanceof Function function && ExpressionBranches.isCoalesce(function)
        && function.getParameters() != null && numericType(function) == null && intervalSchema(unwrapped) == null) {
      for (Expression argument : function.getParameters()) {
        Operand operand = declaredOperand(argument, record, validateArrays);
        if (operand.value() != null) {
          return temporalBranch(unwrapped, operand, validateArrays);
        }
      }
      return new Operand(null, null);
    }
    if ((unwrapped instanceof Addition || unwrapped instanceof Subtraction) && numericType(unwrapped) == null
        && intervalSchema(unwrapped) == null) {
      var binary = (BinaryExpression) unwrapped;
      Operand left = declaredOperand(binary.getLeftExpression(), record, validateArrays);
      Operand right = declaredOperand(binary.getRightExpression(), record, validateArrays);
      Operation operation = unwrapped instanceof Addition ? Operation.ADD : Operation.SUB;
      Object result = arithmetic(binary.getLeftExpression(), binary.getRightExpression(), left.value(), right.value(),
          operation);
      Schema declaration = valueSchema(unwrapped);
      if (declaration == null && DateTimeFunctions.isTemporal(result)) {
        Operand datetime = DateTimeFunctions.isTemporal(left.value()) ? left : right;
        declaration = datetime.declaration();
      }
      return new Operand(result, declaration);
    }
    if (unwrapped instanceof ArrayConstructor array) {
      Schema declaration = valueSchema(unwrapped);
      if (declaration != null && retainedArrayDeclaration(declaration)) {
        List<Operand> values = new ArrayList<>();
        for (Expression element : array.getExpressions()) {
          values.add(declaredOperand(element, record, validateArrays));
        }
        return temporalArray(values, declaration, validateArrays);
      }
    }
    if (unwrapped instanceof Function function && ArrayExpressionSchemas.isArrayConstructor(function)) {
      Schema declaration = valueSchema(unwrapped);
      if (declaration != null && retainedArrayDeclaration(declaration)) {
        List<Operand> values = new ArrayList<>();
        for (Expression element : function.getParameters()) {
          values.add(declaredOperand(element, record, validateArrays));
        }
        return temporalArray(values, declaration, validateArrays);
      }
    }
    Object value;
    if (unwrapped instanceof Column column && SqlExpressionNormalizer.timeKeyword(column) == null) {
      String name = resolveColumnName(column);
      value = AvroCoercions.resolveColumnValue(name, record, fieldSchemas, caseInsensitiveIndex,
          AvroCoercions::unwrapLocalFields);
    } else {
      value = evalInternal(unwrapped, record);
    }
    Schema declaration = null;
    if (DateTimeFunctions.isTemporal(value) || value instanceof Object[] || value instanceof List<?>
        || value instanceof Map<?, ?> || value == null && unwrapped instanceof Column) {
      declaration = valueSchema(unwrapped);
      if (declaration != null && !TemporalOperands.temporalElements(declaration) && !containsMap(declaration)) {
        declaration = null;
      }
    }
    return new Operand(value, declaration);
  }

  /**
   * Recognizes ARRAY declarations retained for JSON constructors: datetime
   * leaves, or map leaves whose values need their schema for logical decoding.
   *
   * @param declaration
   *          evaluated ARRAY declaration
   * @return whether the constructor elements keep their declaration
   */
  private static boolean retainedArrayDeclaration(Schema declaration) {
    return TemporalOperands.temporalElements(declaration) || containsMap(declaration);
  }

  /**
   * Recognizes a MAP declaration or an ARRAY whose innermost element is a MAP, so
   * JSON constructors retain the schema needed to decode logical map values.
   *
   * @param declaration
   *          evaluated value declaration, possibly null
   * @return whether the declaration is a MAP or an ARRAY of MAPs
   */
  private static boolean containsMap(Schema declaration) {
    Schema leaf = JdbcTypeMapper.innermostElementType(declaration);
    return leaf != null && leaf.getType() == Schema.Type.MAP;
  }

  /**
   * Converts a selected conditional value to its common declared numeric type.
   *
   * @param expression
   *          CASE or COALESCE expression
   * @param value
   *          selected value, possibly null
   * @param name
   *          conditional name for conversion diagnostics
   * @return converted value, or the original value when no numeric type is known
   * @throws IllegalArgumentException
   *           if conversion cannot represent the value without data loss
   */
  private Object numericBranch(Expression expression, Object value, String name) {
    NumericType type = numericType(expression);
    if (type == null || value == null) {
      return value;
    }
    try {
      return NumericExpressionTypes.convert(type, value);
    } catch (SQLException failure) {
      throw new IllegalArgumentException("Cannot convert " + name + " result to its common numeric type", failure);
    }
  }

  /**
   * Applies a conditional expression's required promotion without losing UTC
   * provenance or local fields.
   *
   * @param expression
   *          CASE or COALESCE expression
   * @param selected
   *          selected branch, or null when CASE had no matching branch
   * @param validateArrays
   *          whether JSON validates before promoting ARRAY values
   * @return promoted operand
   */
  private Operand temporalBranch(Expression expression, Operand selected, boolean validateArrays) {
    if (selected == null || selected.value() == null) {
      return new Operand(null, null);
    }
    if (DateTimeFunctions.isTemporal(selected.value())
        || selected.declaration() != null && TemporalOperands.temporalElements(selected.declaration())) {
      Schema declaration = valueSchema(expression);
      if (!validateArrays && selected.value() instanceof Elements) {
        return new Operand(selected.value(), declaration == null ? selected.declaration() : declaration);
      }
      return TemporalOperands.promote(selected, declaration);
    }
    return selected;
  }

  /**
   * Resolves a constructor declaration once for this evaluator's input schema.
   *
   * @param expression
   *          argument expression
   * @return known declaration, or null
   */
  private Schema valueSchema(Expression expression) {
    return valueSchemas.computeIfAbsent(expression, shape -> {
      try {
        if (shape instanceof CaseExpression
            || shape instanceof Function function && ExpressionBranches.isCoalesce(function)) {
          Schema nativeTimestamp = ScalarExpressionSchemas.resolve(shape);
          if (TemporalValueType.fromSchema(nativeTimestamp) == TemporalValueType.LOCAL_TIMESTAMP) {
            return Optional.of(nativeTimestamp);
          }
        }
        return Optional.ofNullable(ArrayExpressionSchemas.resolve(shape, this::valueColumnSchema,
            select -> subqueryExecutor == null ? null : subqueryExecutor.projectionSchema(select)));
      } catch (IllegalArgumentException incompatible) {
        boolean arrayConstructor = shape instanceof Function function
            && ArrayExpressionSchemas.isArrayConstructor(function);
        if (!(shape instanceof ArrayConstructor) && !arrayConstructor) {
          // Drop the wrapper's optional declaration when a nested conditional
          // has incompatible declarations (#431). Evaluation retains selected
          // branch provenance through datetime arithmetic.
          return Optional.empty();
        }
        throw incompatible;
      }
    }).orElse(null);
  }

  /**
   * Validates datetime ARRAY values using the ordinary runtime type rules, then
   * promotes decoded leaves before serialization.
   *
   * @param values
   *          evaluated elements
   * @param declaration
   *          ARRAY declaration
   * @param validate
   *          whether JSON requires runtime validation here
   * @return validated ARRAY operand with one temporal representation
   */
  private Operand temporalArray(List<Operand> values, Schema declaration, boolean validate) {
    if (validate) {
      ArrayFunctions.validateArrayValues(values.stream().map(Operand::decoded).toList());
    }
    Schema target = TemporalOperands.arrayTarget(declaration, values);
    Operand array = new Operand(new Elements(values), declaration);
    return validate ? TemporalOperands.promote(array, target) : new Operand(array.value(), target);
  }

  /**
   * Resolves an actual field using the same case-insensitive index as evaluation.
   * Datetime keywords parsed as columns do not name input fields.
   *
   * @param column
   *          possible field reference
   * @return field schema, or null for a keyword or unresolved name
   */
  private Schema valueColumnSchema(Column column) {
    if (SqlExpressionNormalizer.timeKeyword(column) != null) {
      return null;
    }
    String name;
    try {
      name = resolveColumnName(column);
    } catch (IllegalArgumentException unresolved) {
      // CONVERT probes type names as possible fields during declaration lookup.
      // Required column references remain validated by ordinary evaluation.
      return null;
    }
    if (name == null) {
      return null;
    }
    Schema declaration = fieldSchemas.get(name);
    String canonical = declaration == null ? caseInsensitiveIndex.get(Identifier.lookupKey(name)) : null;
    return canonical == null ? declaration : fieldSchemas.get(canonical);
  }

  private String toStringValue(Object value) {
    return value == null ? null : SqlText.valueOf(value);
  }

  /**
   * Concatenate two expressions following SQL-92 {@code ||} semantics.
   *
   * @param left
   *          left-hand expression
   * @param right
   *          right-hand expression
   * @param record
   *          current record
   * @return concatenated result, or {@code null} when any operand is {@code null}
   */
  private Object concatenate(Expression left, Expression right, GenericRecord record) {
    Object leftVal = evalInternal(left, record);
    Object rightVal = evalInternal(right, record);
    if (leftVal == null || rightVal == null) {
      return null;
    }
    boolean leftBinary = isBinaryValue(leftVal);
    boolean rightBinary = isBinaryValue(rightVal);
    if (leftBinary || rightBinary) {
      byte[] leftBytes = leftBinary ? toByteArray(leftVal) : toStringValue(leftVal).getBytes(StandardCharsets.UTF_8);
      byte[] rightBytes = rightBinary
          ? toByteArray(rightVal)
          : toStringValue(rightVal).getBytes(StandardCharsets.UTF_8);
      byte[] result = new byte[leftBytes.length + rightBytes.length];
      System.arraycopy(leftBytes, 0, result, 0, leftBytes.length);
      System.arraycopy(rightBytes, 0, result, leftBytes.length, rightBytes.length);
      return result;
    }
    return toStringValue(leftVal) + toStringValue(rightVal);
  }

  private boolean isBinaryValue(Object value) {
    return value instanceof byte[] || value instanceof ByteBuffer;
  }

  private byte[] toByteArray(Object value) {
    if (value instanceof byte[] bytes) {
      return bytes.clone();
    }
    if (value instanceof ByteBuffer buffer) {
      ByteBuffer duplicate = buffer.duplicate();
      byte[] bytes = new byte[duplicate.remaining()];
      duplicate.get(bytes);
      return bytes;
    }
    throw new IllegalArgumentException("Unsupported binary value: " + value);
  }

  /**
   * Evaluates arithmetic operands using their ordinary engine representations.
   *
   * @param left
   *          left operand expression
   * @param right
   *          right operand expression
   * @param record
   *          current row
   * @param op
   *          arithmetic operation
   * @return computed result, or null for SQL NULL
   */
  private Object arithmetic(Expression left, Expression right, GenericRecord record, Operation op) {
    return arithmetic(left, right, evalInternal(left, record), evalInternal(right, record), op);
  }

  /**
   * Applies shared arithmetic to operands already evaluated with source metadata.
   *
   * @param left
   *          left expression
   * @param right
   *          right expression
   * @param leftVal
   *          evaluated left value
   * @param rightVal
   *          evaluated right value
   * @param op
   *          arithmetic operation
   * @return arithmetic result
   */
  private Object arithmetic(Expression left, Expression right, Object leftVal, Object rightVal, Operation op) {
    if (leftVal == null || rightVal == null) {
      return null;
    }
    if (op == Operation.ADD) {
      Object temporal = DateTimeFunctions.plus(leftVal, rightVal);
      if (temporal != null) {
        return temporal;
      }
    }
    if (op == Operation.SUB) {
      Object first = leftVal;
      Object second = rightVal;
      if (leftVal instanceof OffsetDateTime || rightVal instanceof OffsetDateTime || leftVal instanceof OffsetTime
          || rightVal instanceof OffsetTime) {
        first = TemporalOperands.comparisonValue(new Operand(leftVal, valueSchema(left)), rightVal);
        second = TemporalOperands.comparisonValue(new Operand(rightVal, valueSchema(right)), leftVal);
      }
      Object temporal = DateTimeFunctions.minus(first, second);
      if (temporal != null) {
        return temporal;
      }
    }
    if ((op == Operation.MUL || op == Operation.DIV) && leftVal instanceof TemporalInterval interval
        && rightVal instanceof Number number) {
      return scaleInterval(interval, number, op == Operation.DIV);
    }
    if (op == Operation.MUL && leftVal instanceof Number number && rightVal instanceof TemporalInterval interval) {
      return scaleInterval(interval, number, false);
    }
    if (DateTimeFunctions.isTemporal(leftVal) || DateTimeFunctions.isTemporal(rightVal)
        || leftVal instanceof TemporalInterval || rightVal instanceof TemporalInterval) {
      String operator = switch (op) {
        case ADD -> "+";
        case SUB -> "-";
        case MUL -> "*";
        case DIV -> "/";
        case MOD -> "%";
      };
      String hint = leftVal instanceof CharSequence || rightVal instanceof CharSequence
          ? "; use CAST(... AS DATE) for date text or an explicit INTERVAL for offsets"
          : "; date/time offsets require an explicit INTERVAL; numeric day counts require numeric operands";
      throw syntaxFailure("Unsupported temporal arithmetic " + operator + " between "
          + JdbcTypeMapper.sqlTypeName(leftVal) + " and " + JdbcTypeMapper.sqlTypeName(rightVal) + hint);
    }
    NumericType leftType = numericType(left);
    NumericType rightType = numericType(right);
    NumericType resultType;
    if (op == Operation.DIV
        && (NumericExpressionTypes.isApproximateOperand(left) || NumericExpressionTypes.isApproximateOperand(right))) {
      // An operand deriving from an approximate numeric literal, including a
      // wrapped operand such as (3.5e0 + 0), makes the quotient approximate
      // (ISO/IEC 9075-2 6.27 SR 2 with 5.3 SR 23); typing the literal itself
      // stays #607, so the exact policy declines the division and the value
      // keeps the unknown-bounds inference, mirroring the metadata resolution.
      resultType = new NumericType(Types.DECIMAL, 0, 0);
    } else {
      resultType = leftType == null || rightType == null ? null : leftType.arithmetic(rightType, op);
    }
    return AggregateFunctions.calculate(leftVal, rightVal, op, resultType);
  }

  /**
   * Applies numeric interval scaling while preserving JDBC data error states.
   *
   * @param interval
   *          the interval operand
   * @param number
   *          numeric multiplier or divisor
   * @param divide
   *          whether to divide rather than multiply
   * @return the scaled interval
   * @throws IllegalArgumentException
   *           carrying SQLState 22012 for a zero divisor or 22003 for overflow
   */
  private static TemporalInterval scaleInterval(TemporalInterval interval, Number number, boolean divide) {
    BigDecimal operand = NumericCasts.toBoundedDecimal(NumericCasts.toNumericOperand(number));
    if (divide && operand.signum() == 0) {
      throw new IllegalArgumentException("Division by zero in INTERVAL arithmetic",
          new SQLDataException("Division by zero in INTERVAL arithmetic", "22012"));
    }
    try {
      return divide ? interval.dividedBy(operand) : interval.multipliedBy(operand);
    } catch (ArithmeticException failure) {
      throw new IllegalArgumentException("INTERVAL arithmetic overflow",
          new SQLDataException("INTERVAL arithmetic overflow", "22003", failure));
    }
  }

  /**
   * Resolves and caches operand declarations independently of current row values.
   *
   * @param expression
   *          numeric expression or arithmetic operand
   * @return its numeric declaration, or null when unknown
   */
  private NumericType numericType(Expression expression) {
    if (!numericTypes.containsKey(expression)) {
      NumericType numeric = NumericExpressionTypes.resolve(expression, column -> {
        String canonical = resolveColumnName(column);
        Schema field = canonical == null ? null : fieldSchemas.get(canonical);
        return NumericExpressionTypes.numeric(field);
      }, select -> subqueryExecutor == null ? null : subqueryExecutor.projectionResultSchema(select),
          select -> subqueryExecutor == null ? null : subqueryExecutor.projectionNumericType(select));
      numericTypes.put(expression, numeric);
    }
    return numericTypes.get(expression);
  }

  private Object columnValue(Column column, GenericRecord record) {
    String qualifier = column.getTable() == null ? null : column.getTable().getName();
    String name = column.getColumnName();
    return resolveColumnValue(qualifier, name, record);
  }

  private Object resolveColumnValue(String qualifier, String columnName, GenericRecord record) {
    String canonical = canonicalFieldName(qualifier, columnName);
    return AvroCoercions.resolveColumnValue(canonical, record, fieldSchemas, caseInsensitiveIndex);
  }

  /**
   * Resolves an outer reference against the current row, retaining NULL values
   * from qualified columns and projection aliases.
   *
   * @param qualifier
   *          outer table qualifier, or null for an unqualified reference
   * @param columnName
   *          outer column name
   * @param record
   *          current outer row
   * @return the bound value and its source declaration, including SQL NULL
   * @throws IllegalStateException
   *           if a correlation mapping names a missing field
   * @throws IllegalArgumentException
   *           if the column reference is unknown or ambiguous
   */
  private Object resolveCorrelatedValue(String qualifier, String columnName, GenericRecord record) {
    String normalizedQualifier = Identifier.lookupKey(qualifier);
    String normalizedColumn = Identifier.lookupKey(columnName);
    if (normalizedQualifier != null && normalizedColumn != null && !correlationContext.isEmpty()) {
      Map<String, String> mapping = correlationContext.get(normalizedQualifier);
      if (mapping != null) {
        String canonical = mapping.get(normalizedColumn);
        if (canonical != null) {
          assertCorrelatedFieldPresent(normalizedQualifier, normalizedColumn, canonical);
          return correlatedOperand(canonical, record);
        }
      }
    }
    // NULL is a resolved SQL value, not a signal to retry without the qualifier.
    return correlatedOperand(canonicalFieldName(qualifier, columnName), record);
  }

  /**
   * Retains a resolved outer column's value and original temporal semantics.
   *
   * @param canonical
   *          canonical outer field name
   * @param record
   *          current outer row
   * @return typed correlated binding
   */
  private Operand correlatedOperand(String canonical, GenericRecord record) {
    return new Operand(AvroCoercions.resolveColumnValue(canonical, record, fieldSchemas, caseInsensitiveIndex,
        AvroCoercions::unwrapLocalFields), fieldSchemas.get(canonical));
  }

  /**
   * Guard correlated lookups to ensure the correlation context resolves to a
   * field that exists on the current record. When the correlation context
   * supplies a canonical column that is absent from the row schema, correlated
   * predicates silently evaluate against {@code null} values, masking alias
   * mismatches for derived tables.
   *
   * @param normalizedQualifier
   *          qualifier participating in the correlation lookup
   * @param normalizedColumn
   *          correlated column name normalized for lookup
   * @param canonical
   *          canonical column name derived from the correlation context
   */
  private void assertCorrelatedFieldPresent(String normalizedQualifier, String normalizedColumn, String canonical) {
    if (canonical == null || canonical.isBlank()) {
      return;
    }
    if (fieldSchemas.containsKey(canonical)) {
      return;
    }
    String fallback = caseInsensitiveIndex.get(Identifier.lookupKey(canonical));
    if (fallback != null && fieldSchemas.containsKey(fallback)) {
      return;
    }
    throw new IllegalStateException("Correlation context mapped " + normalizedQualifier + "." + normalizedColumn
        + " to missing field '" + canonical + "' (available fields: " + fieldSchemas.keySet() + ")");
  }

  private List<String> correlationQualifiers() {
    if (correlationContext.isEmpty()) {
      return outerQualifiers;
    }
    Set<String> qualifiers = new LinkedHashSet<>(outerQualifiers);
    qualifiers.addAll(correlationContext.keySet());
    return List.copyOf(qualifiers);
  }

  private Set<String> correlationColumns() {
    return ColumnMappingUtil.correlationColumns(caseInsensitiveIndex, unqualifiedColumnMapping,
        effectiveQualifierMapping);
  }

  /**
   * Resolves a column once for callers that can read a stable schema directly.
   *
   * @param column
   *          SQL column reference
   * @return internal field name, or null when the reference is hidden or unknown
   * @throws IllegalArgumentException
   *           if the reference is ambiguous
   */
  public String resolveColumnName(Column column) {
    String qualifier = column.getTable() == null ? null : column.getTable().getName();
    return canonicalFieldName(qualifier, column.getColumnName());
  }

  private String canonicalFieldName(String qualifier, String columnName) {
    String canonical = ColumnMappingUtil.canonicalFieldName(qualifier, columnName, effectiveQualifierMapping,
        unqualifiedColumnMapping, caseInsensitiveIndex);
    return MaterializedNames.sqlReference(schema, columnName, canonical);
  }

  private static Map<String, Map<String, String>> mergeQualifierMappings(Map<String, Map<String, String>> primary,
      Map<String, Map<String, String>> secondary) {
    if (secondary == null || secondary.isEmpty()) {
      return primary == null ? Map.of() : primary;
    }
    Map<String, Map<String, String>> merged = new LinkedHashMap<>();
    if (secondary != null) {
      merged.putAll(secondary);
    }
    if (primary != null) {
      merged.putAll(primary);
    }
    return merged.isEmpty() ? Map.of() : Map.copyOf(merged);
  }
}
