package se.alipsa.jparq.engine;

import java.sql.JDBCType;
import java.sql.Types;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.ArrayConstructor;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.BooleanValue;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.JsonFunction;
import net.sf.jsqlparser.expression.JsonFunctionType;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TranscodingFunction;
import net.sf.jsqlparser.expression.TrimFunction;
import net.sf.jsqlparser.expression.operators.arithmetic.Concat;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.Schema;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.engine.function.FunctionSupport;
import se.alipsa.jparq.engine.function.StructArrayTypes;
import se.alipsa.jparq.helper.IntervalType;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalValueType;

/** Resolves array declarations without using the current outer row's values. */
public final class ArrayExpressionSchemas {
  /** Prevents utility class construction. */
  private ArrayExpressionSchemas() {
  }

  /**
   * String functions with standard binary variants whose result follows a binary
   * first argument: SUBSTRING, TRIM, and OVERLAY, plus the LEFT and RIGHT
   * extensions of substring. Binary operands to these functions are still
   * rejected at evaluation (see issue #461), so this only makes the
   * preparation-time declaration correct for when that changes.
   */
  private static final Set<String> BINARY_RESULT_STRING_FUNCTIONS = Set.of("SUBSTRING", "TRIM", "OVERLAY", "LEFT",
      "RIGHT");

  /**
   * Identifies a plain {@code ARRAY(...)} constructor call, excluding
   * {@code ARRAY(SELECT ...)} subquery forms.
   *
   * @param function
   *          parsed function expression
   * @return whether it is an ARRAY constructor with value arguments
   */
  public static boolean isArrayConstructor(Function function) {
    return function != null && "ARRAY".equalsIgnoreCase(function.getName()) && function.getParameters() != null
        && function.getParameters().stream().noneMatch(Select.class::isInstance);
  }

  /**
   * Validates ARRAY declarations in a projection without evaluating its values.
   * Nested queries resolve declarations in their own lexical scopes.
   *
   * @param expression
   *          projected expression
   * @param columns
   *          source column schema resolver
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for incompatible element declarations
   */
  public static void validate(Expression expression, java.util.function.Function<Column, Schema> columns) {
    ArrayQueryValidation.validate(expression, columns, table -> null);
  }

  /**
   * Resolves typed bindings, array constructors, and common expression branches.
   * Unknown expressions retain the caller's value-based inference.
   *
   * @param expression
   *          expression whose declaration is needed
   * @return declared schema, or null when unknown
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 if known array element types are
   *           incompatible
   */
  public static Schema resolve(Expression expression) {
    return resolve(expression, column -> null);
  }

  /**
   * Resolves declarations using the input columns visible to the expression.
   *
   * @param expression
   *          expression whose declaration is needed
   * @param columns
   *          source column schema resolver
   * @return declared schema, or null when unknown
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 if known array element types are
   *           incompatible
   */
  public static Schema resolve(Expression expression, java.util.function.Function<Column, Schema> columns) {
    return resolve(expression, columns, ArrayQueryValidation::projectionSchema);
  }

  /**
   * Resolves declarations with independently scoped scalar subquery metadata.
   *
   * @param expression
   *          expression whose declaration is needed
   * @param columns
   *          local column schema resolver
   * @param scalarSchemas
   *          scalar projection schema resolver
   * @return declared schema, or null when unknown
   * @throws IllegalArgumentException
   *           carrying a JDBC cause for incompatible declarations
   */
  public static Schema resolve(Expression expression, java.util.function.Function<Column, Schema> columns,
      java.util.function.Function<Select, Schema> scalarSchemas) {
    if (expression instanceof TranscodingFunction) {
      CastExpression cast = CastExpressions.asCast(expression, name -> columns.apply(new Column(name)) != null);
      return cast == null ? null : resolve(cast, columns, scalarSchemas);
    }
    if (expression instanceof Column column) {
      TimeKeyExpression keyword = SqlExpressionNormalizer.timeKeyword(column);
      if (keyword != null) {
        return resolve(keyword, columns, scalarSchemas);
      }
      return JdbcTypeMapper.nonNullSchema(columns.apply(column));
    }
    if (expression instanceof BooleanValue || BooleanExpressions.isPredicate(expression)) {
      return Schema.create(Schema.Type.BOOLEAN);
    }
    if (expression instanceof Function function && CorrelatedBindings.matches(function)) {
      return JdbcTypeMapper.nonNullSchema(CorrelatedBindings.schema(function));
    }
    if (expression instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      return resolve(list.getFirst(), columns, scalarSchemas);
    }
    if (expression instanceof Select select) {
      return scalarSchemas.apply(select);
    }
    if (expression instanceof TrimFunction trim) {
      return stringFunctionResult("TRIM", trim.isUsingFromKeyword() ? trim.getFromExpression() : trim.getExpression(),
          columns, scalarSchemas);
    }
    if (expression instanceof JsonFunction json) {
      // Only the four JSON producers without a RETURNING clause yield a
      // character value; JSON_EXISTS is boolean and RETURNING declares
      // another type, both still unsupported here, so they stay unknown.
      if (json.getReturningType() == null
          && (json.getType() == JsonFunctionType.VALUE || json.getType() == JsonFunctionType.QUERY
              || json.getType() == JsonFunctionType.OBJECT || json.getType() == JsonFunctionType.ARRAY)) {
        return Schema.create(Schema.Type.STRING);
      }
      return null;
    }
    if (expression instanceof AnalyticExpression analytic && analytic.getName() != null) {
      Schema argumentSchema = switch (analytic.getName().toUpperCase(Locale.ROOT)) {
        case "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "LAG", "LEAD", "MIN", "MAX" ->
          resolve(analytic.getExpression(), columns, scalarSchemas);
        default -> null;
      };
      if (argumentSchema != null) {
        return argumentSchema;
      }
      NumericType numeric = NumericExpressionTypes.resolve(analytic,
          column -> NumericExpressionTypes.numeric(columns.apply(column)), scalarSchemas);
      return numeric == null ? null : numeric.schema();
    }
    if (expression instanceof ArrayConstructor array) {
      Schema element = common(array.getExpressions(), columns, scalarSchemas);
      return element == null ? null : Schema.createArray(element);
    }
    if (expression instanceof Function function && function.getName() != null
        && FunctionSupport.returnsCharacter(function.getName())) {
      return stringFunctionResult(function.getName(), firstArgument(function), columns, scalarSchemas);
    }
    if (expression instanceof Function function && function.getParameters() != null) {
      if ("ARRAY".equalsIgnoreCase(function.getName())) {
        Schema element = common(function.getParameters(), columns, scalarSchemas);
        return element == null ? null : Schema.createArray(element);
      }
      if (("MIN".equalsIgnoreCase(function.getName()) || "MAX".equalsIgnoreCase(function.getName()))
          && !function.getParameters().isEmpty()) {
        return resolve(function.getParameters().getFirst(), columns, scalarSchemas);
      }
      List<? extends Expression> branches = ExpressionBranches.resultBranches(function);
      if (branches != null) {
        return common(branches, columns, scalarSchemas);
      }
    }
    if (expression instanceof CaseExpression choice) {
      return common(ExpressionBranches.caseResults(choice), columns, scalarSchemas);
    }
    if (expression instanceof Concat concat) {
      Schema left = resolve(concat.getLeftExpression(), columns, scalarSchemas);
      Schema right = resolve(concat.getRightExpression(), columns, scalarSchemas);
      return isCharacter(left) || isCharacter(right) ? Schema.create(Schema.Type.STRING) : null;
    }
    Schema interval = IntervalExpressionTypes.resolve(expression, columns, scalarSchemas);
    if (interval != null) {
      return interval;
    }
    if (expression instanceof BinaryExpression binary && NumericExpressionTypes.operation(expression) != null) {
      Schema first = resolve(binary.getLeftExpression(), columns, scalarSchemas);
      Schema second = resolve(binary.getRightExpression(), columns, scalarSchemas);
      Operation operation = NumericExpressionTypes.operation(expression);
      if (operation == Operation.ADD || operation == Operation.SUB) {
        Schema rightInterval = IntervalExpressionTypes.resolve(binary.getRightExpression(), columns, scalarSchemas);
        Schema leftInterval = IntervalExpressionTypes.resolve(binary.getLeftExpression(), columns, scalarSchemas);
        if (first != null && isDatetime(first) && rightInterval != null) {
          return intervalResult(first, rightInterval);
        }
        if (operation == Operation.ADD && second != null && isDatetime(second) && leftInterval != null) {
          return intervalResult(second, leftInterval);
        }
      }
      // Delegate the numeric result to the shared resolver instead of
      // re-deriving operand types from value schemas: a literal divisor keeps
      // its digit count rather than the normalized integer capacity, and an
      // approximate literal divisor declines the exact quotient policy exactly
      // as the projection channel does (#382 review).
      NumericType result = NumericExpressionTypes.resolveWithSchemas(expression, columns, scalarSchemas);
      return result == null ? null : result.schema();
    }
    if (expression instanceof SignedExpression signed) {
      return resolve(signed.getExpression(), columns, scalarSchemas);
    }
    if (expression instanceof CastExpression cast && cast.getColDataType() != null) {
      String type = ScalarExpressionSchemas.normalizeTypeName(cast.getColDataType().getDataType());
      if ("time".equals(type) || "timewithouttimezone".equals(type)) {
        return IntervalExpressionTypes.resolveTemporal(cast, columns, scalarSchemas);
      }
      Schema declared = nonnumericSchema(cast.getColDataType().getDataType());
      if (declared != null) {
        return ScalarExpressionSchemas.offsetCastPrecision(cast, declared);
      }
    }
    if (expression instanceof DateTimeLiteralExpression literal) {
      if (literal.getType() == DateTimeLiteralExpression.DateTime.TIME) {
        return IntervalExpressionTypes.resolveTemporal(literal, columns, scalarSchemas);
      }
      return nonnumericSchema(literal.getType().name());
    }
    if (expression instanceof TimeKeyExpression time) {
      return switch (time.getStringValue().toUpperCase(Locale.ROOT)) {
        case "CURRENT_DATE" -> nonnumericSchema("DATE");
        case "LOCALTIME" -> nativeTimeSchema();
        case "LOCALTIMESTAMP" -> nonnumericSchema("TIMESTAMP");
        case "CURRENT_TIME" -> TemporalValueType.OFFSET_TIME.schema();
        case "CURRENT_TIMESTAMP" -> TemporalValueType.OFFSET_TIMESTAMP.schema();
        default -> null;
      };
    }
    NumericType numeric = NumericExpressionTypes.resolve(expression,
        column -> NumericExpressionTypes.numeric(columns.apply(column)), scalarSchemas);
    if (numeric != null) {
      return numeric.schema();
    }
    return expression instanceof StringValue ? ScalarExpressionSchemas.resolve(expression) : null;
  }

  /**
   * Retains native value-function digits without changing JDBC TIME array
   * classes.
   *
   * @return TIME declaration whose JSON text preserves significant native digits
   */
  private static Schema nativeTimeSchema() {
    Schema schema = nonnumericSchema("TIME");
    schema.addProp("jparq.temporal.nativePrecision", "true");
    return schema;
  }

  /**
   * Identifies character value declarations.
   *
   * @param schema
   *          value schema, possibly null
   * @return whether the schema describes a character value
   */
  private static boolean isCharacter(Schema schema) {
    return schema != null && JdbcTypeMapper.isCharacterType(JdbcTypeMapper.mapSchemaToJdbcType(schema));
  }

  /**
   * Derives a string function's result declaration: a standard binary variant
   * returns the binary declaration of its first argument, and every other
   * character-result function returns a character declaration.
   *
   * @param name
   *          SQL function name
   * @param first
   *          the function's first (target) argument, possibly null
   * @param columns
   *          source column schema resolver
   * @param scalarSchemas
   *          scalar projection schema resolver
   * @return the result declaration
   */
  private static Schema stringFunctionResult(String name, Expression first,
      java.util.function.Function<Column, Schema> columns, java.util.function.Function<Select, Schema> scalarSchemas) {
    if (first != null && name != null && BINARY_RESULT_STRING_FUNCTIONS.contains(name.toUpperCase(Locale.ROOT))) {
      Schema argument = resolve(first, columns, scalarSchemas);
      if (argument != null && JdbcTypeMapper.isBinaryType(JdbcTypeMapper.mapSchemaToJdbcType(argument))) {
        return argument;
      }
    }
    return Schema.create(Schema.Type.STRING);
  }

  /**
   * Returns a function call's first (target) argument, whether the arguments are
   * positional or, as OVERLAY does, a named parameter list whose leading entry is
   * the target.
   *
   * @param function
   *          the function call
   * @return the target argument, or null when the call carries no arguments
   */
  private static Expression firstArgument(Function function) {
    if (function.getParameters() != null && !function.getParameters().isEmpty()) {
      return function.getParameters().getFirst();
    }
    if (function.getNamedParameters() != null && !function.getNamedParameters().isEmpty()) {
      return function.getNamedParameters().getFirst();
    }
    return null;
  }

  /**
   * Identifies datetime schemas whose zone semantics survive interval arithmetic.
   *
   * @param schema
   *          value schema, possibly null
   * @return whether the schema describes a scalar datetime value
   */
  private static boolean isDatetime(Schema schema) {
    Schema effective = JdbcTypeMapper.nonNullSchema(schema);
    return effective != null && effective.getType() != Schema.Type.ARRAY
        && TemporalOperands.temporalElements(effective);
  }

  /**
   * Resolves datetime/interval arithmetic as the datetime operand's type with
   * fractional-second precision widened to the wider of the two operands (ISO/IEC
   * 9075-2:2011 §6.31 SR 5b). Field containment is enforced by
   * {@link IntervalExpressionTypes#requireDatetimeFields}.
   *
   * @param datetime
   *          datetime operand declaration
   * @param interval
   *          interval operand declaration
   * @return declaration matching the arithmetic result
   */
  private static Schema intervalResult(Schema datetime, Schema interval) {
    int current = IntervalExpressionTypes.declaredPrecision(datetime);
    int precision = Math.max(current, IntervalType.precision(interval));
    if (precision == current) {
      return datetime;
    }
    Schema widened = IntervalExpressionTypes.copyWithProps(datetime);
    widened.addProp("jparq.temporal.precision", Integer.toString(precision));
    return widened;
  }

  /**
   * Maps nonnumeric SQL declarations to their decoded value schemas.
   *
   * @param typeName
   *          SQL type name, including optional precision and time-zone clauses
   * @return declared schema, or null for numeric or unrecognized declarations
   */
  private static Schema nonnumericSchema(String typeName) {
    JDBCType type = ScalarExpressionSchemas.declaredJdbcType(typeName);
    if (type == JDBCType.CLOB || type == JDBCType.NCLOB || type == JDBCType.BLOB) {
      throw SqlExceptions
          .unsupportedFeature("ARRAY elements with declared type " + type.getName() + " are not supported");
    }
    return ScalarExpressionSchemas.declaredSchema(typeName);
  }

  /**
   * Combines known branch declarations, retaining array and logical types.
   * Unknown branches prevent a NULL-only declaration.
   *
   * @param expressions
   *          candidate values or branches
   * @param columns
   *          source column schema resolver
   * @param scalarSchemas
   *          independently scoped scalar projection resolver
   * @return common known schema, or null when no declaration is available
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 if known array element types are
   *           incompatible
   */
  private static Schema common(List<? extends Expression> expressions,
      java.util.function.Function<Column, Schema> columns, java.util.function.Function<Select, Schema> scalarSchemas) {
    Schema result = null;
    boolean unknown = false;
    for (Expression expression : expressions) {
      Schema schema = resolve(expression, columns, scalarSchemas);
      unknown |= schema == null && !(ExpressionEvaluator.unwrapParenthesis(expression) instanceof NullValue);
      result = common(result, schema);
    }
    return unknown && result != null && result.getType() == Schema.Type.NULL ? null : result;
  }

  /**
   * Promotes numeric elements and recursively combines ARRAY and STRUCT
   * declarations.
   *
   * @param left
   *          first declaration, possibly null
   * @param right
   *          second declaration, possibly null
   * @return the common declaration
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 if known array element types are
   *           incompatible
   */
  private static Schema common(Schema left, Schema right) {
    if (left != null && left.getType() == Schema.Type.NULL) {
      return right == null ? left : right;
    }
    if (right != null && right.getType() == Schema.Type.NULL) {
      return left == null ? right : left;
    }
    if (left == null || right == null || left.equals(right)) {
      return left == null ? right : left;
    }
    if (IntervalType.matches(left) && IntervalType.matches(right)) {
      IntervalType.qualifier(left).requireCompatible(IntervalType.qualifier(right));
      return IntervalType.common(left, right);
    }
    if (left.getType() == Schema.Type.RECORD && right.getType() == Schema.Type.RECORD) {
      return StructArrayTypes.common(left, right);
    }
    if (left.getType() == Schema.Type.ARRAY && right.getType() == Schema.Type.ARRAY) {
      return Schema.createArray(common(left.getElementType(), right.getElementType()));
    }
    if (left.getType() == Schema.Type.MAP && right.getType() == Schema.Type.MAP) {
      return Schema.createMap(common(left.getValueType(), right.getValueType()));
    }
    int leftType = JdbcTypeMapper.mapSchemaToJdbcType(left);
    int rightType = JdbcTypeMapper.mapSchemaToJdbcType(right);
    if (JdbcTypeMapper.isCharacterType(leftType) && JdbcTypeMapper.isCharacterType(rightType)) {
      return JdbcTypeMapper.declaredSchema(JdbcTypeMapper.commonCharacterType(leftType, rightType));
    }
    if (JdbcTypeMapper.isBinaryType(leftType) && JdbcTypeMapper.isBinaryType(rightType)) {
      return JdbcTypeMapper.declaredSchema(JdbcTypeMapper.commonBinaryType(leftType, rightType));
    }

    if ((leftType == Types.TIME || leftType == Types.TIME_WITH_TIMEZONE)
        && (rightType == Types.TIME || rightType == Types.TIME_WITH_TIMEZONE) && leftType != rightType) {
      // The result has a time zone because one branch does and keeps the
      // widest declared precision (ISO/IEC 9075-2 9.5 SR 3 e).
      return IntervalExpressionTypes.commonOffsetTime(left, right);
    }
    if ((leftType == Types.TIMESTAMP || leftType == Types.TIMESTAMP_WITH_TIMEZONE)
        && (rightType == Types.TIMESTAMP || rightType == Types.TIMESTAMP_WITH_TIMEZONE) && leftType != rightType) {
      return TemporalValueType.OFFSET_TIMESTAMP.schema();
    }
    if ((leftType == Types.TIME && rightType == Types.TIME)
        || (leftType == Types.TIME_WITH_TIMEZONE && rightType == Types.TIME_WITH_TIMEZONE)) {
      // Keep the widest fractional-second precision so every combined row
      // serializes with the same width.
      return IntervalExpressionTypes.commonTemporal(left, right);
    }
    NumericType first = NumericType.of(leftType, left);
    NumericType second = NumericType.of(rightType, right);
    if (first != null && second != null) {
      return first.common(second).schema();
    }
    if (leftType == rightType && leftType != Types.OTHER && leftType != Types.STRUCT) {
      return StructArrayTypes.common(left, right);
    }
    throw SqlExceptions.incompatibleArrayElements(JDBCType.valueOf(JdbcTypeMapper.mapSchemaToJdbcType(left)).getName(),
        JDBCType.valueOf(JdbcTypeMapper.mapSchemaToJdbcType(right)).getName());
  }

}
