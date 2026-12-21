package se.alipsa.jparq.engine;

import java.sql.JDBCType;
import java.sql.Time;
import java.sql.Types;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.schema.Column;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.helper.IntervalType;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalValueType;

/**
 * Resolves scalar declarations whose evaluated values have the declared
 * representation.
 */
public final class ScalarExpressionSchemas {

  private static final Set<String> CHARACTER_ONLY_FUNCTIONS = Set.of("LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH",
      "UPPER", "UCASE", "LOWER", "LCASE", "CONCAT");

  /** Matches a type-name precision argument list such as the (3) of TIME(3). */
  private static final Pattern TYPE_ARGUMENTS = Pattern.compile("\\([^)]*\\)");

  /** Prevents utility class construction. */
  private ScalarExpressionSchemas() {
  }

  /**
   * Resolves nonnumeric literals, CAST declarations, and native timestamp
   * conditionals without evaluating rows. Unsupported scalar declarations remain
   * unknown rather than applying ARRAY element validation or advertising an
   * unimplemented value representation.
   *
   * @param expression
   *          scalar projection
   * @return declared schema, or null when unresolved
   */
  public static Schema resolve(Expression expression) {
    return resolve(expression, name -> false);
  }

  /**
   * Resolves scalar declarations with source names for CONVERT argument ordering.
   *
   * @param expression
   *          projected expression
   * @param columns
   *          identifies visible source column names
   * @return declared schema, or null when unresolved
   */
  public static Schema resolve(Expression expression, Predicate<String> columns) {
    CastExpression cast = CastExpressions.asCast(expression, columns);
    if (cast != null && cast.getColDataType() != null) {
      Schema interval = IntervalCasts.schema(cast);
      if (interval != null) {
        return interval;
      }
      Schema declared = declaredSchema(cast.getColDataType().getDataType());
      return declared == null ? null : offsetCastPrecision(cast, declared);
    }
    Schema nativeTimestamp = nativeTimestampConditional(expression);
    if (nativeTimestamp != null) {
      return nativeTimestamp;
    }
    return switch (ExpressionEvaluator.unwrapParenthesis(expression)) {
      case NullValue value -> Schema.create(Schema.Type.NULL);
      case DateValue value -> declaredSchema("date");
      case TimeValue value -> declaredSchema("time");
      case TimestampValue value -> declaredSchema("timestamp");
      case StringValue value when "N".equalsIgnoreCase(value.getPrefix()) ->
        JdbcTypeMapper.declaredSchema(JDBCType.NVARCHAR);
      case StringValue value when value.getPrefix() == null -> Schema.create(Schema.Type.STRING);
      case DateTimeLiteralExpression literal -> declaredSchema(literal.getType().name());
      case null, default -> null;
    };
  }

  /**
   * Retains the native representation of conditionals containing only local
   * timestamp value functions and NULL, independently of JDBC ARRAY coercion.
   *
   * @param expression
   *          possible conditional expression
   * @return native local timestamp declaration, or null for other branches
   */
  private static Schema nativeTimestampConditional(Expression expression) {
    Expression value = ExpressionEvaluator.unwrapParenthesis(expression);
    List<? extends Expression> branches;
    if (value instanceof CaseExpression choice) {
      branches = ExpressionBranches.caseResults(choice);
    } else if (value instanceof net.sf.jsqlparser.expression.Function function
        && ExpressionBranches.isCoalesce(function) && function.getParameters() != null) {
      branches = function.getParameters();
    } else {
      return null;
    }
    boolean found = false;
    for (Expression branch : branches) {
      Expression result = ExpressionEvaluator.unwrapParenthesis(branch);
      if (result instanceof NullValue) {
        continue;
      }
      var keyword = result instanceof Column column
          ? SqlExpressionNormalizer.timeKeyword(column)
          : result instanceof TimeKeyExpression time ? time : null;
      if (keyword != null && "LOCALTIMESTAMP".equalsIgnoreCase(keyword.getStringValue())
          || nativeTimestampConditional(result) != null) {
        found = true;
      } else {
        return null;
      }
    }
    return found ? TemporalValueType.LOCAL_TIMESTAMP.schema() : null;
  }

  /**
   * Validates a binary length independently of NULL values and empty inputs. LOB
   * lengths support K/M/G/T/P multipliers, each a power of 1024.
   *
   * @param cast
   *          SQL CAST declaration
   * @return explicit binary length, or null when absent or not binary
   * @throws IllegalArgumentException
   *           if a length is invalid, carrying SQLState 42000
   */
  public static Long binaryLength(CastExpression cast) {
    if (cast == null || cast.getColDataType() == null) {
      return null;
    }
    JDBCType target = declaredJdbcType(cast.getColDataType().getDataType());
    if (target == null || !JdbcTypeMapper.isBinaryType(target.getVendorTypeNumber())) {
      return null;
    }
    List<String> arguments = cast.getColDataType().getArgumentsStringList();
    if (arguments == null || arguments.isEmpty()) {
      String name = cast.getColDataType().getDataType();
      int start = name.indexOf('(');
      int end = name.indexOf(')', start + 1);
      if (start < 0 || end < 0) {
        return null;
      }
      arguments = List.of(name.substring(start + 1, end).split(",", -1));
    }
    try {
      String argument = arguments.getFirst().trim().toUpperCase(Locale.ROOT);
      int exponent = target == JDBCType.BLOB && !argument.isEmpty()
          ? "KMGTP".indexOf(argument.charAt(argument.length() - 1)) + 1
          : 0;
      String digits = exponent == 0 ? argument : argument.substring(0, argument.length() - 1);
      long length = Math.multiplyExact(Long.parseLong(digits), 1L << (exponent * 10));
      if (arguments.size() == 1 && length > 0 && (target == JDBCType.BLOB || length <= Integer.MAX_VALUE)) {
        return length;
      }
    } catch (ArithmeticException | NumberFormatException ignored) {
      // Report malformed or overflowing lengths consistently as SQL syntax errors.
    }
    throw SqlExceptions.syntaxFailure("Invalid binary CAST length: " + cast.getColDataType());
  }

  /**
   * Rejects known noncharacter, nonbinary operands before evaluating rows.
   * Character-to-binary conversion is supported using UTF-8.
   *
   * @param cast
   *          SQL CAST declaration
   * @param sources
   *          scoped operand schema resolver
   * @throws IllegalArgumentException
   *           if the source or length is invalid, carrying SQLState 42000
   */
  public static void validateBinaryCast(CastExpression cast, Function<Expression, Schema> sources) {
    binaryLength(cast);
    if (cast.getColDataType() == null) {
      return;
    }
    JDBCType target = declaredJdbcType(cast.getColDataType().getDataType());
    if (target == null || !JdbcTypeMapper.isBinaryType(target.getVendorTypeNumber())) {
      return;
    }
    Expression operand = ExpressionEvaluator.unwrapParenthesis(cast.getLeftExpression());
    CastExpression inner = CastExpressions.asCast(operand);
    if (inner != null && inner.getColDataType() != null) {
      JDBCType source = declaredJdbcType(inner.getColDataType().getDataType());
      if (source == JDBCType.CLOB || source == JDBCType.NCLOB) {
        return;
      }
    }
    Schema source = JdbcTypeMapper.nonNullSchema(sources.apply(operand));
    int type = JdbcTypeMapper.mapSchemaToJdbcType(source);
    if (IntervalType.matches(source) || type != Types.NULL && type != Types.OTHER
        && !JdbcTypeMapper.isCharacterType(type) && !JdbcTypeMapper.isBinaryType(type)) {
      throw SqlExceptions.syntaxFailure("Binary CAST requires a character or binary operand");
    }
  }

  /**
   * Identifies datetime CAST targets, including explicit zone clauses and
   * aliases.
   *
   * @param cast
   *          SQL CAST declaration
   * @return whether the target is a datetime type
   */
  public static boolean isTemporalCast(CastExpression cast) {
    if (cast.isDate() || cast.isTime() || cast.isTimeStamp()) {
      return true;
    }
    String type = cast.getColDataType() == null ? null : cast.getColDataType().getDataType();
    return switch (normalizeTypeName(type)) {
      case "date", "time", "timestamp", "datetime", "timewithouttimezone", "timestampwithouttimezone",
          "timewithtimezone", "timestampwithtimezone" ->
        true;
      default -> false;
    };
  }

  /**
   * Rejects numeric-to-datetime casts before rows or conditional branches
   * execute. Unknown parameter types are checked when their values are evaluated.
   *
   * @param cast
   *          SQL CAST declaration
   * @param sources
   *          scoped operand numeric type resolver
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 if the source is numeric
   */
  public static void validateTemporalCast(CastExpression cast, Function<Expression, NumericType> sources) {
    if (!isTemporalCast(cast)) {
      return;
    }
    if (sources.apply(cast.getLeftExpression()) != null) {
      throw SqlExceptions.syntaxFailure("Cannot cast a numeric operand to a datetime type");
    }
  }

  /**
   * Rejects binary operands of functions whose signatures require characters.
   *
   * @param name
   *          function name
   * @param arguments
   *          function arguments, possibly null
   * @param sources
   *          scoped argument schema resolver
   * @throws IllegalArgumentException
   *           if an argument is binary, carrying SQLState 42000
   */
  public static void validateCharacterFunction(String name, List<? extends Expression> arguments,
      Function<Expression, Schema> sources) {
    if (name == null || arguments == null || !CHARACTER_ONLY_FUNCTIONS.contains(name.toUpperCase(Locale.ROOT))) {
      return;
    }
    for (Expression argument : arguments) {
      Schema schema = sources.apply(argument);
      if (JdbcTypeMapper.isBinaryType(JdbcTypeMapper.mapSchemaToJdbcType(schema))) {
        throw SqlExceptions.syntaxFailure(name + " requires character arguments, not binary values");
      }
    }
  }

  /**
   * Rejects incompatible binary or interval-family comparisons independently of
   * rows.
   *
   * @param left
   *          left operand
   * @param right
   *          right operand
   * @param sources
   *          scoped operand schema resolver
   * @throws IllegalArgumentException
   *           if known operand types are incompatible, carrying SQLState 42000
   */
  public static void validateBinaryComparison(Expression left, Expression right, Function<Expression, Schema> sources) {
    validateBinaryComparison(sources.apply(left), sources.apply(right));
  }

  /**
   * Compares declarations already resolved in their lexical scopes.
   *
   * @param first
   *          left operand schema, possibly unknown
   * @param second
   *          right operand schema, possibly unknown
   * @throws IllegalArgumentException
   *           if binary and nonbinary operands or interval families are mixed,
   *           carrying SQLState 42000
   */
  public static void validateBinaryComparison(Schema first, Schema second) {
    if (IntervalType.matches(first) && IntervalType.matches(second)) {
      IntervalType.qualifier(first).requireCompatible(IntervalType.qualifier(second));
    }
    int leftType = JdbcTypeMapper.mapSchemaToJdbcType(first);
    int rightType = JdbcTypeMapper.mapSchemaToJdbcType(second);
    boolean leftBinary = JdbcTypeMapper.isBinaryType(leftType);
    boolean rightBinary = JdbcTypeMapper.isBinaryType(rightType);
    boolean leftKnown = leftType != Types.NULL && (leftType != Types.OTHER || IntervalType.matches(first));
    boolean rightKnown = rightType != Types.NULL && (rightType != Types.OTHER || IntervalType.matches(second));
    if (leftBinary && !rightBinary && rightKnown || rightBinary && !leftBinary && leftKnown) {
      throw SqlExceptions.syntaxFailure("Cannot compare binary and nonbinary operands");
    }
  }

  /**
   * Maps implemented nonnumeric scalar type declarations to value schemas.
   * Numeric declarations use the numeric expression resolver. Character LOB
   * declarations remain unresolved until scalar evaluation supplies their values.
   *
   * @param typeName
   *          SQL type name, including optional precision
   * @return value schema, or null for unresolved declarations
   */
  public static Schema declaredSchema(String typeName) {
    if (typeName == null) {
      return null;
    }
    String normalized = normalizeTypeName(typeName);
    return switch (normalized) {
      case "date" -> LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
      case "time", "timewithouttimezone" -> LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
      case "timestamp", "timestampwithouttimezone", "datetime" -> TemporalValueType.JDBC_LOCAL_TIMESTAMP.schema();
      case "timewithtimezone" -> TemporalValueType.OFFSET_TIME.schema();
      case "timestampwithtimezone" -> TemporalValueType.OFFSET_TIMESTAMP.schema();
      case "boolean", "bool" -> Schema.create(Schema.Type.BOOLEAN);
      default -> {
        JDBCType type = declaredJdbcType(typeName);
        yield type == null || type == JDBCType.CLOB || type == JDBCType.NCLOB
            ? null
            : JdbcTypeMapper.declaredSchema(type);
      }
    };
  }

  /**
   * Records the declared fractional-second precision on TIME WITH TIME ZONE cast
   * declarations so character text and JSON render the source precision per
   * ISO/IEC 9075-2 6.13 GR 11 d, whatever route delivers the value. Wall-clock
   * TIME casts resolve their precision through
   * {@link IntervalExpressionTypes#resolveTemporal}; offset casts keep their
   * string storage schema and only gain the precision declaration, zero when the
   * cast declares none because the offset evaluation path truncates the value to
   * whole seconds.
   *
   * @param cast
   *          cast expression whose target may declare a precision
   * @param declared
   *          resolved target schema, not null
   * @return the declaration, carrying a precision property for TIME WITH TIME
   *         ZONE targets
   */
  static Schema offsetCastPrecision(CastExpression cast, Schema declared) {
    if (JdbcTypeMapper.mapSchemaToJdbcType(declared) != Types.TIME_WITH_TIMEZONE) {
      return declared;
    }
    Integer precision = DateTimeFunctions.castDeclaredPrecision(cast);
    Schema copy = IntervalExpressionTypes.copyWithProps(declared);
    copy.addProp("jparq.temporal.precision", Integer.toString(precision == null ? 0 : precision));
    return copy;
  }

  /**
   * Resolves the fractional-second digit count fixing the character text of a
   * TIME value cast to a character target, from the operand's declared schema per
   * ISO/IEC 9075-2 6.13 GR 11 d): a storage-backed declaration prints exactly its
   * precision, while native-precision declarations, non-time sources, and
   * declarations fixing no digit count keep the shortest valid literal form. A
   * lossless temporal descriptor without a digit declaration, such as a stored
   * LOCAL_TIME column, fixes the value representation rather than the text width,
   * so its CAST text keeps the value's own digits (#732 review). Shared by the
   * row evaluator and the literal folder so both routes render the same text.
   *
   * @param value
   *          evaluated time value
   * @param source
   *          cast operand declared schema, or null
   * @return fractional-second digit count for time text, or null for the shortest
   *         form
   */
  public static Integer characterTextPrecision(Object value, Schema source) {
    if (value instanceof OffsetTime) {
      return source != null && JdbcTypeMapper.mapSchemaToJdbcType(source) == Types.TIME_WITH_TIMEZONE
          ? IntervalExpressionTypes.declaredPrecisionOrNull(source)
          : null;
    }
    if (!(value instanceof Time) && !(value instanceof LocalTime)) {
      return null;
    }
    if (source == null || IntervalExpressionTypes.isNativePrecision(source)) {
      return null;
    }
    if (JdbcTypeMapper.mapSchemaToJdbcType(source) != Types.TIME) {
      return null;
    }
    Integer declared = IntervalExpressionTypes.declaredPrecisionOrNull(source);
    if (declared != null) {
      return declared;
    }
    if (TemporalValueType.fromSchema(source) != null) {
      // A lossless descriptor keeps the value's stored digits instead of a
      // zero-width guess drawn from its missing digit declaration.
      return null;
    }
    int storage = IntervalExpressionTypes.logicalPrecision(source.getLogicalType());
    return storage > 0 ? storage : null;
  }

  /**
   * Normalizes SQL type names while retaining clauses following precision.
   *
   * @param typeName
   *          SQL type name, possibly including precision
   * @return normalized name, or an empty string for null
   */
  public static String normalizeTypeName(String typeName) {
    return typeName == null ? "" : DateTimeFunctions.normalizeTypeName(TYPE_ARGUMENTS.matcher(typeName).replaceAll(""));
  }

  /**
   * Identifies character, binary, and LOB declarations for shared validation.
   *
   * @param typeName
   *          SQL type name, possibly including precision
   * @return declared JDBC type, or null for other declarations
   */
  public static JDBCType declaredJdbcType(String typeName) {
    return switch (normalizeTypeName(typeName)) {
      case "char", "character" -> JDBCType.CHAR;
      case "nchar", "nationalcharacter", "nationalchar" -> JDBCType.NCHAR;
      case "nvarchar", "nationalcharactervarying" -> JDBCType.NVARCHAR;
      case "varchar", "charactervarying", "string", "text" -> JDBCType.VARCHAR;
      case "clob", "characterlargeobject" -> JDBCType.CLOB;
      case "nclob", "nationalcharacterlargeobject" -> JDBCType.NCLOB;
      case "blob", "binarylargeobject" -> JDBCType.BLOB;
      case "binary" -> JDBCType.BINARY;
      case "varbinary", "binaryvarying" -> JDBCType.VARBINARY;
      default -> null;
    };
  }

}
