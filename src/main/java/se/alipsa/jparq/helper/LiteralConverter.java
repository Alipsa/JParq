package se.alipsa.jparq.helper;

import static se.alipsa.jparq.engine.SqlExceptions.describe;
import static se.alipsa.jparq.engine.SqlExceptions.syntaxFailure;
import static se.alipsa.jparq.engine.function.NumericFunctions.toBigDecimal;

import java.math.BigDecimal;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.Time;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.util.HexFormat;
import net.sf.jsqlparser.expression.BooleanValue;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.HexValue;
import net.sf.jsqlparser.expression.IntervalExpression;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import org.apache.avro.Schema;
import se.alipsa.jparq.engine.ArrayExpressionSchemas;
import se.alipsa.jparq.engine.CorrelatedBindings;
import se.alipsa.jparq.engine.NumericCasts;
import se.alipsa.jparq.engine.ScalarExpressionSchemas;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.function.DateTimeFunctions;

/** Converts JSqlParser Expression literals to Java Objects. */
public class LiteralConverter {

  /**
   * Constructor for LiteralConverter.
   */
  public LiteralConverter() {
    // empty
  }

  /**
   * Identifies literal nodes shared by scalar evaluation and predicate pushdown.
   * Casts and unary signs require separate operand validation.
   *
   * @param expression
   *          the parsed expression
   * @return whether the node represents a literal, including binary hex literals
   */
  public static boolean isLiteral(Expression expression) {
    return expression instanceof StringValue || expression instanceof LongValue || expression instanceof DoubleValue
        || expression instanceof NullValue || expression instanceof BooleanValue || expression instanceof HexValue
        || expression instanceof DateTimeLiteralExpression || expression instanceof DateValue
        || expression instanceof TimeValue || expression instanceof TimestampValue;
  }

  /**
   * Applies a unary sign using the numeric conversion rules of arithmetic.
   *
   * @param value
   *          evaluated operand, including numeric text (surrounding whitespace is
   *          trimmed), an interval, or NULL
   * @param expression
   *          the signed expression; diagnostics omit internal correlated bindings
   * @return the signed value or NULL; a signed whole-number literal keeps
   *         {@code Integer} when its value fits, and larger whole numbers use
   *         {@code Long} (#382 review); a signed zero keeps positive zero
   * @throws IllegalArgumentException
   *           if conversion fails (SQLState 22018), BIGINT negation overflows
   *           (SQLState 22003), or the operand type is invalid (SQLState 42000)
   */
  public static Object applySign(Object value, SignedExpression expression) {
    char sign = expression.getSign();
    if (value == null) {
      return null;
    }
    if (value instanceof TemporalInterval interval) {
      return sign == '-' ? interval.negate() : interval;
    }
    if (sign == '-' && value instanceof BigDecimal && expression.getExpression() instanceof LongValue literal
        && literal.getBigIntegerValue().negate().bitLength() < 64) {
      return literal.getBigIntegerValue().negate().longValueExact();
    }
    if (value instanceof Number || value instanceof CharSequence) {
      try {
        if (value instanceof Double || value instanceof Float) {
          double number = ((Number) value).doubleValue();
          double signed = sign == '-' ? -number : number;
          // A signed zero keeps positive zero: Java's -0.0 would split
          // grouping, DISTINCT, and UNION results on the sign of a zero that
          // compares equal (#696 tracks signed zeros in grouping keys).
          return signed == 0.0 ? 0.0 : signed;
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
          long number = ((Number) value).longValue();
          long signed;
          try {
            signed = sign == '-' ? Math.negateExact(number) : number;
          } catch (ArithmeticException failure) {
            throw new IllegalArgumentException("BIGINT unary sign overflow",
                new SQLDataException("BIGINT unary sign overflow", "22003", failure));
          }
          // A unary sign does not change a whole-number literal's declared
          // integer family: -7 keeps the INTEGER bounds of its digits and
          // returns Integer like 7, so the reported type and getObject agree
          // (#382 review). Column and other non-literal operands keep the
          // BIGINT promotion of arithmetic (#232).
          if (value instanceof Integer && signed >= Integer.MIN_VALUE && signed <= Integer.MAX_VALUE
              && isWholeNumberLiteral(expression.getExpression())) {
            return (int) signed;
          }
          return signed;
        }
        BigDecimal number = value instanceof CharSequence ? NumericCasts.toBigDecimal(value) : toBigDecimal(value);
        return sign == '-' ? number.negate() : number;
      } catch (IllegalArgumentException failure) {
        SQLException classified = SqlExceptions.findSqlStateFailure(failure);
        if (!(failure instanceof NumberFormatException)
            && (classified == null || !"22018".equals(classified.getSQLState()))) {
          throw failure;
        }
        String message = "Cannot convert unary sign operand to a numeric value: " + describe(expression);
        Throwable cause = classified == null ? failure : classified.getCause();
        throw new IllegalArgumentException(message, new SQLDataException(message, "22018", cause));
      }
    }
    throw syntaxFailure("Unary sign requires a numeric or interval operand: " + describe(expression));
  }

  /**
   * Reports whether a signed expression's operand is a whole-number literal, seen
   * through parentheses.
   *
   * @param operand
   *          the operand of the signed expression
   * @return whether the operand is a bare or parenthesized whole-number literal
   */
  private static boolean isWholeNumberLiteral(Expression operand) {
    Expression inner = operand;
    if (inner instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      inner = list.getFirst();
    }
    return inner instanceof LongValue;
  }

  /**
   * Converts a JSqlParser Expression literal to a Java Object. String literals
   * decode SQL doubled apostrophes once, while dollar-quoted strings stay
   * literal.
   *
   * @param e
   *          the expression
   * @return the corresponding Java Object
   * @throws IllegalArgumentException
   *           if a signed literal has an invalid operand, with SQLState 22018 for
   *           numeric conversion failures, 22003 for an approximate numeric
   *           literal beyond the approximate range (the prepare-time syntax
   *           validation rejects it with 42000 first), or 42000 for invalid types
   *           or malformed hex literals (which require pairs of hexadecimal
   *           digits)
   */
  @SuppressWarnings({
      "PMD.AvoidDecimalLiteralsInBigDecimalConstructor", "PMD.EmptyCatchBlock", "checkstyle:NeedBraces"
  })
  public static Object toLiteral(Expression e) {
    if (e instanceof Function function && CorrelatedBindings.isReserved(function)) {
      return CorrelatedBindings.value(function);
    }
    if (e instanceof NullValue) {
      return null;
    }
    if (e instanceof StringValue sv) {
      return decodeStringLiteral(sv);
    }
    if (e instanceof HexValue hex) {
      try {
        // The parser can include trailing whitespace in a hex token.
        String token = hex.getValue().strip();
        int end = token.endsWith("'") ? token.length() - 1 : token.length();
        return HexFormat.of().parseHex(token, 2, end);
      } catch (IllegalArgumentException failure) {
        throw syntaxFailure("Invalid binary hex literal: " + describe(hex));
      }
    }
    if (e instanceof LongValue lv) {
      var value = lv.getBigIntegerValue();
      if (value.bitLength() < 32) {
        return value.intValue();
      }
      if (value.bitLength() < 64) {
        return value.longValue();
      }
      return new BigDecimal(value);
    }
    if (e instanceof DoubleValue dv) {
      String text = dv.toString();
      // An approximate numeric literal (a mantissa with an exponent, ISO/IEC
      // 9075-2 5.3 SR 23) has an approximate numeric value; an exact numeric
      // literal such as 2.5 (SR 22) stays a DECIMAL (#607). NOTE 111 makes
      // overflow — a value beyond the representable approximate range — the
      // only syntax error for the literal: prepare-time syntax validation
      // rejects it with 42000, and this check is the conversion-level
      // backstop. Underflow is not an error — the value is the closest member
      // of the type obtained by rounding, zero (5.3 GR 5) — and a Java
      // negative zero is normalized to positive zero so grouping, DISTINCT,
      // and UNION do not split on the sign of a zero that compares equal
      // (#696 tracks signed zeros in grouping keys).
      if (text.indexOf('e') >= 0 || text.indexOf('E') >= 0) {
        double parsed = Double.parseDouble(text);
        if (Double.isInfinite(parsed)) {
          throw SqlExceptions.numericRangeFailure("approximate numeric literal out of range: " + text);
        }
        return Double.valueOf(parsed == 0.0 ? 0.0 : parsed);
      }
      return new BigDecimal(text);
    }
    if (e instanceof SignedExpression se) {
      return toSignedLiteral(se);
    }
    if (e instanceof CastExpression cast) {
      Object value = toLiteral(cast.getLeftExpression());
      return DateTimeFunctions.castLiteral(cast, value, foldedTimeTextPrecision(cast, value));
    }
    if (e instanceof BooleanValue bv) {
      return bv.getValue();
    }
    if (e instanceof TimeKeyExpression tk) {
      return DateTimeFunctions.evaluateTimeKey(tk);
    }
    if (e instanceof DateTimeLiteralExpression temporal) {
      String value = new StringValue(temporal.getValue()).getValue();
      return switch (temporal.getType()) {
        case DATE -> DateTimeFunctions.toDate(value);
        case TIME -> DateTimeFunctions.toTime(value);
        case TIMESTAMP, DATETIME -> DateTimeFunctions.toTimestamp(value);
        default -> throw new IllegalArgumentException("Unsupported temporal literal type: " + temporal.getType());
      };
    }
    if (e instanceof TimeValue time) {
      return time.getValue();
    }
    if (e instanceof DateValue dv) {
      return dv.getValue(); // java.sql.Date
    }
    if (e instanceof TimestampValue tv) {
      return tv.getValue(); // java.sql.Timestamp
    }
    if (e instanceof IntervalExpression interval) {
      return DateTimeFunctions.toInterval(interval);
    }
    try {
      return new BigDecimal(e.toString());
    } catch (Exception ignore) {
    }
    return e.toString();
  }

  /**
   * Resolves the fractional-second digit count fixing the character text of a
   * folded TIME-to-character cast from the operand's declared schema, the same
   * source the row-evaluation path reads, so both routes render the same text
   * (ISO/IEC 9075-2 6.13 GR 11 d). Only time values consume the digit count, so
   * casts of other value shapes skip the lookup. Folded operands are
   * literal-only, so the column and subquery resolvers stay empty.
   *
   * @param cast
   *          character CAST being folded
   * @param value
   *          the folded operand value
   * @return fractional-second digit count for time text, or null for the shortest
   *         valid form
   */
  private static Integer foldedTimeTextPrecision(CastExpression cast, Object value) {
    if (!(value instanceof Time) && !(value instanceof LocalTime) && !(value instanceof OffsetTime)) {
      return null;
    }
    try {
      Schema source = ArrayExpressionSchemas.resolve(cast.getLeftExpression(), column -> null, select -> null);
      return ScalarExpressionSchemas.characterTextPrecision(value, source);
    } catch (IllegalArgumentException incompatible) {
      // An operand whose declaration cannot be resolved keeps the shortest
      // valid text form, matching the row-evaluation fallback.
      return null;
    }
  }

  /**
   * Decodes SQL apostrophe escapes without copying literals that have no doubled
   * apostrophes. Dollar-quoted contents remain unchanged.
   *
   * @param literal
   *          the parsed string literal
   * @return the decoded string value
   */
  public static String decodeStringLiteral(StringValue literal) {
    String raw = literal.getValue();
    return raw.indexOf("''") < 0 ? raw : literal.getNotExcapedValue();
  }

  /**
   * Converts and signs a literal operand.
   *
   * @param expression
   *          the signed expression
   * @return the signed value
   */
  private static Object toSignedLiteral(SignedExpression expression) {
    return applySign(toLiteral(expression.getExpression()), expression);
  }
}
