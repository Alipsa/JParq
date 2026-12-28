package se.alipsa.jparq.engine;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.SQLDataException;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.helper.JdbcTypeMapper;

/**
 * Shares numeric conversion and range validation across CAST, exact decimal
 * arithmetic, aggregate results, and JDBC getters.
 */
public final class NumericCasts {
  /**
   * Maximum exact decimal digits accepted by exact decimal arithmetic (#362).
   * Bounds the rescaling and long-division work of BigDecimal operations, so a
   * single extreme operand cannot cause multi-second, very large allocations.
   */
  public static final int MAX_DECIMAL_DIGITS = 1000;

  /** Prevents utility class instantiation. */
  private NumericCasts() {
  }

  /**
   * Converts inputs to a finite numeric target while rejecting overflow.
   *
   * @param value
   *          the input, possibly null; numbers, numeric text, and booleans are
   *          supported, and other objects are parsed from their string form
   * @param type
   *          the resolved numeric target
   * @param target
   *          the declared SQL target type for diagnostics
   * @return the converted number, truncating integer fractions toward zero, or
   *         null for null input
   * @throws IllegalArgumentException
   *           if the input is invalid (22018) or out of range (22003)
   */
  public static Number convert(Object value, NumericCastTarget type, String target) {
    if (value == null) {
      return null;
    }
    BigDecimal decimal = toBigDecimal(value);
    try {
      switch (type) {
        case REAL:
          float result = decimal.floatValue();
          if (!Float.isFinite(result)) {
            throw new ArithmeticException("Floating-point overflow");
          }
          return result;
        case DOUBLE:
          double doubleResult = decimal.doubleValue();
          if (!Double.isFinite(doubleResult)) {
            throw new ArithmeticException("Floating-point overflow");
          }
          return doubleResult;
        default:
          // Bound the integer digits before rescaling to avoid expanding extreme
          // exponents.
          long digits = (long) decimal.precision() - decimal.scale();
          if (digits > 19 && decimal.signum() != 0) {
            throw new ArithmeticException("Integer overflow");
          }
          BigDecimal integer = digits <= 0 ? BigDecimal.ZERO : decimal.setScale(0, RoundingMode.DOWN);
          long exact = integer.longValueExact();
          return switch (type) {
            case TINYINT -> (byte) NumericType.checkRange(type.numericType().jdbcType(), exact);
            case SMALLINT -> (short) NumericType.checkRange(type.numericType().jdbcType(), exact);
            case INTEGER -> (int) NumericType.checkRange(type.numericType().jdbcType(), exact);
            default -> exact;
          };
      }
    } catch (ArithmeticException | SQLDataException exception) {
      String message = "Cannot cast numeric value '" + SqlExceptions.diagnosticValue(value) + "' to " + target
          + ": value out of range";
      throw new IllegalArgumentException(message, new SQLDataException(message, "22003", exception));
    }
  }

  /**
   * Converts a decimal value to a DOUBLE result, rejecting overflow.
   *
   * @param value
   *          the decimal value
   * @param overflowMessage
   *          the diagnostic message used when the value overflows the DOUBLE
   *          range
   * @return the finite double value
   * @throws IllegalArgumentException
   *           if the value overflows the DOUBLE range (22003)
   */
  public static double toFiniteDouble(BigDecimal value, String overflowMessage) {
    double result = value.doubleValue();
    if (!Double.isFinite(result)) {
      throw SqlExceptions.numericRangeFailure(overflowMessage);
    }
    return result;
  }

  /**
   * Converts a finite numeric input without leaking unclassified parse errors.
   *
   * @param value
   *          the input, possibly null; numbers, numeric text, and booleans are
   *          supported, and other objects are parsed from their string form
   * @return the decimal value, with booleans represented as zero or one, or null
   *         for null input
   * @throws IllegalArgumentException
   *           if conversion fails, carrying SQLState 22018
   */
  public static BigDecimal toBigDecimal(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof BigDecimal bd) {
      return bd;
    }
    if (value instanceof Boolean bool) {
      return bool ? BigDecimal.ONE : BigDecimal.ZERO;
    }
    try {
      return new BigDecimal(value.toString().trim());
    } catch (NumberFormatException exception) {
      String message = "Cannot cast value '" + SqlExceptions.diagnosticValue(value) + "' to a numeric value";
      throw new IllegalArgumentException(message, new SQLDataException(message, "22018", exception));
    }
  }

  /**
   * Bounds an exact decimal operand for arithmetic (#362): rejects operands whose
   * exact digit count would make BigDecimal arithmetic rescale or long-divide
   * into multi-second, very large work. The count covers the integer digits
   * ({@code precision - scale}) and the fractional digits ({@code scale}), so
   * extreme exponents in either direction are rejected before any operation runs.
   * Trailing zeros carry no exact digits, so an operand beyond the bound that
   * fits once its trailing zeros are stripped is compacted instead of rejected: a
   * quotient such as 2000 padded to the declared scale 1000 counts 1004 digits
   * but loses no leading significant digit (ISO/IEC 9075-2 6.27 general rule 5 b
   * rejects only a lost leading digit), and the compacted operand keeps the
   * arithmetic work inside the bound. Stripping can push the scale below zero and
   * render the value in scientific notation, so the compacted scale is clamped at
   * zero: the compacted 2000 keeps scale 0 and reads as 2000 like the main
   * branch, not as 2E+3 (#382 review). A zero carries a single digit of
   * magnitude, but scale-aligned operations expand a zero's exponent into the
   * result, so a zero beyond the bound is normalized to plain zero instead of
   * rejected. Because every operand stays within the bound, the operations on the
   * operands, and the results they produce, stay cheap.
   *
   * @param value
   *          the non-null decimal operand
   * @return the operand, compacted to a non-negative scale when its trailing
   *         zeros carried it beyond the bound, or {@link BigDecimal#ZERO} when it
   *         was a zero beyond the bound
   * @throws IllegalArgumentException
   *           if the operand needs more than {@link #MAX_DECIMAL_DIGITS} exact
   *           digits (22003)
   */
  public static BigDecimal toBoundedDecimal(BigDecimal value) {
    if (value.signum() == 0) {
      return Math.abs((long) value.scale()) > MAX_DECIMAL_DIGITS ? BigDecimal.ZERO : value;
    }
    if (exactDigits(value) > MAX_DECIMAL_DIGITS) {
      BigDecimal compact = value.stripTrailingZeros();
      if (exactDigits(compact) > MAX_DECIMAL_DIGITS) {
        throw SqlExceptions
            .numericRangeFailure("DECIMAL arithmetic overflow: more than " + MAX_DECIMAL_DIGITS + " exact digits");
      }
      return compact.scale() < 0 ? compact.setScale(0) : compact;
    }
    return value;
  }

  /**
   * Counts the exact digits of a decimal operand: the integer digits
   * ({@code precision - scale}) and the fractional digits ({@code scale}), so
   * extreme exponents in either direction are covered (#362).
   *
   * @param value
   *          the non-null decimal operand
   * @return its exact digit count
   */
  private static long exactDigits(BigDecimal value) {
    return Math.max((long) value.precision() - value.scale(), 0L) + Math.max(value.scale(), 0L);
  }

  /**
   * Bounds a rounding-scale argument and converts it in a single parse (#362
   * review): the bound is checked on the unnarrowed value, so a huge scale cannot
   * wrap into a small {@code int} and silently change the result, and non-finite
   * values are rejected instead of narrowing to zero. Checking and converting
   * separately would parse the argument twice under different rules and could
   * disagree. Only numeric operands are accepted, so a BOOLEAN or other
   * non-numeric argument is rejected the way arithmetic rejects it instead of
   * being coerced (#664).
   *
   * @param scale
   *          the unnarrowed rounding-scale argument, possibly null
   * @return the rounding scale, or null for null input
   * @throws IllegalArgumentException
   *           if the scale is non-finite or beyond {@link #MAX_DECIMAL_DIGITS} in
   *           absolute value (22003), not a whole number (22023), numeric text
   *           fails to parse (22018), or the argument is not a numeric operand
   *           (42000), as for BOOLEAN
   */
  public static Integer toBoundedScale(Object scale) {
    if (scale == null) {
      return null;
    }
    BigDecimal value = toNumericOperand(scale);
    if (value.abs().compareTo(BigDecimal.valueOf(MAX_DECIMAL_DIGITS)) > 0) {
      throw SqlExceptions
          .numericRangeFailure("DECIMAL arithmetic overflow: rounding scale beyond " + MAX_DECIMAL_DIGITS);
    }
    try {
      return value.intValueExact();
    } catch (ArithmeticException failure) {
      throw SqlExceptions.invalidParameterValue("Rounding scale must be a whole number");
    }
  }

  /**
   * Converts an arithmetic operand to a decimal without leaking unclassified
   * parse errors, applying the numeric-operand rule: BOOLEAN is not a numeric
   * operand and must be converted with an explicit CAST (#664). Numbers of any
   * magnitude convert exactly, non-finite approximate values are classified as
   * 22003 instead of reaching {@code BigDecimal.valueOf}'s raw parse error,
   * numeric text follows the CAST rules (trimmed, classified as 22018 when
   * invalid), and any other type is rejected by its SQL type name (#664).
   *
   * @param value
   *          the non-null arithmetic operand
   * @return the decimal value
   * @throws IllegalArgumentException
   *           if the text is not numeric (SQLState 22018), the approximate value
   *           is NaN or infinite (SQLState 22003), or the operand type is not
   *           numeric (SQLState 42000), as for BOOLEAN
   */
  public static BigDecimal toNumericOperand(Object value) {
    if (value instanceof BigDecimal bd) {
      return bd;
    }
    if (value instanceof BigInteger bi) {
      return new BigDecimal(bi);
    }
    if (value instanceof Number num) {
      if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
        return BigDecimal.valueOf(num.longValue());
      }
      double doubleValue = num.doubleValue();
      if (!Double.isFinite(doubleValue)) {
        throw SqlExceptions.numericRangeFailure("Numeric value out of range: " + SqlExceptions.diagnosticValue(value));
      }
      return BigDecimal.valueOf(doubleValue);
    }
    if (value instanceof CharSequence text) {
      return toBigDecimal(text);
    }
    throw SqlExceptions.syntaxFailure(JdbcTypeMapper.sqlTypeName(value) + " is not a numeric operand");
  }

}
