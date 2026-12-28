package se.alipsa.jparq;

import java.math.BigDecimal;
import java.sql.JDBCType;
import java.sql.SQLDataException;
import java.sql.Types;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import se.alipsa.jparq.engine.NumericCasts;
import se.alipsa.jparq.engine.Operation;
import se.alipsa.jparq.helper.JdbcTypeMapper;

/**
 * Describes a numeric SQL type and its exact decimal bounds. Common types use
 * REAL for two REAL inputs, DOUBLE for other approximate combinations, then
 * decimal, then the widest integer type. Arithmetic operators can apply their
 * own bounds to the common family.
 *
 * @param jdbcType
 *          numeric JDBC type
 * @param precision
 *          maximum exact digit count, or zero for approximate types or unknown
 *          decimal bounds
 * @param scale
 *          decimal scale, or zero for nondecimal types
 */
public record NumericType(int jdbcType, int precision, int scale) {

  /**
   * Fractional digits a quotient reserves beyond the left operand's declared
   * scale, following the common division precision increment default.
   */
  private static final int DIVISION_SCALE_INCREMENT = 4;

  /**
   * Resolves a numeric JDBC declaration, reserving every digit of integer types.
   *
   * @param type
   *          JDBC type
   * @param precision
   *          declared decimal precision
   * @param scale
   *          declared decimal scale
   * @return numeric descriptor, or null for nonnumeric types
   */
  public static NumericType of(int type, int precision, int scale) {
    return switch (type) {
      case Types.TINYINT, Types.SMALLINT, Types.INTEGER -> new NumericType(Types.INTEGER, 10, 0);
      case Types.BIGINT -> new NumericType(Types.BIGINT, 19, 0);
      case Types.REAL -> new NumericType(Types.REAL, 0, 0);
      case Types.FLOAT, Types.DOUBLE -> new NumericType(Types.DOUBLE, 0, 0);
      case Types.NUMERIC, Types.DECIMAL -> new NumericType(Types.DECIMAL, Math.max(1, precision), Math.max(0, scale));
      default -> null;
    };
  }

  /**
   * Resolves a numeric materialized column using retained decimal bounds.
   *
   * @param type
   *          JDBC type
   * @param schema
   *          value schema, or null
   * @return numeric descriptor, or null for nonnumeric types
   */
  public static NumericType of(int type, Schema schema) {
    LogicalTypes.Decimal decimal = schema != null && schema.getLogicalType() instanceof LogicalTypes.Decimal d
        ? d
        : null;
    return of(type, decimal == null ? 0 : decimal.getPrecision(), decimal == null ? 0 : decimal.getScale());
  }

  /**
   * Finds a common type wide enough for either input without decimal rounding.
   *
   * @param other
   *          other numeric type
   * @return common numeric descriptor
   */
  public NumericType common(NumericType other) {
    if (jdbcType == Types.REAL && other.jdbcType == Types.REAL) {
      return this;
    }
    if (jdbcType == Types.DOUBLE || other.jdbcType == Types.DOUBLE || jdbcType == Types.REAL
        || other.jdbcType == Types.REAL) {
      return of(Types.DOUBLE, 0, 0);
    }
    if (jdbcType == Types.DECIMAL || other.jdbcType == Types.DECIMAL) {
      int commonScale = Math.max(scale, other.scale);
      int integerDigits = Math.max(precision - scale, other.precision - other.scale);
      return of(Types.DECIMAL, integerDigits + commonScale, commonScale);
    }
    return of(jdbcType == Types.BIGINT || other.jdbcType == Types.BIGINT ? Types.BIGINT : Types.INTEGER, 0, 0);
  }

  /**
   * Resolves arithmetic bounds using the same numeric families as set operations.
   *
   * @param other
   *          the other operand type
   * @param operation
   *          the arithmetic operator
   * @return the result type, reserving decimal carry and product digits, or the
   *         quotient policy bounds of an exact division
   */
  public NumericType arithmetic(NumericType other, Operation operation) {
    NumericType common = common(other);
    if (common.jdbcType == Types.DOUBLE || common.jdbcType == Types.REAL) {
      return of(Types.DOUBLE, 0, 0);
    }
    if (jdbcType == Types.DECIMAL && precision == 0 || other.jdbcType == Types.DECIMAL && other.precision == 0) {
      return new NumericType(Types.DECIMAL, 0, 0);
    }
    if (operation == Operation.DIV) {
      // Both operands are exact with known bounds here: the approximate and
      // unbounded cases returned above. ISO/IEC 9075-2 6.27 SR 1d leaves the
      // precision and scale of an exact quotient implementation-defined, so
      // the quotient policy bounds of the operand declarations are the declared
      // result type, independent of the returned rows (#382).
      return divisionReport(other);
    }
    if (common.jdbcType != Types.DECIMAL) {
      return of(Types.BIGINT, 0, 0);
    }
    return switch (operation) {
      case ADD, SUB -> of(Types.DECIMAL, common.precision + 1, common.scale);
      case MUL -> of(Types.DECIMAL, precision + other.precision, scale + other.scale);
      case MOD ->
        of(Types.DECIMAL, Math.min(precision - scale, other.precision - other.scale) + common.scale, common.scale);
      default -> throw new IllegalArgumentException("Unsupported arithmetic operator: " + operation);
    };
  }

  /**
   * Reports the implementation-defined decimal bounds of an exact quotient.
   * ISO/IEC 9075-2 6.27 SR 1d leaves the precision and scale of division
   * implementation-defined; this policy reserves the left operand's scale plus
   * the greater of four fractional digits and the divisor's digit count plus one,
   * and enough integer digits to hold the largest representable quotient. The
   * divisor term keeps a small ratio's significant digits: a divisor declaring
   * 100000 reserves seven fractional digits, so 4 / 100000 is 0.0000400 rather
   * than 0.0000, and every divisor - decimal, column, cast, expression, or
   * literal - reserves the fractional digits its smallest nonzero ratio needs, so
   * an in-range quotient never rounds to zero. The reserved scale stays within
   * the engine's exact-digit bound, so a chained division keeps its intermediate
   * values inside that bound instead of raising the bound's overflow for a value
   * that lost no leading digit. Every exact division with known operand bounds
   * receives them, so the declared type is a fixed function of the operand
   * declarations rather than of the returned rows (#381, #382). Per 6.27 general
   * rule 5 b the quotient value is computed at these bounds and raises a numeric
   * value out of range exception when it would lose leading significant digits.
   *
   * @param other
   *          the right operand type
   * @return the quotient's declared bounds, or null when the common family is
   *         approximate or an operand's decimal bounds are unknown
   */
  public NumericType divisionReport(NumericType other) {
    NumericType common = common(other);
    if (common.jdbcType() == Types.DOUBLE || common.jdbcType() == Types.REAL) {
      return null;
    }
    if (jdbcType == Types.DECIMAL && precision == 0 || other.jdbcType() == Types.DECIMAL && other.precision() == 0) {
      return null;
    }
    int quotientScale = Math.min(scale + Math.max(DIVISION_SCALE_INCREMENT, divisorDigits(other) + 1),
        NumericCasts.MAX_DECIMAL_DIGITS);
    int integerDigits = jdbcType == Types.DECIMAL ? precision - scale : jdbcPrecision(jdbcType, precision);
    return of(Types.DECIMAL, integerDigits + other.scale + quotientScale, quotientScale);
  }

  /**
   * Reports the digit count a divisor contributes to the quotient scale: a
   * decimal operand's declared precision, or an integer operand's digit count,
   * with the normalized JDBC capacity of a whole-number type counting as the
   * divisor's digits because columns, casts, expressions, and whole-number
   * literals all carry that capacity as their declaration. A ten-digit divisor
   * therefore reserves eleven fractional digits and keeps a ratio as small as
   * 10^-10 instead of rounding it to zero (#382 review).
   *
   * @param other
   *          the right operand type
   * @return the divisor's digit count
   */
  private static int divisorDigits(NumericType other) {
    return switch (other.jdbcType) {
      case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT -> {
        int capacity = jdbcPrecision(other.jdbcType, 0);
        yield other.precision <= 0 || other.precision >= capacity ? capacity : other.precision;
      }
      default -> other.precision;
    };
  }

  /**
   * Reports standard JDBC precision without exposing literal-specific bounds.
   *
   * @return the whole-number type's precision, or this decimal/approximate
   *         precision
   */
  public int jdbcPrecision() {
    return jdbcPrecision(jdbcType, precision);
  }

  /**
   * Reports standard integer precision consistently for columns and expressions.
   *
   * @param type
   *          the JDBC type
   * @param declaredPrecision
   *          declared or inferred precision for other types
   * @return the integer type's digit capacity, or the supplied precision
   */
  public static int jdbcPrecision(int type, int declaredPrecision) {
    return switch (type) {
      case Types.TINYINT -> 3;
      case Types.SMALLINT -> 5;
      case Types.INTEGER -> 10;
      case Types.BIGINT -> 19;
      default -> declaredPrecision;
    };
  }

  /**
   * Validates an exact integer against the range of a JDBC integer type,
   * rejecting out-of-range values instead of truncating them (ISO/IEC 9075-2 6.13
   * GR 8a ii).
   *
   * @param jdbcType
   *          Types.TINYINT, Types.SMALLINT, or Types.INTEGER; other types have no
   *          integer range restriction
   * @param value
   *          exact integer value to validate
   * @return the validated value
   * @throws SQLDataException
   *           if the value is outside the target integer type's range (22003)
   */
  public static long checkRange(int jdbcType, long value) throws SQLDataException {
    long min = switch (jdbcType) {
      case Types.TINYINT -> Byte.MIN_VALUE;
      case Types.SMALLINT -> Short.MIN_VALUE;
      case Types.INTEGER -> Integer.MIN_VALUE;
      default -> Long.MIN_VALUE;
    };
    long max = switch (jdbcType) {
      case Types.TINYINT -> Byte.MAX_VALUE;
      case Types.SMALLINT -> Short.MAX_VALUE;
      case Types.INTEGER -> Integer.MAX_VALUE;
      default -> Long.MAX_VALUE;
    };
    if (value < min || value > max) {
      throw new SQLDataException(
          "Numeric value out of range for " + JDBCType.valueOf(jdbcType).getName() + ": " + value, "22003");
    }
    return value;
  }

  /**
   * Converts a value to the Java representation of this type.
   *
   * @param value
   *          numeric value, or null
   * @return converted value
   * @throws SQLDataException
   *           if conversion would lose exact numeric data (22003)
   */
  public Object convert(Object value) throws SQLDataException {
    if (value == null) {
      return null;
    }
    try {
      if ((jdbcType == Types.REAL && value instanceof Float) || (jdbcType == Types.DOUBLE && value instanceof Double)) {
        return value;
      }
      if (jdbcType == Types.REAL) {
        return ((Number) value).floatValue();
      }
      if (jdbcType == Types.DOUBLE) {
        return ((Number) value).doubleValue();
      }
      if ((jdbcType == Types.INTEGER && value instanceof Integer)
          || (jdbcType == Types.BIGINT && value instanceof Long)) {
        return value;
      }
      BigDecimal decimal = value instanceof BigDecimal bd ? bd : new BigDecimal(value.toString());
      return switch (jdbcType) {
        case Types.TINYINT, Types.SMALLINT, Types.INTEGER -> {
          long exact = checkRange(jdbcType, decimal.longValueExact());
          yield switch (jdbcType) {
            case Types.TINYINT -> (byte) exact;
            case Types.SMALLINT -> (short) exact;
            default -> (int) exact;
          };
        }
        case Types.BIGINT -> decimal.longValueExact();
        case Types.DECIMAL -> {
          BigDecimal scaled = decimal.setScale(scale);
          if (scaled.precision() > precision) {
            throw new ArithmeticException("Decimal precision overflow");
          }
          yield scaled;
        }
        default -> throw new IllegalStateException("Unsupported numeric type: " + jdbcType);
      };
    } catch (ArithmeticException | NumberFormatException e) {
      throw new SQLDataException("Numeric value cannot be represented by the common type: " + value, "22003", e);
    }
  }

  /**
   * Builds the schema used to preserve the common type through materialization.
   * TINYINT and SMALLINT retain their JDBC declaration on the shared Avro INT
   * storage schema so schema-only metadata channels keep the narrow type (#371).
   *
   * @return nonnullable Avro value schema, or null for unknown decimal bounds
   */
  public Schema schema() {
    return switch (jdbcType) {
      case Types.TINYINT, Types.SMALLINT -> JdbcTypeMapper.declaredSchema(JDBCType.valueOf(jdbcType));
      case Types.INTEGER -> Schema.create(Schema.Type.INT);
      case Types.BIGINT -> Schema.create(Schema.Type.LONG);
      case Types.REAL -> Schema.create(Schema.Type.FLOAT);
      case Types.DOUBLE -> Schema.create(Schema.Type.DOUBLE);
      case Types.DECIMAL ->
        precision == 0 ? null : LogicalTypes.decimal(precision, scale).addToSchema(Schema.create(Schema.Type.BYTES));
      default -> throw new IllegalStateException("Unsupported numeric type: " + jdbcType);
    };
  }
}
