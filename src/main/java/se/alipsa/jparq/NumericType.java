package se.alipsa.jparq;

import java.math.BigDecimal;
import java.sql.JDBCType;
import java.sql.SQLException;
import java.sql.Types;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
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
   * @return the result type, reserving decimal carry and product digits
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
      // DECIMAL64 determines each value's scale; infer bounds at materialization.
      return new NumericType(Types.DECIMAL, 0, 0);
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
   * Converts a value to the Java representation of this type.
   *
   * @param value
   *          numeric value, or null
   * @return converted value
   * @throws SQLException
   *           if conversion would lose exact numeric data
   */
  public Object convert(Object value) throws SQLException {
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
        case Types.TINYINT -> decimal.byteValueExact();
        case Types.SMALLINT -> decimal.shortValueExact();
        case Types.INTEGER -> decimal.intValueExact();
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
      throw new SQLException("Numeric value cannot be represented by the common type: " + value, "22003", e);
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
