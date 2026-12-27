package se.alipsa.jparq.engine;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import net.sf.jsqlparser.expression.AnalyticExpression;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.CaseExpression;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DoubleValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.ExtractExpression;
import net.sf.jsqlparser.expression.LongValue;
import net.sf.jsqlparser.expression.NullValue;
import net.sf.jsqlparser.expression.SignedExpression;
import net.sf.jsqlparser.expression.TranscodingFunction;
import net.sf.jsqlparser.expression.operators.arithmetic.Addition;
import net.sf.jsqlparser.expression.operators.arithmetic.Division;
import net.sf.jsqlparser.expression.operators.arithmetic.Modulo;
import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication;
import net.sf.jsqlparser.expression.operators.arithmetic.Subtraction;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.Schema;
import se.alipsa.jparq.NumericType;
import se.alipsa.jparq.helper.JdbcTypeMapper;

/** Resolves numeric expression types from declarations before reading rows. */
public final class NumericExpressionTypes {
  private static final Set<String> AGGREGATES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX");

  /** Prevents utility class instantiation. */
  private NumericExpressionTypes() {
  }

  /**
   * Recognizes the aggregate functions whose numeric result rules are shared.
   *
   * @param name
   *          case-insensitive function name, possibly null
   * @return whether the function is COUNT, SUM, AVG, MIN, or MAX
   */
  public static boolean isAggregate(String name) {
    return name != null && AGGREGATES.contains(name.toUpperCase(Locale.ROOT));
  }

  /**
   * Resolves literals, numeric casts, scalar and datetime functions, aggregates,
   * ranking and navigation windows, CASE, and arithmetic operators.
   *
   * @param expression
   *          the expression to resolve
   * @param columns
   *          declared numeric types of source columns
   * @return the numeric type, or null when the type is unknown or nonnumeric
   */
  public static NumericType resolve(Expression expression, Function<Column, NumericType> columns) {
    return resolve(expression, columns, select -> null);
  }

  /**
   * Resolves numeric declarations without executing scalar subqueries or
   * functions.
   *
   * @param expression
   *          expression to resolve
   * @param columns
   *          declared source column types
   * @param scalarSchemas
   *          independently scoped scalar subquery declarations
   * @return numeric type, or null for unknown or nonnumeric declarations
   */
  public static NumericType resolve(Expression expression, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas) {
    return resolve(expression, columns, scalarSchemas, select -> numeric(scalarSchemas.apply(select)));
  }

  /**
   * Resolves numeric types including scalar projections with unbounded decimals.
   *
   * @param expression
   *          expression to resolve
   * @param columns
   *          declared source column types
   * @param scalarSchemas
   *          scalar schemas used to recognize untyped NULL
   * @param scalarNumbers
   *          numeric scalar declarations, including decimals without fixed bounds
   * @return numeric type, or null when unresolved or nonnumeric
   */
  public static NumericType resolve(Expression expression, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas, Function<Select, NumericType> scalarNumbers) {
    return resolve(expression, columns, scalarSchemas, scalarNumbers, column -> null);
  }

  /**
   * Resolves a whole projection expression, reporting the implementation-defined
   * decimal bounds of an exact aggregate quotient (ISO/IEC 9075-2 6.27 SR 1d).
   * Only a top-level division with an ordinary aggregate operand receives the
   * policy bounds, so row-level and window divisions keep their previous
   * inference (#381).
   *
   * @param expression
   *          projected expression to resolve
   * @param columns
   *          declared source column types
   * @param scalarSchemas
   *          scalar subquery schemas
   * @param scalarNumbers
   *          numeric scalar declarations, including unbounded decimals
   * @return numeric type, or null when unresolved or nonnumeric
   */
  public static NumericType resolveProjection(Expression expression, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas, Function<Select, NumericType> scalarNumbers) {
    return resolve(expression, columns, scalarSchemas, scalarNumbers, column -> null, true);
  }

  /**
   * Resolves a whole projection expression against scalar subquery schemas.
   *
   * @param expression
   *          projected expression to resolve
   * @param columns
   *          declared source column types
   * @param scalarSchemas
   *          scalar subquery schemas
   * @return numeric type, or null when unresolved or nonnumeric
   */
  public static NumericType resolveProjection(Expression expression, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas) {
    return resolveProjection(expression, columns, scalarSchemas, select -> numeric(scalarSchemas.apply(select)));
  }

  /**
   * Resolves a whole projection expression against declared source columns.
   *
   * @param expression
   *          projected expression to resolve
   * @param columns
   *          declared source column types
   * @return numeric type, or null when unresolved or nonnumeric
   */
  public static NumericType resolveProjection(Expression expression, Function<Column, NumericType> columns) {
    return resolveProjection(expression, columns, select -> null);
  }

  /**
   * Resolves numeric expressions with full source schemas, including DATE
   * subtraction and column-aware cast-style CONVERT argument ordering.
   *
   * @param expression
   *          expression to resolve
   * @param columns
   *          declared source column schemas
   * @param scalarSchemas
   *          independently scoped scalar subquery schemas
   * @return numeric type, or null for unknown or nonnumeric expressions
   */
  public static NumericType resolveWithSchemas(Expression expression, Function<Column, Schema> columns,
      Function<Select, Schema> scalarSchemas) {
    return resolve(expression, column -> numeric(columns.apply(column)), scalarSchemas,
        select -> numeric(scalarSchemas.apply(select)), columns);
  }

  /**
   * Resolves numeric types while retaining datetime source declarations, without
   * applying the aggregate quotient policy reserved for whole projections.
   *
   * @param expression
   *          expression to resolve
   * @param columns
   *          numeric source declarations
   * @param scalarSchemas
   *          scalar subquery schemas
   * @param scalarNumbers
   *          numeric scalar declarations, including unbounded decimals
   * @param columnSchemas
   *          full source declarations, or an unresolved schema resolver
   * @return numeric type, or null when unresolved or nonnumeric
   */
  private static NumericType resolve(Expression expression, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas, Function<Select, NumericType> scalarNumbers,
      Function<Column, Schema> columnSchemas) {
    return resolve(expression, columns, scalarSchemas, scalarNumbers, columnSchemas, false);
  }

  /**
   * Resolves numeric types with full source declarations.
   *
   * @param expression
   *          expression to resolve
   * @param columns
   *          declared source column types
   * @param scalarSchemas
   *          independently scoped scalar subquery schemas
   * @param scalarNumbers
   *          numeric scalar declarations, including decimals without fixed bounds
   * @param columnSchemas
   *          full source declarations, or an unresolved schema resolver
   * @param projection
   *          whether the expression is a whole projection, which reports the
   *          aggregate quotient policy bounds (#381)
   * @return numeric type, or null when unresolved or nonnumeric
   */
  private static NumericType resolve(Expression expression, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas, Function<Select, NumericType> scalarNumbers,
      Function<Column, Schema> columnSchemas, boolean projection) {
    if (expression instanceof TranscodingFunction) {
      CastExpression cast = CastExpressions.asCast(expression,
          name -> columnSchemas.apply(new Column(name)) != null || columns.apply(new Column(name)) != null);
      return cast == null ? null : resolve(cast, columns, scalarSchemas, scalarNumbers, columnSchemas);
    }
    if (expression instanceof Subtraction subtraction
        && isDate(subtraction.getLeftExpression(), columnSchemas, scalarSchemas)
        && isDate(subtraction.getRightExpression(), columnSchemas, scalarSchemas)) {
      return NumericType.of(Types.BIGINT, 0, 0);
    }
    if (expression instanceof Select select) {
      NumericType declared = scalarNumbers.apply(select);
      return declared == null ? numeric(scalarSchemas.apply(select)) : declared;
    }
    if (expression instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      return resolve(list.getFirst(), columns, scalarSchemas, scalarNumbers, columnSchemas);
    }
    if (expression instanceof Column column) {
      return columns.apply(column);
    }
    if (expression instanceof CaseExpression choice) {
      return commonBranches(ExpressionBranches.caseResults(choice), columns, scalarSchemas, scalarNumbers,
          columnSchemas);
    }
    if (expression instanceof ExtractExpression extract) {
      return "SECOND".equalsIgnoreCase(extract.getName())
          ? new NumericType(Types.DECIMAL, 0, 0)
          : NumericType.of(Types.BIGINT, 0, 0);
    }
    if (expression instanceof LongValue literal) {
      var integer = literal.getBigIntegerValue();
      if (integer.bitLength() < 32) {
        return new NumericType(Types.INTEGER, integer.abs().toString().length(), 0);
      }
      return integer.bitLength() < 64
          ? new NumericType(Types.BIGINT, integer.abs().toString().length(), 0)
          : decimal(new BigDecimal(integer));
    }
    if (expression instanceof DoubleValue literal) {
      return decimal(new BigDecimal(literal.toString()));
    }
    if (expression instanceof CastExpression cast && cast.getColDataType() != null) {
      String name = cast.getColDataType().getDataType().replace(" ", "").toUpperCase(Locale.ROOT);
      if (DecimalCasts.isDecimalType(name)) {
        var declared = DecimalCasts.declaredType(cast);
        NumericType operand = resolve(cast.getLeftExpression(), columns, scalarSchemas, scalarNumbers, columnSchemas);
        return declared != null
            ? NumericType.of(Types.DECIMAL, declared.getPrecision(), declared.getScale())
            : operand == null || operand.jdbcType() == Types.DOUBLE || operand.jdbcType() == Types.REAL
                ? new NumericType(Types.DECIMAL, 0, 0)
                : new NumericType(Types.DECIMAL, operand.precision(), operand.scale());
      }
      NumericCastTarget target = NumericCastTarget.fromName(name);
      return target == null ? null : target.numericType();
    }
    if (expression instanceof SignedExpression signed) {
      if (signed.getSign() == '-' && signed.getExpression() instanceof LongValue literal
          && literal.getBigIntegerValue().bitLength() >= 64 && literal.getBigIntegerValue().negate().bitLength() < 64) {
        return NumericType.of(Types.BIGINT, 0, 0);
      }
      NumericType operand = resolve(signed.getExpression(), columns, scalarSchemas, scalarNumbers, columnSchemas);
      return operand == null
          ? null
          : operand.jdbcType() == Types.DECIMAL ? operand : operand.arithmetic(operand, Operation.ADD);
    }
    if (expression instanceof net.sf.jsqlparser.expression.Function function && function.getName() != null) {
      if (CorrelatedBindings.matches(function)) {
        return numeric(CorrelatedBindings.schema(function));
      }
      String name = function.getName().toUpperCase(Locale.ROOT);
      NumericType declared = scalarFunctionType(name);
      if (declared != null) {
        return declared;
      }
      if (("COALESCE".equals(name) || "IFNULL".equals(name)) && function.getParameters() != null) {
        return commonBranches(function.getParameters(), columns, scalarSchemas, scalarNumbers, columnSchemas);
      }
      Expression argument = function.getParameters() == null || function.getParameters().isEmpty()
          ? null
          : function.getParameters().getFirst();
      if ("NULLIF".equals(name)) {
        return resolve(argument, columns, scalarSchemas, scalarNumbers, columnSchemas);
      }
      NumericType aggregate = aggregateType(name, argument, columns, scalarSchemas, scalarNumbers, columnSchemas);
      if (aggregate != null) {
        return aggregate;
      }
      if ("ABS".equals(name) && argument != null) {
        NumericType type = resolve(argument, columns, scalarSchemas, scalarNumbers, columnSchemas);
        return type == null
            ? null
            : type.jdbcType() == Types.REAL || type.jdbcType() == Types.DOUBLE
                ? new NumericType(Types.DECIMAL, 0, 0)
                : new NumericType(Types.DECIMAL, type.precision(), type.scale());
      }
    }
    if (expression instanceof AnalyticExpression analytic && analytic.getName() != null) {
      String name = analytic.getName().toUpperCase(Locale.ROOT);
      return switch (name) {
        case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE" -> NumericType.of(Types.BIGINT, 0, 0);
        case "PERCENT_RANK", "CUME_DIST" -> NumericType.of(Types.DOUBLE, 0, 0);
        case "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE" ->
          resolve(analytic.getExpression(), columns, scalarSchemas, scalarNumbers, columnSchemas);
        default -> aggregateType(name, analytic.getExpression(), columns, scalarSchemas, scalarNumbers, columnSchemas);
      };
    }
    Operation operation = operation(expression);
    if (operation != null && expression instanceof BinaryExpression binary) {
      NumericType left = resolve(binary.getLeftExpression(), columns, scalarSchemas, scalarNumbers, columnSchemas);
      NumericType right = resolve(binary.getRightExpression(), columns, scalarSchemas, scalarNumbers, columnSchemas);
      if (left == null && isNull(binary.getLeftExpression(), scalarSchemas)) {
        left = right;
      }
      if (right == null && isNull(binary.getRightExpression(), scalarSchemas)) {
        right = left;
      }
      if (left == null || right == null) {
        return null;
      }
      if (operation == Operation.DIV && projection) {
        NumericType quotient = quotientType(binary.getLeftExpression(), left, binary.getRightExpression(), right);
        if (quotient != null) {
          return quotient;
        }
      }
      return left.arithmetic(right, operation);
    }
    return null;
  }

  /**
   * Reports the declared type of an exact aggregate quotient. ISO/IEC 9075-2 6.27
   * SR 1d leaves division precision and scale implementation-defined; only a
   * division with an ordinary aggregate operand receives the policy bounds, so
   * row-level, window, and unbounded-operand divisions keep their previous
   * inference (#381).
   *
   * @param leftExpression
   *          the left operand expression
   * @param left
   *          the left operand type
   * @param rightExpression
   *          the right operand expression
   * @param right
   *          the right operand type
   * @return the quotient's declared bounds, or null when no policy applies
   */
  public static NumericType quotientType(Expression leftExpression, NumericType left, Expression rightExpression,
      NumericType right) {
    if (leftExpression instanceof AnalyticExpression || rightExpression instanceof AnalyticExpression) {
      return null;
    }
    if (!isAggregateCall(leftExpression) && !isAggregateCall(rightExpression)) {
      return null;
    }
    return left.divisionReport(right);
  }

  /**
   * Recognizes an ordinary aggregate function call, excluding window forms.
   *
   * @param expression
   *          operand expression, possibly null
   * @return whether the expression is COUNT, SUM, AVG, MIN, or MAX without OVER
   */
  private static boolean isAggregateCall(Expression expression) {
    return expression instanceof net.sf.jsqlparser.expression.Function function && function.getName() != null
        && isAggregate(function.getName());
  }

  /**
   * Shares numeric result declarations between regular and window aggregates.
   *
   * @param name
   *          normalized function name
   * @param argument
   *          aggregate operand, or null for COUNT(*)
   * @param columns
   *          declared numeric source column types
   * @param scalarSchemas
   *          scalar subquery declarations
   * @param scalarNumbers
   *          numeric scalar declarations
   * @param columnSchemas
   *          full source declarations
   * @return aggregate result type, or null for unknown or nonnumeric operands
   */
  private static NumericType aggregateType(String name, Expression argument, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas, Function<Select, NumericType> scalarNumbers,
      Function<Column, Schema> columnSchemas) {
    if ("COUNT".equals(name)) {
      return NumericType.of(Types.BIGINT, 0, 0);
    }
    if (!isAggregate(name) || argument == null) {
      return null;
    }
    NumericType type = resolve(argument, columns, scalarSchemas, scalarNumbers, columnSchemas);
    if (type == null) {
      return null;
    }
    return switch (name) {
      case "SUM" -> switch (type.jdbcType()) {
        case Types.TINYINT, Types.SMALLINT, Types.INTEGER -> NumericType.of(Types.BIGINT, 0, 0);
        case Types.REAL -> NumericType.of(Types.DOUBLE, 0, 0);
        case Types.DECIMAL ->
          type.precision() == 0 ? type : NumericType.of(Types.DECIMAL, type.precision() + 19, type.scale());
        default -> type;
      };
      case "AVG" -> NumericType.of(Types.DOUBLE, 0, 0);
      default -> type;
    };
  }

  /**
   * Combines numeric result branches without evaluating conditions or values.
   * Untyped NULL branches do not constrain the result type.
   *
   * @param branches
   *          CASE or COALESCE result branches
   * @param columns
   *          declared numeric source column types
   * @param scalarSchemas
   *          scalar subquery declarations
   * @param scalarNumbers
   *          numeric scalar declarations
   * @param columnSchemas
   *          full source declarations
   * @return common numeric type, or null if any non-NULL branch is unresolved
   */
  private static NumericType commonBranches(List<? extends Expression> branches, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas, Function<Select, NumericType> scalarNumbers,
      Function<Column, Schema> columnSchemas) {
    NumericType common = null;
    for (Expression branch : branches) {
      if (isNull(branch, scalarSchemas)) {
        continue;
      }
      NumericType type = resolve(branch, columns, scalarSchemas, scalarNumbers, columnSchemas);
      if (type == null) {
        return null;
      }
      common = common(common, type);
    }
    return common;
  }

  /**
   * Recognizes DATE declarations using the shared temporal type resolver.
   *
   * @param expression
   *          possible DATE operand
   * @param columns
   *          full source column declarations
   * @param scalarSchemas
   *          independently scoped scalar subquery declarations
   * @return whether the operand has a known DATE declaration
   */
  private static boolean isDate(Expression expression, Function<Column, Schema> columns,
      Function<Select, Schema> scalarSchemas) {
    return JdbcTypeMapper
        .mapSchemaToJdbcType(IntervalExpressionTypes.resolveTemporal(expression, columns, scalarSchemas)) == Types.DATE;
  }

  /**
   * Maps fixed scalar function declarations to their evaluated numeric families.
   *
   * @param name
   *          normalized function name
   * @return declared numeric type, or null for operand-dependent or nonnumeric
   *         functions
   */
  private static NumericType scalarFunctionType(String name) {
    return switch (name) {
      // Fixed declarations are a known deviation: the standard ties these
      // functions' result types to their arguments (#424).
      case "ROUND", "CEIL", "CEILING", "FLOOR", "TRUNC", "TRUNCATE", "MOD" -> new NumericType(Types.DECIMAL, 0, 0);
      case "SQRT", "POWER", "POW", "EXP", "LOG", "LOG10", "RAND", "RANDOM", "SIN", "COS", "TAN", "COT", "ASIN", "ACOS",
          "ATAN", "ATAN2", "DEGREES", "RADIANS", "PI" ->
        NumericType.of(Types.DOUBLE, 0, 0);
      case "SIGN", "ASCII", "UNICODE", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH", "POSITION",
          "LOCATE", "DIFFERENCE", "DAYOFWEEK", "DAYOFMONTH", "DAYOFYEAR", "HOUR", "MINUTE", "SECOND", "MONTH", "YEAR",
          "QUARTER", "WEEK" ->
        NumericType.of(Types.INTEGER, 0, 0);
      case "TIMESTAMPDIFF" -> NumericType.of(Types.BIGINT, 0, 0);
      default -> null;
    };
  }

  /**
   * Reads a numeric declaration from a nullable value schema. Retained TINYINT
   * and SMALLINT declarations keep their narrow type so type-preserving
   * expressions such as MIN, MAX, navigation windows, and scalar subqueries
   * report the operand's declared type (ISO/IEC 9075-2 10.9 SR 5f, 6.10 SR 7j v
   * and 8c).
   *
   * @param schema
   *          declared schema, possibly null
   * @return numeric descriptor, or null for unknown or nonnumeric schemas
   */
  public static NumericType numeric(Schema schema) {
    Schema value = JdbcTypeMapper.nonNullSchema(schema);
    if (value == null) {
      return null;
    }
    int type = JdbcTypeMapper.mapSchemaToJdbcType(value);
    if (type == Types.TINYINT || type == Types.SMALLINT) {
      return new NumericType(type, NumericType.jdbcPrecision(type, 0), 0);
    }
    return NumericType.of(type, value);
  }

  /**
   * Combines known numeric branches while retaining unbounded decimal
   * declarations.
   *
   * @param first
   *          accumulated numeric declaration, or null for no previous branch
   * @param second
   *          next numeric declaration, or null for an untyped NULL branch
   * @return common numeric declaration, or null when both arguments are null
   */
  public static NumericType common(NumericType first, NumericType second) {
    if (first == null || second == null) {
      return first == null ? second : first;
    }
    NumericType common = first.common(second);
    boolean unbounded = first.jdbcType() == Types.DECIMAL && first.precision() == 0
        || second.jdbcType() == Types.DECIMAL && second.precision() == 0;
    return common.jdbcType() == Types.DECIMAL && unbounded ? new NumericType(Types.DECIMAL, 0, 0) : common;
  }

  /**
   * Converts a numeric result while preserving scales of unbounded decimals.
   *
   * @param type
   *          the common result type
   * @param value
   *          selected or grouped result, possibly null
   * @return value converted to the common Java representation
   * @throws SQLException
   *           if conversion loses numeric data
   */
  public static Object convert(NumericType type, Object value) throws SQLException {
    if (value == null) {
      return null;
    }
    if (type.jdbcType() == Types.DECIMAL && type.precision() == 0) {
      return value instanceof BigDecimal ? value : new BigDecimal(value.toString());
    }
    return type.convert(value);
  }

  /**
   * Recognizes NULL operands through scalar parentheses.
   *
   * @param expression
   *          operand expression
   * @param scalarSchemas
   *          scalar subquery declarations
   * @return whether the operand is an untyped NULL
   */
  private static boolean isNull(Expression expression, Function<Select, Schema> scalarSchemas) {
    if (expression instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      return isNull(list.getFirst(), scalarSchemas);
    }
    if (expression instanceof Select select) {
      Schema schema = JdbcTypeMapper.nonNullSchema(scalarSchemas.apply(select));
      return schema != null && schema.getType() == Schema.Type.NULL;
    }
    if (expression instanceof net.sf.jsqlparser.expression.Function function && CorrelatedBindings.matches(function)) {
      Schema schema = JdbcTypeMapper.nonNullSchema(CorrelatedBindings.schema(function));
      return schema != null && schema.getType() == Schema.Type.NULL;
    }
    return expression instanceof NullValue;
  }

  /**
   * Maps a parsed arithmetic expression to its operator.
   *
   * @param expression
   *          parsed expression
   * @return the operator, or null for other expressions
   */
  public static Operation operation(Expression expression) {
    if (expression instanceof Addition) {
      return Operation.ADD;
    }
    if (expression instanceof Subtraction) {
      return Operation.SUB;
    }
    if (expression instanceof Multiplication) {
      return Operation.MUL;
    }
    if (expression instanceof Division) {
      return Operation.DIV;
    }
    return expression instanceof Modulo ? Operation.MOD : null;
  }

  /**
   * Describes an exact decimal literal, including leading fractional zeros.
   *
   * @param value
   *          literal value
   * @return its decimal bounds
   */
  private static NumericType decimal(BigDecimal value) {
    int scale = Math.max(0, value.scale());
    return NumericType.of(Types.DECIMAL, Math.max(value.precision() - value.scale(), 0) + scale, scale);
  }
}
