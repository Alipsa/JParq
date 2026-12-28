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
   * <p>
   * An exact quotient receives the implementation-defined decimal bounds of the
   * quotient policy at any expression depth: the declared type of a division
   * depends on its operands, not on where the division sits (ISO/IEC 9075-2 6.27
   * SR 1d, #381, #382).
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
   * Resolves numeric types with full source declarations, reporting the
   * implementation-defined decimal bounds of an exact quotient at any expression
   * depth: the declared type of a division depends on its operands, not on where
   * the division sits (ISO/IEC 9075-2 6.27 SR 1d, #381, #382).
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
   * @return numeric type, or null when unresolved or nonnumeric
   */
  private static NumericType resolve(Expression expression, Function<Column, NumericType> columns,
      Function<Select, Schema> scalarSchemas, Function<Select, NumericType> scalarNumbers,
      Function<Column, Schema> columnSchemas) {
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
      Expression inner = signed.getExpression();
      if (inner instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
        inner = list.getFirst();
      }
      if (signed.getSign() == '-' && inner instanceof LongValue literal
          && literal.getBigIntegerValue().bitLength() >= 64 && literal.getBigIntegerValue().negate().bitLength() < 64) {
        return NumericType.of(Types.BIGINT, 0, 0);
      }
      NumericType operand = resolve(signed.getExpression(), columns, scalarSchemas, scalarNumbers, columnSchemas);
      if (operand == null) {
        return null;
      }
      // A sign does not change a literal's declared digit count, so a negative
      // literal keeps the bounds of its digits and stays interchangeable with
      // its positive form as a quotient operand, seen through parentheses
      // (#382 review).
      return operand.jdbcType() == Types.DECIMAL || inner instanceof LongValue
          ? operand
          : operand.arithmetic(operand, Operation.ADD);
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
      if (operation == Operation.DIV
          && (isApproximateOperand(binary.getLeftExpression()) || isApproximateOperand(binary.getRightExpression()))) {
        // An operand deriving from an approximate numeric literal makes the
        // quotient approximate (ISO/IEC 9075-2 6.27 SR 2 with 5.3 SR 23),
        // including a wrapped operand such as (3.5e0 + 0); typing the literal
        // itself stays #607, so the exact quotient policy declines the division:
        // the quotient keeps unknown decimal bounds and its value inference
        // instead of being rounded at decimal bounds.
        return new NumericType(Types.DECIMAL, 0, 0);
      }
      return left.arithmetic(right, operation);
    }
    return null;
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
   * Reports whether an expression's numeric value derives from an approximate
   * numeric literal, so arithmetic on it is approximate (ISO/IEC 9075-2 6.27 SR
   * 2). An approximate numeric literal is a mantissa with an exponent, such as
   * 3.5e0 (5.3 SR 23 with the approximate numeric literal production), while a
   * decimal-point literal such as 2.5 is an exact numeric literal (5.3 SR 22) and
   * keeps the exact quotient policy. Approximateness propagates through
   * parentheses, a unary sign, the arithmetic operators, and the result branches
   * of CASE, COALESCE, IFNULL, and NULLIF, whose values come from those operands;
   * an exact cast and every other expression form defer to the resolved
   * declaration. Typing the literal itself stays #607, so the exact quotient
   * policy declines an approximate operand instead of rounding it at decimal
   * bounds (#382 review).
   *
   * @param expression
   *          candidate expression
   * @return whether the expression derives from an approximate numeric literal
   */
  public static boolean isApproximateOperand(Expression expression) {
    if (expression instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      return isApproximateOperand(list.getFirst());
    }
    if (expression instanceof SignedExpression signed) {
      return isApproximateOperand(signed.getExpression());
    }
    if (expression instanceof DoubleValue literal) {
      String text = literal.toString();
      return text.indexOf('e') >= 0 || text.indexOf('E') >= 0;
    }
    if (expression instanceof BinaryExpression binary) {
      return isApproximateOperand(binary.getLeftExpression()) || isApproximateOperand(binary.getRightExpression());
    }
    if (expression instanceof CaseExpression choice) {
      return ExpressionBranches.caseResults(choice).stream().anyMatch(NumericExpressionTypes::isApproximateOperand);
    }
    if (expression instanceof net.sf.jsqlparser.expression.Function function && function.getName() != null
        && function.getParameters() != null && !function.getParameters().isEmpty()) {
      String name = function.getName().toUpperCase(Locale.ROOT);
      if ("NULLIF".equals(name)) {
        return isApproximateOperand(function.getParameters().getFirst());
      }
      if ("COALESCE".equals(name) || "IFNULL".equals(name)) {
        return function.getParameters().stream().anyMatch(NumericExpressionTypes::isApproximateOperand);
      }
    }
    return false;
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
