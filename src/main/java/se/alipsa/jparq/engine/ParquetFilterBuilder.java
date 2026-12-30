package se.alipsa.jparq.engine;

import static org.apache.parquet.filter2.predicate.FilterApi.*;
import static se.alipsa.jparq.engine.ExpressionEvaluator.unwrapParenthesis;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.ExpressionVisitorAdapter;
import net.sf.jsqlparser.expression.NotExpression;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.operators.conditional.AndExpression;
import net.sf.jsqlparser.expression.operators.conditional.OrExpression;
import net.sf.jsqlparser.expression.operators.relational.Between;
import net.sf.jsqlparser.expression.operators.relational.EqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ExpressionList;
import net.sf.jsqlparser.expression.operators.relational.GreaterThan;
import net.sf.jsqlparser.expression.operators.relational.GreaterThanEquals;
import net.sf.jsqlparser.expression.operators.relational.InExpression;
import net.sf.jsqlparser.expression.operators.relational.IsNullExpression;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;
import net.sf.jsqlparser.expression.operators.relational.MinorThan;
import net.sf.jsqlparser.expression.operators.relational.MinorThanEquals;
import net.sf.jsqlparser.expression.operators.relational.NotEqualsTo;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.schema.Column;
import net.sf.jsqlparser.statement.select.ParenthesedSelect;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.io.api.Binary;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.helper.LiteralConverter;

/**
 * Best-effort translator from JSQLParser Expression -> Parquet FilterPredicate.
 */
public final class ParquetFilterBuilder {
  private static final ThreadLocal<Boolean> BOUND_VALUES = new ThreadLocal<>();

  /** Largest IN list considered for pushdown; larger lists stay in Java. */
  private static final int MAX_PUSHED_IN_VALUES = 20;

  private ParquetFilterBuilder() {
  }

  /**
   * Translates predicates using the current correlated binding frame. This scope
   * is used at execution time for reusable plans and during construction of
   * per-row join statements. Predicates built here capture current values and
   * must not be retained across binding frames.
   *
   * @param translation
   *          predicate translation to perform
   * @param <T>
   *          translation result type
   * @return translation result
   */
  public static <T> T withCorrelatedBindings(Supplier<T> translation) {
    Boolean previous = BOUND_VALUES.get();
    BOUND_VALUES.set(true);
    try {
      return translation.get();
    } finally {
      if (previous == null) {
        BOUND_VALUES.remove();
      } else {
        BOUND_VALUES.set(previous);
      }
    }
  }

  /**
   * Try to build a Parquet FilterPredicate; return empty if expression isn’t
   * fully pushdownable.
   *
   * @param avroSchema
   *          the Avro schema of the Parquet data
   * @param where
   *          the WHERE expression
   * @return optional FilterPredicate
   */
  public static Optional<FilterPredicate> build(Schema avroSchema, Expression where) {
    if (where == null) {
      return Optional.empty();
    }
    return tryBuild(avroSchema, normalize(where, false));
  }

  /**
   * Internal recursive builder for Parquet FilterPredicate.
   *
   * @param schema
   *          the Avro schema of the Parquet data
   * @param expression
   *          the expression subtree to translate
   * @return an Optional with the predicate if the subtree is fully supported;
   *         empty otherwise
   */
  private static Optional<FilterPredicate> tryBuild(Schema schema, Expression expression) {
    Expression exp = unwrap(expression);

    if (exp instanceof AndExpression and) {
      var l = tryBuild(schema, and.getLeftExpression());
      var r = tryBuild(schema, and.getRightExpression());
      if (l.isPresent() && r.isPresent()) {
        return Optional.of(and(l.get(), r.get()));
      }
      return Optional.empty();
    }
    if (exp instanceof OrExpression or) {
      var l = tryBuild(schema, or.getLeftExpression());
      var r = tryBuild(schema, or.getRightExpression());
      if (l.isPresent() && r.isPresent()) {
        return Optional.of(or(l.get(), r.get()));
      }
      return Optional.empty();
    }
    if (exp instanceof IsNullExpression isNull && isNull.getLeftExpression() instanceof Column col) {
      Schema.Field field = findFieldCaseInsensitive(schema, col.getColumnName());
      if (field == null) {
        return Optional.empty();
      }
      Schema base = AvroCoercions.effectiveSchema(field.schema());
      String name = field.name();
      FilterPredicate predicate = switch (base.getType()) {
        case INT -> isNull.isNot() ? notEq(intColumn(name), null) : eq(intColumn(name), null);
        case LONG -> isNull.isNot() ? notEq(longColumn(name), null) : eq(longColumn(name), null);
        case FLOAT -> isNull.isNot() ? notEq(floatColumn(name), null) : eq(floatColumn(name), null);
        case DOUBLE -> isNull.isNot() ? notEq(doubleColumn(name), null) : eq(doubleColumn(name), null);
        case BOOLEAN -> isNull.isNot() ? notEq(booleanColumn(name), null) : eq(booleanColumn(name), null);
        case STRING -> isNull.isNot() ? notEq(binaryColumn(name), null) : eq(binaryColumn(name), null);
        default -> null;
      };
      return Optional.ofNullable(predicate);
    }
    if (exp instanceof Between b) {
      // Only a column on the left guarantees that the upper bound rejects NaN.
      boolean standalone = !(b.getLeftExpression() instanceof Column);
      return expandBetween(b, e -> comparison(schema, e, standalone));
    }

    if (exp instanceof InExpression in) {
      return expandIn(in, e -> comparison(schema, e, true));
    }

    return comparison(schema, exp, true);
  }

  /**
   * Expands a BETWEEN into the conjunction of its two bound predicates.
   * 
   * @param between
   *          the BETWEEN expression
   * @param builder
   *          builds the predicate for one synthetic comparison expression
   * @return the conjunction, or empty when the expression is negated or a bound
   *         is unsupported
   */
  private static Optional<FilterPredicate> expandBetween(Between between,
      Function<Expression, Optional<FilterPredicate>> builder) {
    if (between.isNot()) {
      // Normalization rewrites NOT BETWEEN into an OR; reject it defensively so
      // a caller that skips normalization cannot drop matching rows.
      return Optional.empty();
    }
    Optional<FilterPredicate> lower = builder
        .apply(new GreaterThanEquals(between.getLeftExpression(), between.getBetweenExpressionStart()));
    Optional<FilterPredicate> upper = builder
        .apply(new MinorThanEquals(between.getLeftExpression(), between.getBetweenExpressionEnd()));
    return lower.isPresent() && upper.isPresent() ? Optional.of(and(lower.get(), upper.get())) : Optional.empty();
  }

  /**
   * Expands an IN list into the disjunction of its membership predicates.
   * 
   * @param in
   *          the IN expression
   * @param builder
   *          builds the predicate for one list member
   * @return the disjunction, or empty when the expression is negated, the list is
   *         empty, exceeds {@link #MAX_PUSHED_IN_VALUES}, or a member is
   *         unsupported
   */
  private static Optional<FilterPredicate> expandIn(InExpression in,
      Function<Expression, Optional<FilterPredicate>> builder) {
    if (in.isNot()) {
      // Normalization rewrites plain NOT IN into an AND of negations; reject it
      // defensively so a caller that skips normalization cannot silently drop
      // matching rows.
      return Optional.empty();
    }
    if (!(in.getRightExpression() instanceof ExpressionList<?> list) || list.isEmpty()
        || list.size() > MAX_PUSHED_IN_VALUES) {
      return Optional.empty();
    }
    Optional<FilterPredicate> disjunction = Optional.empty();
    for (Expression value : list) {
      Optional<FilterPredicate> member = builder.apply(new EqualsTo(in.getLeftExpression(), value));
      if (member.isEmpty()) {
        return Optional.empty();
      }
      disjunction = disjunction.isPresent() ? Optional.of(or(disjunction.get(), member.get())) : member;
    }
    return disjunction;
  }

  private static Schema.Field findFieldCaseInsensitive(Schema schema, String name) {
    Schema.Field f = schema.getField(name);
    if (f != null) {
      return f;
    }
    String target = Identifier.lookupKey(name);
    for (Schema.Field sf : schema.getFields()) {
      if (target != null && target.equals(Identifier.lookupKey(sf.name()))) {
        return sf;
      }
    }
    return null;
  }

  /**
   * Build a simple column-operator-literal comparison predicate; returns empty if
   * the expression is not of supported form.
   *
   * @param schema
   *          the Avro schema of the Parquet data
   * @param e
   *          the expression to translate
   * @param standalone
   *          {@code true} when the comparison is pushed on its own, so it must
   *          not match NaN on FLOAT and DOUBLE columns (which PyArrow leaves out
   *          of the statistics); {@code false} when another conjunct rejects NaN
   * @return optional FilterPredicate if pushdownable; empty otherwise
   */
  private static Optional<FilterPredicate> comparison(Schema schema, Expression e, boolean standalone) {
    if (!(e instanceof BinaryExpression be)) {
      return Optional.empty();
    }
    return orient(be)
        .flatMap(oriented -> buildColOpLit(schema, oriented.column(), oriented.op(), oriented.operand(), standalone));
  }

  /**
   * A binary comparison oriented as column operator literal.
   * 
   * @param column
   *          the compared column
   * @param op
   *          the comparison operator, swapped for the reversed operand order
   * @param operand
   *          the non-column operand
   */
  private record OrientedComparison(Column column, BinaryExpression op, Expression operand) {
  }

  /**
   * Orients a binary expression as a column compared against a non-column
   * operand, swapping the operator when the column appears on the right.
   * 
   * @param be
   *          the binary expression
   * @return the oriented comparison, or empty when the expression does not pit a
   *         column against a single non-column operand
   */
  private static Optional<OrientedComparison> orient(BinaryExpression be) {
    Expression left = unwrap(be.getLeftExpression());
    Expression right = unwrap(be.getRightExpression());
    if (left instanceof Column col && !(right instanceof Column)) {
      return Optional.of(new OrientedComparison(col, be, right));
    }
    if (right instanceof Column col && !(left instanceof Column)) {
      // swap: lit <op> col => col <op-swapped> lit
      return Optional.of(new OrientedComparison(col, swap(be), left));
    }
    return Optional.empty();
  }

  /**
   * Convert \"LIT OP COL\" into \"COL OP' LIT\" by swapping operator direction.
   *
   * @param be
   *          the original binary operator
   * @return a BinaryExpression representing the swapped operator
   */
  private static BinaryExpression swap(BinaryExpression be) {
    String op = be.getStringExpression();
    return switch (op) {
      case "=" -> new EqualsTo();
      case "<" -> new GreaterThan();
      case ">" -> new MinorThan();
      case "<=" -> new GreaterThanEquals();
      case ">=" -> new MinorThanEquals();
      case "<>", "!=" -> new NotEqualsTo();
      default -> be;
    };
  }

  /**
   * Build a predicate for column vs literal using the provided operator.
   *
   * @param avroSchema
   *          the Avro schema of the Parquet data
   * @param colExpr
   *          the column expression
   * @param op
   *          the operator (already adjusted for operand order)
   * @param operand
   *          the literal expression, possibly wrapped in parentheses
   * @param standalone
   *          whether the comparison is pushed on its own (see
   *          {@link #comparison(Schema, Expression, boolean)})
   * @return optional FilterPredicate; empty if schema/type or operator is
   *         unsupported
   */
  private static Optional<FilterPredicate> buildColOpLit(Schema avroSchema, Column colExpr, BinaryExpression op,
      Expression operand, boolean standalone) {
    String col = colExpr.getColumnName();
    Schema.Field f = findFieldCaseInsensitive(avroSchema, col);
    if (f == null) {
      return Optional.empty();
    }

    Schema effective = AvroCoercions.effectiveSchema(f.schema());
    col = f.name();
    Optional<Object> resolved = literalValue(operand);
    if (resolved.isEmpty()) {
      return Optional.empty();
    }
    Object lit = resolved.get();
    Object coerced = AvroCoercions.coerceLiteral(lit, effective);
    if (coerced == null) {
      return Optional.empty();
    }
    try {
      if (effective.getLogicalType() instanceof LogicalTypes.Decimal decimal) {
        return decimalPredicate(effective, decimal, col, op, lit);
      }
      if (LogicalTypes.date().equals(effective.getLogicalType())) {
        if (!(coerced instanceof Date date)) {
          return Optional.empty();
        }
        coerced = date.toLocalDate().toEpochDay();
      } else if (AvroCoercions.isTimestamp(effective)) {
        if (!(coerced instanceof Timestamp timestamp)) {
          return Optional.empty();
        }
        long seconds = AvroCoercions.isLocalTimestamp(effective)
            ? timestamp.toLocalDateTime().toEpochSecond(ZoneOffset.UTC)
            : timestamp.toInstant().getEpochSecond();
        long units = AvroCoercions.timestampUnits(effective);
        coerced = BigDecimal.valueOf(seconds).multiply(BigDecimal.valueOf(units))
            .add(BigDecimal.valueOf(timestamp.getNanos()).multiply(BigDecimal.valueOf(units)).movePointLeft(9));
      }
      return switch (effective.getType()) {
        case INT -> {
          BigDecimal bound = integralBound(coerced, op, Integer.MIN_VALUE, Integer.MAX_VALUE);
          yield bound == null
              ? Optional.empty()
              : Optional.ofNullable(buildInt(intColumn(col), op, bound.intValueExact()));
        }
        case LONG -> {
          BigDecimal bound = integralBound(coerced, op, Long.MIN_VALUE, Long.MAX_VALUE);
          yield bound == null
              ? Optional.empty()
              : Optional.ofNullable(buildLong(longColumn(col), op, bound.longValueExact()));
        }
        case FLOAT -> {
          Float value = floatLiteral(coerced);
          yield value == null || !floatingOperatorAllowed(op, standalone)
              ? Optional.empty()
              : Optional.ofNullable(buildFloat(floatColumn(col), op, value));
        }
        case DOUBLE -> {
          Double value = doubleLiteral(coerced);
          yield value == null || !floatingOperatorAllowed(op, standalone)
              ? Optional.empty()
              : Optional.ofNullable(buildDouble(doubleColumn(col), op, value));
        }
        case BOOLEAN -> coerced instanceof Boolean bool
            ? Optional.ofNullable(buildBoolean(booleanColumn(col), op, bool))
            : Optional.empty();
        case STRING -> switch (op.getStringExpression()) {
          case "=" -> {
            String key = PadSpaceCollation.key(coerced.toString());
            var column = binaryColumn(col);
            FilterPredicate range = and(gtEq(column, Binary.fromString(key)), lt(column, Binary.fromString(key + "!")));
            yield Optional.of(and(range, userDefined(column, new CharacterPredicate(key, "="))));
          }
          case "<>", "!=", "<", ">", "<=", ">=" -> Optional
              .of(userDefined(binaryColumn(col), new CharacterPredicate(coerced.toString(), op.getStringExpression())));
          default -> Optional.empty();
        };
        default -> Optional.empty();
      };
    } catch (ArithmeticException | NumberFormatException exception) {
      return Optional.empty();
    }
  }

  /**
   * Builds a conservative physical predicate for a TIME comparison, BETWEEN, or
   * IN against a TIME column. The caller keeps the original expression as the
   * residual, so every row the predicate admits is decoded and rechecked in Java:
   * stored times outside 00:00:00 to 24:00:00 still raise 22008 instead of
   * matching or failing on their raw physical value. Rows the predicate excludes
   * outright are pruned before decoding and are therefore not validated.
   * 
   * @param schema
   *          the Avro file schema
   * @param expression
   *          the normalized WHERE expression
   * @return the physical predicate, or empty when no TIME comparison applies
   */
  private static Optional<FilterPredicate> timePredicate(Schema schema, Expression expression) {
    if (expression instanceof Between between) {
      return expandBetween(between, e -> timeComparison(schema, e));
    }
    if (expression instanceof InExpression in) {
      return expandIn(in, e -> timeComparison(schema, e));
    }
    return timeComparison(schema, expression);
  }

  /**
   * Builds the physical predicate for one comparison between a TIME column and a
   * TIME literal, in either operand order.
   * 
   * @param schema
   *          the Avro file schema
   * @param expression
   *          the comparison expression
   * @return the physical predicate, or empty when the comparison does not pit a
   *         TIME column against a TIME literal
   */
  private static Optional<FilterPredicate> timeComparison(Schema schema, Expression expression) {
    if (!(expression instanceof BinaryExpression be)) {
      return Optional.empty();
    }
    Optional<OrientedComparison> oriented = orient(be);
    if (oriented.isEmpty()) {
      return Optional.empty();
    }
    OrientedComparison comparison = oriented.get();
    Schema.Field field = findFieldCaseInsensitive(schema, comparison.column().getColumnName());
    if (field == null) {
      return Optional.empty();
    }
    Schema effective = AvroCoercions.effectiveSchema(field.schema());
    if (!AvroCoercions.isTime(effective)) {
      return Optional.empty();
    }
    Optional<Object> resolved = literalValue(comparison.operand());
    if (resolved.isEmpty()) {
      return Optional.empty();
    }
    Object coerced = AvroCoercions.coerceLiteral(resolved.get(), effective);
    return coerced instanceof Time time ? timeBound(effective, field.name(), comparison.op(), time) : Optional.empty();
  }

  /**
   * Builds the physical predicate for a TIME comparison in the column's physical
   * units. Decoded TIME values carry millisecond precision, so a time-micros
   * bound is widened to the enclosing millisecond: equality becomes a half-open
   * range and each ordering operator shifts to the millisecond boundary its
   * truncated comparison requires. A time-millis column stores milliseconds and
   * compares directly.
   * 
   * @param effective
   *          the effective TIME schema of the column
   * @param column
   *          the physical column name
   * @param op
   *          the comparison operator
   * @param time
   *          the TIME literal
   * @return the physical predicate, or empty when the physical type or operator
   *         is unsupported
   */
  private static Optional<FilterPredicate> timeBound(Schema effective, String column, BinaryExpression op, Time time) {
    // toLocalTime returns a LocalTime, so millis always lies within [0,
    // 86_400_000).
    long millis = DateTimeFunctions.toLocalTime(time).toNanoOfDay() / 1_000_000L;
    if (effective.getLogicalType() instanceof LogicalTypes.TimeMillis) {
      return effective.getType() == Schema.Type.INT
          ? Optional.ofNullable(buildInt(intColumn(column), op, (int) millis))
          : Optional.empty();
    }
    if (effective.getType() != Schema.Type.LONG) {
      return Optional.empty();
    }
    var c = longColumn(column);
    long lower = millis * 1_000L;
    long upper = lower + 1_000L;
    return switch (op.getStringExpression()) {
      case "=" -> Optional.of(and(gtEq(c, lower), lt(c, upper)));
      case "<>", "!=" -> Optional.of(and(or(lt(c, lower), gtEq(c, upper)), notEq(c, null)));
      case "<" -> Optional.of(lt(c, lower));
      case "<=" -> Optional.of(lt(c, upper));
      case ">" -> Optional.of(gtEq(c, upper));
      case ">=" -> Optional.of(gtEq(c, lower));
      default -> Optional.empty();
    };
  }

  /**
   * Convert a literal to the exact float the column compares against.
   *
   * @param coerced
   *          the coerced literal
   * @return the float value, or {@code null} when pushing it down could disagree
   *         with the Java engine: a non-numeric, non-finite or zero value (the
   *         record-level filter orders {@code -0.0} below {@code 0.0}), or a
   *         decimal that is not the shortest representation of the float
   */
  private static Float floatLiteral(Object coerced) {
    if (!(coerced instanceof BigDecimal exact)) {
      return null;
    }
    float value = exact.floatValue();
    if (!Float.isFinite(value) || value == 0.0f || new BigDecimal(Float.toString(value)).compareTo(exact) != 0) {
      return null;
    }
    return value;
  }

  /**
   * Convert a literal to the exact double the column compares against.
   *
   * @param coerced
   *          the coerced literal
   * @return the double value, or {@code null} when pushing it down could disagree
   *         with the Java engine: a non-numeric, non-finite or zero value (the
   *         record-level filter orders {@code -0.0} below {@code 0.0}), or a
   *         decimal that is not the shortest representation of the double
   */
  private static Double doubleLiteral(Object coerced) {
    if (!(coerced instanceof BigDecimal exact)) {
      return null;
    }
    double value = exact.doubleValue();
    if (!Double.isFinite(value) || value == 0.0 || new BigDecimal(Double.toString(value)).compareTo(exact) != 0) {
      return null;
    }
    return value;
  }

  /**
   * Check that a floating-point comparison can be pushed down. NaN is the largest
   * value in the SQL order but PyArrow leaves it out of row-group and page
   * statistics, so a standalone {@code >}, {@code >=} or {@code <>} could skip
   * pages whose only matching rows are NaN.
   *
   * @param op
   *          the comparison operator
   * @param standalone
   *          whether no other conjunct rejects NaN
   * @return {@code true} if the operator may be pushed down
   */
  private static boolean floatingOperatorAllowed(BinaryExpression op, boolean standalone) {
    return !standalone || switch (op.getStringExpression()) {
      case "=", "<", "<=" -> true;
      default -> false;
    };
  }

  /**
   * Restricts translation to literals and execution-scoped binding slots;
   * ordinary SQL functions and computed operands remain in Java.
   */
  private static boolean isLiteral(Expression expression) {
    if (Boolean.TRUE.equals(BOUND_VALUES.get()) && expression instanceof net.sf.jsqlparser.expression.Function function
        && CorrelatedBindings.matches(function)) {
      return true;
    }
    if (expression instanceof net.sf.jsqlparser.expression.CastExpression cast) {
      return isLiteral(cast.getLeftExpression());
    }
    if (expression instanceof net.sf.jsqlparser.expression.SignedExpression signed) {
      if (!isLiteral(signed.getExpression())) {
        return false;
      }
      try {
        LiteralConverter.toLiteral(signed);
        return true;
      } catch (IllegalArgumentException failure) {
        return false;
      }
    }
    return LiteralConverter.isLiteral(expression);
  }

  /**
   * Resolves a comparison operand to its literal value, reinterpreting non-string
   * literals numerically when possible.
   *
   * @param operand
   *          the comparison operand, possibly wrapped in parentheses
   * @return the literal value, or empty when the operand is not a literal
   */
  private static Optional<Object> literalValue(Expression operand) {
    Expression litExpr = unwrap(operand);
    if (!isLiteral(litExpr)) {
      return Optional.empty();
    }
    Object lit = LiteralConverter.toLiteral(litExpr);
    // String and temporal literals keep their converted value; only other
    // literals are reinterpreted numerically for exact decimal comparison.
    // java.util.Date covers the sql Date, Time and Timestamp types.
    if (!(litExpr instanceof StringValue) && !(lit instanceof java.util.Date)) {
      try {
        lit = new BigDecimal(litExpr.toString());
      } catch (NumberFormatException ignored) {
        /* Keep nonnumeric literals. */
      }
    }
    return Optional.ofNullable(lit);
  }

  /** Converts exact decimal values to their Parquet physical representation. */
  private static Optional<FilterPredicate> decimalPredicate(Schema schema, LogicalTypes.Decimal decimal, String column,
      BinaryExpression op, Object literal) {
    BigDecimal value = new BigDecimal(literal.toString()).setScale(decimal.getScale(), RoundingMode.UNNECESSARY);
    if (value.precision() > decimal.getPrecision()) {
      return Optional.empty();
    }
    var unscaled = value.unscaledValue();
    String physical = schema.getProp("jparq.physicalType");
    if ("INT32".equals(physical)) {
      return Optional.ofNullable(buildInt(intColumn(column), op, unscaled.intValueExact()));
    }
    if ("INT64".equals(physical)) {
      return Optional.ofNullable(buildLong(longColumn(column), op, unscaled.longValueExact()));
    }
    if (schema.getType() != Schema.Type.BYTES && schema.getType() != Schema.Type.FIXED
        || schema.getType() == Schema.Type.FIXED && unscaled.toByteArray().length > schema.getFixedSize()) {
      return Optional.empty();
    }
    return Optional
        .of(userDefined(binaryColumn(column), new DecimalBinaryPredicate(unscaled, op.getStringExpression())));
  }

  /** Rounds an integral bound without truncation or overflow. */
  private static BigDecimal integralBound(Object value, BinaryExpression op, long min, long max) {
    if (!(value instanceof Number)) {
      return null;
    }
    BigDecimal number = new BigDecimal(value.toString());
    if (number.compareTo(BigDecimal.valueOf(min)) < 0 || number.compareTo(BigDecimal.valueOf(max)) > 0) {
      return null;
    }
    String operator = op.getStringExpression();
    if (("=".equals(operator) || "<>".equals(operator) || "!=".equals(operator))
        && number.stripTrailingZeros().scale() > 0) {
      return null;
    }
    return number.setScale(0,
        "<".equals(operator) || ">=".equals(operator) ? RoundingMode.CEILING : RoundingMode.FLOOR);
  }

  /**
   * Build an int predicate for the given operator and value.
   *
   * @param c
   *          the Parquet int column
   * @param op
   *          the binary operator
   * @param v
   *          the literal value
   * @return FilterPredicate, or null if the operator is unsupported
   */
  private static FilterPredicate buildInt(org.apache.parquet.filter2.predicate.Operators.IntColumn c,
      BinaryExpression op, int v) {
    return switch (op.getStringExpression()) {
      case "=" -> eq(c, v);
      case "<" -> lt(c, v);
      case ">" -> gt(c, v);
      case "<=" -> ltEq(c, v);
      case ">=" -> gtEq(c, v);
      case "<>", "!=" -> and(notEq(c, v), notEq(c, null));
      default -> null;
    };
  }

  /**
   * Build a long predicate for the given operator and value.
   *
   * @param c
   *          the Parquet long column
   * @param op
   *          the binary operator
   * @param v
   *          the literal value
   * @return FilterPredicate, or null if the operator is unsupported
   */
  private static FilterPredicate buildLong(org.apache.parquet.filter2.predicate.Operators.LongColumn c,
      BinaryExpression op, long v) {
    return switch (op.getStringExpression()) {
      case "=" -> eq(c, v);
      case "<" -> lt(c, v);
      case ">" -> gt(c, v);
      case "<=" -> ltEq(c, v);
      case ">=" -> gtEq(c, v);
      case "<>", "!=" -> and(notEq(c, v), notEq(c, null));
      default -> null;
    };
  }

  /**
   * Build a float predicate for the given operator and value.
   *
   * @param c
   *          the Parquet float column
   * @param op
   *          the binary operator
   * @param v
   *          the literal value
   * @return FilterPredicate, or null if the operator is unsupported
   */
  private static FilterPredicate buildFloat(org.apache.parquet.filter2.predicate.Operators.FloatColumn c,
      BinaryExpression op, float v) {
    return switch (op.getStringExpression()) {
      case "=" -> eq(c, v);
      case "<" -> lt(c, v);
      case ">" -> gt(c, v);
      case "<=" -> ltEq(c, v);
      case ">=" -> gtEq(c, v);
      case "<>", "!=" -> and(notEq(c, v), notEq(c, null));
      default -> null;
    };
  }

  /**
   * Build a double predicate for the given operator and value.
   *
   * @param c
   *          the Parquet double column
   * @param op
   *          the binary operator
   * @param v
   *          the literal value
   * @return FilterPredicate, or null if the operator is unsupported
   */
  private static FilterPredicate buildDouble(org.apache.parquet.filter2.predicate.Operators.DoubleColumn c,
      BinaryExpression op, double v) {
    return switch (op.getStringExpression()) {
      case "=" -> eq(c, v);
      case "<" -> lt(c, v);
      case ">" -> gt(c, v);
      case "<=" -> ltEq(c, v);
      case ">=" -> gtEq(c, v);
      case "<>", "!=" -> and(notEq(c, v), notEq(c, null));
      default -> null;
    };
  }

  /**
   * Build a boolean predicate for the given operator and value.
   *
   * @param c
   *          the Parquet boolean column
   * @param op
   *          the binary operator
   * @param v
   *          the literal value
   * @return FilterPredicate, or null if the operator is unsupported for boolean
   */
  private static FilterPredicate buildBoolean(org.apache.parquet.filter2.predicate.Operators.BooleanColumn c,
      BinaryExpression op, boolean v) {
    return switch (op.getStringExpression()) {
      case "=" -> eq(c, v);
      case "<>", "!=" -> and(notEq(c, v), notEq(c, null));
      default -> null; // no ordering for booleans
    };
  }

  /**
   * Predicate and residual planned atomically so no conjunct is lost.
   * 
   * @param predicate
   *          the optional physical predicate
   * @param residual
   *          the remaining SQL predicate, or null
   */
  public record PushdownSplit(Optional<FilterPredicate> predicate, Expression residual) {
  }

  /**
   * Splits supported AND terms from residual expressions. An OR whose branches
   * all translate exactly is pushed with no residual; otherwise it is pushed as a
   * conservative predicate when every branch admits one, and the whole OR is kept
   * as the residual.
   * 
   * @param schema
   *          the Avro file schema
   * @param where
   *          the SQL predicate, or null
   * @return a predicate and its residual
   */
  public static PushdownSplit split(Schema schema, Expression where) {
    return splitNormalized(schema, where == null ? null : normalize(where, false));
  }

  /**
   * Splits an expression already in negation normal form, trying the exact
   * translation at most once per node so planning stays linear in the number of
   * expression nodes.
   *
   * @param schema
   *          the Avro file schema
   * @param expression
   *          the normalized WHERE expression
   * @return the physical predicate and the residual expression
   */
  private static PushdownSplit splitNormalized(Schema schema, Expression expression) {
    if (expression == null) {
      return new PushdownSplit(Optional.empty(), null);
    }
    Expression exp = unwrap(expression);
    if (exp instanceof AndExpression and) {
      return combineAnd(splitNormalized(schema, and.getLeftExpression()),
          splitNormalized(schema, and.getRightExpression()));
    }
    if (exp instanceof OrExpression or) {
      return splitOr(schema, or);
    }
    return splitLeaf(schema, exp);
  }

  /**
   * Splits an OR: when both branches translate exactly, the OR is pushed with no
   * residual; otherwise it is pushed only when every branch admits a predicate,
   * and the whole OR stays in the residual so admitted rows are rechecked in
   * Java.
   *
   * @param schema
   *          the Avro file schema
   * @param orExpression
   *          the OR expression
   * @return the physical predicate and the residual expression
   */
  private static PushdownSplit splitOr(Schema schema, OrExpression orExpression) {
    PushdownSplit left = splitNormalized(schema, orExpression.getLeftExpression());
    if (left.predicate().isEmpty()) {
      return new PushdownSplit(Optional.empty(), orExpression);
    }
    PushdownSplit right = splitNormalized(schema, orExpression.getRightExpression());
    if (right.predicate().isEmpty()) {
      return new PushdownSplit(Optional.empty(), orExpression);
    }
    FilterPredicate predicate = or(left.predicate().get(), right.predicate().get());
    return left.residual() == null && right.residual() == null
        ? new PushdownSplit(Optional.of(predicate), null)
        : new PushdownSplit(Optional.of(predicate), orExpression);
  }

  /**
   * Splits a leaf expression: the exact translation when it applies, otherwise a
   * conservative physical predicate with the leaf kept as residual, so admitted
   * rows are decoded and revalidated in Java (issue 359). A LIKE contributes a
   * UTF-8 prefix range, a TIME comparison, BETWEEN, or IN contributes bounds in
   * the column's physical units.
   *
   * @param schema
   *          the Avro file schema
   * @param exp
   *          the leaf expression
   * @return the physical predicate and the residual expression
   */
  private static PushdownSplit splitLeaf(Schema schema, Expression exp) {
    Optional<FilterPredicate> exact = tryBuild(schema, exp);
    if (exact.isPresent()) {
      return new PushdownSplit(exact, null);
    }
    Optional<FilterPredicate> prefix = prefixPredicate(schema, exp);
    if (prefix.isPresent()) {
      return new PushdownSplit(prefix, exp);
    }
    return new PushdownSplit(timePredicate(schema, exp), exp);
  }

  /**
   * Combines two splits of an AND's operands: the predicate keeps whichever parts
   * are present, and the residual joins the non-null residuals.
   *
   * @param left
   *          the split of the left operand
   * @param right
   *          the split of the right operand
   * @return the combined split
   */
  private static PushdownSplit combineAnd(PushdownSplit left, PushdownSplit right) {
    Optional<FilterPredicate> predicate = left.predicate().isEmpty()
        ? right.predicate()
        : right.predicate().isEmpty()
            ? left.predicate()
            : Optional.of(and(left.predicate().get(), right.predicate().get()));
    Expression residual = left.residual() == null
        ? right.residual()
        : right.residual() == null ? left.residual() : new AndExpression(left.residual(), right.residual());
    return new PushdownSplit(predicate, residual);
  }

  /**
   * Builds a conservative unsigned UTF-8 prefix range while retaining LIKE in
   * Java.
   */
  private static Optional<FilterPredicate> prefixPredicate(Schema schema, Expression expression) {
    if (!(expression instanceof LikeExpression like) || like.isNot() || like.getEscape() != null
        || like.getLikeKeyWord() != null && like.getLikeKeyWord() != LikeExpression.KeyWord.LIKE
        || !(like.getLeftExpression() instanceof Column column)
        || !(like.getRightExpression() instanceof StringValue pattern)) {
      return Optional.empty();
    }
    Schema.Field field = findFieldCaseInsensitive(schema, column.getColumnName());
    if (field == null || AvroCoercions.effectiveSchema(field.schema()).getType() != Schema.Type.STRING) {
      return Optional.empty();
    }
    String decodedPattern = LiteralConverter.decodeStringLiteral(pattern);
    int wildcard = decodedPattern.indexOf('%');
    if (wildcard <= 0) {
      return Optional.empty();
    }
    String prefix = decodedPattern.substring(0, wildcard);
    if (prefix.indexOf('_') >= 0) {
      return Optional.empty();
    }
    byte[] bytes = prefix.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    FilterPredicate lower = gtEq(binaryColumn(field.name()), Binary.fromConstantByteArray(bytes));
    int last = bytes.length - 1;
    while (last >= 0 && (bytes[last] & 255) == 255) {
      last--;
    }
    if (last < 0) {
      return Optional.of(lower);
    }
    byte[] upper = Arrays.copyOf(bytes, last + 1);
    upper[last]++;
    return Optional.of(and(lower, lt(binaryColumn(field.name()), Binary.fromConstantByteArray(upper))));
  }

  /** Unwraps both modern and legacy parenthesized scalar expressions. */
  private static Expression unwrap(Expression expression) {
    Expression result = unwrapParenthesis(expression);
    while (result instanceof ParenthesedExpressionList<?> list && list.size() == 1) {
      result = unwrapParenthesis(list.getFirst());
    }
    return result;
  }

  /**
   * Searches an expression tree for a subquery at any depth, so a value-list
   * member that only contains a subquery inside another expression is still
   * recognized as one.
   *
   * @param value
   *          list member to inspect
   * @return whether a subquery appears anywhere inside the member
   */
  private static boolean containsSubquery(Expression value) {
    var found = new boolean[1];
    ExpressionVisitorAdapter<Void> visitor = new ExpressionVisitorAdapter<>() {
      /** Flags the subquery; its interior cannot change the verdict. */
      @Override
      public <S> Void visit(Select select, S context) {
        found[0] = true;
        return null;
      }

      /** Flags the subquery; its interior cannot change the verdict. */
      @Override
      public <S> Void visit(ParenthesedSelect select, S context) {
        found[0] = true;
        return null;
      }
    };
    value.accept(visitor, null);
    return found[0];
  }

  /**
   * Produces SQL negation normal form without mutating the query's expression
   * tree.
   */
  private static Expression normalize(Expression expression, boolean negative) {
    Expression exp = unwrap(expression);
    if (exp instanceof NotExpression not) {
      return normalize(not.getExpression(), !negative);
    }
    if (exp instanceof AndExpression and) {
      Expression left = normalize(and.getLeftExpression(), negative);
      Expression right = normalize(and.getRightExpression(), negative);
      return negative ? new OrExpression(left, right) : new AndExpression(left, right);
    }
    if (exp instanceof OrExpression or) {
      Expression left = normalize(or.getLeftExpression(), negative);
      Expression right = normalize(or.getRightExpression(), negative);
      return negative ? new AndExpression(left, right) : new OrExpression(left, right);
    }
    if (exp instanceof Between between && (negative || between.isNot())) {
      boolean inverse = negative != between.isNot();
      Expression lower = inverse
          ? new MinorThan(between.getLeftExpression(), between.getBetweenExpressionStart())
          : new GreaterThanEquals(between.getLeftExpression(), between.getBetweenExpressionStart());
      Expression upper = inverse
          ? new GreaterThan(between.getLeftExpression(), between.getBetweenExpressionEnd())
          : new MinorThanEquals(between.getLeftExpression(), between.getBetweenExpressionEnd());
      return inverse ? new OrExpression(lower, upper) : new AndExpression(lower, upper);
    }
    if (exp instanceof InExpression in && (negative || in.isNot())
        && in.getRightExpression() instanceof ExpressionList<?> list && !list.isEmpty()
        && list.size() <= MAX_PUSHED_IN_VALUES) {
      // A NULL list member must keep the entire IN in Java.
      if (list.stream().anyMatch(value -> isLiteral(value) && LiteralConverter.toLiteral(value) == null)) {
        return negative ? new NotExpression(exp) : exp;
      }
      // A subquery anywhere inside a list member is a row candidate for the
      // Java evaluation, not a scalar term: rewriting it into a per-row conjunct
      // would enforce the scalar cardinality and degree rules the IN semantics
      // does not have, diverging from the residual filter when an earlier
      // candidate decides the comparison (issue 713).
      if (list.stream().anyMatch(ParquetFilterBuilder::containsSubquery)) {
        return negative ? new NotExpression(exp) : exp;
      }
      boolean inverse = negative != in.isNot();
      Expression result = null;
      for (Expression value : list) {
        Expression term = inverse
            ? new NotEqualsTo(in.getLeftExpression(), value)
            : new EqualsTo(in.getLeftExpression(), value);
        result = result == null ? term : inverse ? new AndExpression(result, term) : new OrExpression(result, term);
      }
      return result;
    }
    if (!negative) {
      return exp;
    }
    if (exp instanceof BinaryExpression binary) {
      if (JSqlParserSupport.isQuantifiedOperand(binary.getLeftExpression())
          || JSqlParserSupport.isQuantifiedOperand(binary.getRightExpression())) {
        return new NotExpression(exp);
      }
      BinaryExpression inverse = switch (binary.getStringExpression()) {
        case "=" -> new NotEqualsTo();
        case "<>", "!=" -> new EqualsTo();
        case "<" -> new GreaterThanEquals();
        case ">" -> new MinorThanEquals();
        case "<=" -> new GreaterThan();
        case ">=" -> new MinorThan();
        default -> null;
      };
      if (inverse != null) {
        inverse.setLeftExpression(binary.getLeftExpression());
        inverse.setRightExpression(binary.getRightExpression());
        return inverse;
      }
    }
    if (exp instanceof IsNullExpression rowNull && RowPredicates.handles(rowNull)) {
      // 8.8 NOTE 267: NOT R IS NULL equals R IS NOT NULL only for degree 1;
      // keep the negation so the residual filter rechecks the row in Java.
      return new NotExpression(exp);
    }
    if (exp instanceof IsNullExpression || exp instanceof LikeExpression) {
      try {
        Expression copy = JSqlParserSupport.parseExpression(exp.toString());
        if (copy instanceof IsNullExpression isNull) {
          isNull.setNot(!isNull.isNot());
        }
        if (copy instanceof LikeExpression like) {
          like.setNot(!like.isNot());
        }
        return copy;
      } catch (JSQLParserException exception) {
        return new NotExpression(exp);
      }
    }
    return new NotExpression(exp);
  }
}
