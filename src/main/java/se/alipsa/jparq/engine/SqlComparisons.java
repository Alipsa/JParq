package se.alipsa.jparq.engine;

import static se.alipsa.jparq.engine.SqlExceptions.syntaxFailure;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Set;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;

/**
 * SQL value comparisons shared by the expression evaluators.
 *
 * <p>
 * Character operands use the default PAD SPACE collation. Comparisons follow
 * SQL-style type coercion rules. A {@code null} return value represents SQL
 * UNKNOWN, used for NULL operands and for values that cannot be compared.
 * Floating-point values use one total order, matching PostgreSQL and DuckDB:
 * {@code -Infinity < every finite value < +Infinity < NaN}, where NaN equals
 * NaN and {@code -0.0} equals {@code 0.0}. Datetime values are comparable only
 * when they carry the same primary datetime fields (ISO/IEC 9075-2:2011,
 * 4.6.2); mixed DATE, TIME, and TIMESTAMP pairs raise SQLState 42000.
 * </p>
 */
public final class SqlComparisons {
  private static final Set<String> SUPPORTED_OPERATORS = Set.of("=", "<", ">", "<=", ">=", "<>", "!=");
  private static final int RANK_NEGATIVE_INFINITY = 0;
  private static final int RANK_FINITE = 1;
  private static final int RANK_POSITIVE_INFINITY = 2;
  private static final int RANK_NAN = 3;

  private SqlComparisons() {
  }

  /**
   * Compare two values using SQL-style type coercion rules.
   *
   * @param l
   *          non-null left-hand value
   * @param r
   *          non-null right-hand value
   * @return negative when {@code l < r}, zero when equal, positive when greater
   * @throws NullPointerException
   *           if either value is null
   * @throws IllegalArgumentException
   *           if binary and nonbinary values, a number and an interval, or
   *           datetime values with different primary datetime fields are
   *           compared; the cause carries SQLState 42000; implicit
   *           interval-to-text conversion also carries SQLState 42000. The
   *           mixed-field datetime rejection does not apply while
   *           {@link BoundParameters#active()} is true (#751)
   */
  public static int typedCompare(Object l, Object r) {
    if (l instanceof Number ln && r instanceof Number rn) {
      return compareNumbers(ln, rn);
    }
    if (l instanceof CharSequence left && r instanceof CharSequence right) {
      return PadSpaceCollation.compare(left.toString(), right.toString());
    }
    if (l instanceof Boolean && r instanceof Boolean) {
      return Boolean.compare((Boolean) l, (Boolean) r);
    }
    boolean leftBinary = l instanceof byte[] || l instanceof java.nio.ByteBuffer;
    boolean rightBinary = r instanceof byte[] || r instanceof java.nio.ByteBuffer;
    if (leftBinary || rightBinary) {
      if (!leftBinary || !rightBinary) {
        throw syntaxFailure("Cannot compare binary and nonbinary operands");
      }
      return compareBinary(binaryBytes(l), binaryBytes(r));
    }
    Object leftTemporal = TemporalOperands.comparisonValue(new TemporalOperands.Operand(l, null), r);
    Object rightTemporal = TemporalOperands.comparisonValue(new TemporalOperands.Operand(r, null), l);
    if (leftTemporal instanceof OffsetDateTime left && rightTemporal instanceof OffsetDateTime right) {
      return left.toInstant().compareTo(right.toInstant());
    }
    if (leftTemporal instanceof OffsetTime left && rightTemporal instanceof OffsetTime right) {
      return left.withOffsetSameInstant(ZoneOffset.UTC).toLocalTime()
          .compareTo(right.withOffsetSameInstant(ZoneOffset.UTC).toLocalTime());
    }
    DateTimeFields leftFields = datetimeFields(l);
    DateTimeFields rightFields = datetimeFields(r);
    if (leftFields != null && rightFields != null && leftFields != rightFields && !BoundParameters.active()) {
      throw syntaxFailure("Cannot compare " + JdbcTypeMapper.sqlTypeName(l) + " with " + JdbcTypeMapper.sqlTypeName(r)
          + "; datetime values are comparable only when they have the same fields");
    }
    if (l instanceof LocalDateTime left && r instanceof LocalDateTime right) {
      return left.compareTo(right);
    }
    if (l instanceof LocalDateTime left && r instanceof Timestamp right) {
      return left.compareTo(right.toLocalDateTime());
    }
    if (l instanceof Timestamp left && r instanceof LocalDateTime right) {
      return left.toLocalDateTime().compareTo(right);
    }
    if (l instanceof LocalTime left && r instanceof LocalTime right) {
      return left.compareTo(right);
    }
    if (l instanceof LocalTime left && r instanceof Time right) {
      return left.compareTo(DateTimeFunctions.toLocalTime(right));
    }
    if (l instanceof Time left && r instanceof LocalTime right) {
      return DateTimeFunctions.toLocalTime(left).compareTo(right);
    }
    if (l instanceof Timestamp && r instanceof Timestamp) {
      return ((Timestamp) l).compareTo((Timestamp) r);
    }
    if (l instanceof Time left && r instanceof Time right) {
      return left.compareTo(right);
    }
    if (l instanceof Date && r instanceof Date) {
      return Long.compare(((Date) l).getTime(), ((Date) r).getTime());
    }
    if (l instanceof TemporalInterval li && r instanceof TemporalInterval ri) {
      li.qualifier().requireCompatible(ri.qualifier());
      return li.compareTo(ri);
    }
    if (l instanceof Number && r instanceof TemporalInterval || l instanceof TemporalInterval && r instanceof Number) {
      throw syntaxFailure("Cannot compare a numeric value with INTERVAL; DATE differences are numeric day counts");
    }
    if (isArrayValue(l) && isArrayValue(r)) {
      return compareArrays(l, r);
    }
    return SqlText.valueOf(l).compareTo(SqlText.valueOf(r));
  }

  /**
   * Reads binary bytes without changing a buffer's position.
   *
   * @param value
   *          binary array or buffer
   * @return bytes to compare
   */
  private static byte[] binaryBytes(Object value) {
    if (value instanceof byte[] bytes) {
      return bytes;
    }
    java.nio.ByteBuffer buffer = ((java.nio.ByteBuffer) value).duplicate();
    byte[] bytes = new byte[buffer.remaining()];
    buffer.get(bytes);
    return bytes;
  }

  /**
   * Determines whether a value uses an array representation (reference array or
   * list-based container such as a computed SQL array or an Avro array).
   *
   * @param value
   *          the value to inspect
   * @return {@code true} when the value is an array or list
   */
  private static boolean isArrayValue(Object value) {
    return value instanceof Object[] || value instanceof java.util.List<?>;
  }

  /**
   * Primary datetime field sets of the datetime classes (ISO/IEC 9075-2:2011,
   * 4.6.2, Table 2). Items of datetime type are comparable only if they have the
   * same fields.
   */
  private enum DateTimeFields {
    /** YEAR, MONTH, and DAY of DATE values. */
    DATE,
    /** HOUR, MINUTE, and SECOND of TIME values. */
    TIME,
    /** YEAR through SECOND of TIMESTAMP values, with or without time zone. */
    TIMESTAMP
  }

  /**
   * Classifies a datetime value by its primary datetime fields.
   *
   * @param value
   *          the value to classify
   * @return the DATE, TIME, or TIMESTAMP field set of the value, or null when the
   *         value is not a datetime value
   */
  private static DateTimeFields datetimeFields(Object value) {
    if (value instanceof Date || value instanceof LocalDate) {
      return DateTimeFields.DATE;
    }
    if (value instanceof Time || value instanceof LocalTime || value instanceof OffsetTime) {
      return DateTimeFields.TIME;
    }
    if (value instanceof Timestamp || value instanceof LocalDateTime || value instanceof OffsetDateTime) {
      return DateTimeFields.TIMESTAMP;
    }
    return null;
  }

  /**
   * Compare two array values element by element, treating {@code Object[]} and
   * list-based arrays the same. Elements are compared recursively, so nested
   * arrays compare by content as well. Arrays are ordered lexicographically with
   * a total order: a NULL element orders before a non-NULL element, a shared
   * prefix orders the shorter array first, and arrays of equal length with
   * pair-wise equal elements are equal.
   *
   * @param l
   *          non-null left-hand array value
   * @param r
   *          non-null right-hand array value
   * @return negative when {@code l < r}, zero when equal, positive when greater
   */
  private static int compareArrays(Object l, Object r) {
    java.util.List<?> left = l instanceof Object[] array ? Arrays.asList(array) : (java.util.List<?>) l;
    java.util.List<?> right = r instanceof Object[] array ? Arrays.asList(array) : (java.util.List<?>) r;
    int shared = Math.min(left.size(), right.size());
    for (int index = 0; index < shared; index++) {
      Object leftElement = left.get(index);
      Object rightElement = right.get(index);
      if (leftElement == null || rightElement == null) {
        int comparison = Boolean.compare(leftElement != null, rightElement != null);
        if (comparison != 0) {
          return comparison;
        }
        continue;
      }
      int comparison = typedCompare(leftElement, rightElement);
      if (comparison != 0) {
        return comparison;
      }
    }
    return Integer.compare(left.size(), right.size());
  }

  /**
   * Compare two numbers using the total order shared by the Java engine and
   * Parquet pushdown: {@code -Infinity < finite values < +Infinity < NaN}. NaN
   * equals NaN and {@code -0.0} equals {@code 0.0}. Finite values are compared
   * exactly as decimals.
   *
   * @param left
   *          left-hand number
   * @param right
   *          right-hand number
   * @return negative when {@code left < right}, zero when equal, positive when
   *         greater
   * @throws NullPointerException
   *           if either number is null
   */
  public static int compareNumbers(Number left, Number right) {
    int leftRank = rank(left);
    int rightRank = rank(right);
    if (leftRank != RANK_FINITE || rightRank != RANK_FINITE) {
      return Integer.compare(leftRank, rightRank);
    }
    return new BigDecimal(left.toString()).compareTo(new BigDecimal(right.toString()));
  }

  /**
   * Classify a number as negative infinity, finite, positive infinity or NaN.
   *
   * @param number
   *          the number to classify
   * @return the rank of the number in the floating-point order
   */
  private static int rank(Number number) {
    if (!(number instanceof Double || number instanceof Float)) {
      return RANK_FINITE;
    }
    double value = number.doubleValue();
    if (Double.isNaN(value)) {
      return RANK_NAN;
    }
    if (Double.isInfinite(value)) {
      return value > 0 ? RANK_POSITIVE_INFINITY : RANK_NEGATIVE_INFINITY;
    }
    return RANK_FINITE;
  }

  /**
   * Compare values or declared temporal operands, mapping SQL UNKNOWN to
   * {@code null}.
   *
   * @param left
   *          left-hand value (may be {@code null})
   * @param right
   *          right-hand value (may be {@code null})
   * @return the comparison result, or {@code null} when either side is NULL or
   *         the values cannot be compared
   * @throws IllegalArgumentException
   *           if binary and nonbinary values, a number and an interval, or
   *           datetime values with different primary datetime fields are
   *           compared; the cause carries SQLState 42000
   */
  public static Integer compareOrUnknown(Object left, Object right) {
    if (left instanceof TemporalOperands.Operand || right instanceof TemporalOperands.Operand) {
      TemporalOperands.Operand first = left instanceof TemporalOperands.Operand operand
          ? operand
          : new TemporalOperands.Operand(left, null);
      TemporalOperands.Operand second = right instanceof TemporalOperands.Operand operand
          ? operand
          : new TemporalOperands.Operand(right, null);
      return TemporalOperands.compare(first, second);
    }
    if (left == null || right == null) {
      return null;
    }
    try {
      return typedCompare(left, right);
    } catch (RuntimeException e) {
      if (SqlExceptions.findSqlStateFailure(e) != null) {
        throw e;
      }
      return null;
    }
  }

  /**
   * Apply a comparison operator to a possibly UNKNOWN comparison result.
   *
   * @param operator
   *          textual representation of the operator ({@code =}, {@code <},
   *          {@code >}, {@code <=}, {@code >=}, {@code <>}, {@code !=})
   * @param cmp
   *          comparison result, or {@code null} for UNKNOWN
   * @return {@code true} or {@code false} when decisive, {@code null} for UNKNOWN
   * @throws IllegalArgumentException
   *           if the operator is unsupported, even for an UNKNOWN result
   */
  public static Boolean compare(String operator, Integer cmp) {
    if (!SUPPORTED_OPERATORS.contains(operator)) {
      throw new IllegalArgumentException("Unsupported operator: " + operator);
    }
    if (cmp == null) {
      return null;
    }
    return switch (operator) {
      case "=" -> cmp == 0;
      case "<" -> cmp < 0;
      case ">" -> cmp > 0;
      case "<=" -> cmp <= 0;
      case ">=" -> cmp >= 0;
      case "<>", "!=" -> cmp != 0;
      default -> throw new IllegalArgumentException("Unsupported operator: " + operator);
    };
  }

  /**
   * Compare two byte arrays using lexicographic ordering.
   *
   * @param left
   *          left-hand value, may be {@code null}
   * @param right
   *          right-hand value, may be {@code null}
   * @return negative when {@code left < right}, zero when equal, otherwise
   *         positive
   */
  private static int compareBinary(byte[] left, byte[] right) {
    if (left == right) {
      return 0;
    }
    if (left == null) {
      return -1;
    }
    if (right == null) {
      return 1;
    }
    return Arrays.compare(left, right);
  }
}
