package se.alipsa.jparq.engine.function;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.SQLDataException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;
import net.sf.jsqlparser.expression.BooleanValue;
import net.sf.jsqlparser.expression.CastExpression;
import net.sf.jsqlparser.expression.DateTimeLiteralExpression;
import net.sf.jsqlparser.expression.DateValue;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.Function;
import net.sf.jsqlparser.expression.IntervalExpression;
import net.sf.jsqlparser.expression.IntervalQualifier;
import net.sf.jsqlparser.expression.StringValue;
import net.sf.jsqlparser.expression.TimeKeyExpression;
import net.sf.jsqlparser.expression.TimeValue;
import net.sf.jsqlparser.expression.TimestampValue;
import net.sf.jsqlparser.statement.create.table.ColDataType;
import se.alipsa.jparq.engine.BooleanCasts;
import se.alipsa.jparq.engine.BoundParameters;
import se.alipsa.jparq.engine.DecimalCasts;
import se.alipsa.jparq.engine.IntervalCasts;
import se.alipsa.jparq.engine.IntervalExpressionTypes;
import se.alipsa.jparq.engine.NumericCastTarget;
import se.alipsa.jparq.engine.NumericCasts;
import se.alipsa.jparq.engine.ScalarExpressionSchemas;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SqlText;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;
import se.alipsa.jparq.helper.TimeValues;

/**
 * Utility methods for evaluating SQL date/time functions and literal casts.
 */
public final class DateTimeFunctions {

  /**
   * Fixed-width character targets, shared by dispatch and default-length
   * handling.
   */
  private static final Set<String> FIXED_CHARACTER_TARGETS = Set.of("char", "character", "nchar", "nationalcharacter",
      "nationalchar");

  private static final DateTimeFormatter SQL_DATE = DateTimeFormatter.ofPattern("uuuu-M-d", Locale.ROOT)
      .withResolverStyle(ResolverStyle.STRICT);
  private static final DateTimeFormatter SQL_TIME = new DateTimeFormatterBuilder().appendPattern("H:m[:s]")
      .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd().toFormatter(Locale.ROOT)
      .withResolverStyle(ResolverStyle.STRICT);
  private static final DateTimeFormatter SQL_TIMESTAMP = new DateTimeFormatterBuilder().append(SQL_DATE)
      .appendLiteral(' ').append(SQL_TIME).toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);
  /**
   * Single source of truth for the interval unit tokens and the
   * {@link ChronoUnit} each adds or diffs by, in both the {@code SQL_TSI_*} JDBC
   * constant form and the bare keyword form. Every token here is both a
   * recognized unit keyword and a resolvable unit, so the two cannot drift apart.
   * QUARTER has no {@link ChronoUnit} and is kept in {@link #QUARTER_UNITS}
   * instead.
   */
  private static final Map<String, ChronoUnit> UNIT_TO_CHRONO = Map.ofEntries(
      Map.entry("SQL_TSI_FRAC_SECOND", ChronoUnit.NANOS), Map.entry("FRAC_SECOND", ChronoUnit.NANOS),
      Map.entry("SQL_TSI_SECOND", ChronoUnit.SECONDS), Map.entry("SECOND", ChronoUnit.SECONDS),
      Map.entry("SQL_TSI_MINUTE", ChronoUnit.MINUTES), Map.entry("MINUTE", ChronoUnit.MINUTES),
      Map.entry("SQL_TSI_HOUR", ChronoUnit.HOURS), Map.entry("HOUR", ChronoUnit.HOURS),
      Map.entry("SQL_TSI_DAY", ChronoUnit.DAYS), Map.entry("DAY", ChronoUnit.DAYS),
      Map.entry("SQL_TSI_WEEK", ChronoUnit.WEEKS), Map.entry("WEEK", ChronoUnit.WEEKS),
      Map.entry("SQL_TSI_MONTH", ChronoUnit.MONTHS), Map.entry("MONTH", ChronoUnit.MONTHS),
      Map.entry("SQL_TSI_YEAR", ChronoUnit.YEARS), Map.entry("YEAR", ChronoUnit.YEARS));
  /** Quarter units, applied as three months because QUARTER has no ChronoUnit. */
  private static final Set<String> QUARTER_UNITS = Set.of("SQL_TSI_QUARTER", "QUARTER");
  /**
   * Legacy day tokens that {@link #toChronoUnit} accepts but are not interval
   * unit keywords.
   */
  private static final Set<String> LEGACY_DAY_TOKENS = Set.of("DAYOFMONTH", "DAYOFYEAR");

  private DateTimeFunctions() {
  }

  /**
   * Evaluate a {@link TimeKeyExpression} such as {@code CURRENT_TIMESTAMP}.
   *
   * @param expr
   *          the time key expression
   * @return the statement-stable datetime value or the literal string if
   *         unsupported
   */
  public static Object evaluateTimeKey(TimeKeyExpression expr) {
    if (expr == null) {
      return null;
    }
    String key = expr.getStringValue();
    if (key == null) {
      return null;
    }
    OffsetDateTime timestamp = StatementTime.current();
    return switch (key.toUpperCase(Locale.ROOT)) {
      case "CURRENT_DATE", "CURRENT_DATE()" -> Date.valueOf(timestamp.toLocalDate());
      case "CURRENT_TIME" -> timestamp.toOffsetTime();
      case "LOCALTIME" -> timestamp.toLocalTime();
      case "CURRENT_TIMESTAMP" -> timestamp;
      case "LOCALTIMESTAMP" -> timestamp.toLocalDateTime();
      default -> key;
    };
  }

  /**
   * Resolves the effective JVM zone used by JDBC Timestamp conversions, including
   * runtime changes through {@link TimeZone#setDefault(TimeZone)}. The initial
   * user.timezone property need not reflect the current default. This is
   * equivalent to {@link ZoneId#systemDefault()}, which delegates to
   * {@link TimeZone#getDefault()}; the method exists so call sites read as
   * intent-revealing conversions rather than raw zone access.
   *
   * @return the active {@link ZoneId} to use
   */
  public static ZoneId defaultZone() {
    return TimeZone.getDefault().toZoneId();
  }

  /**
   * Resolve the SQL-session time zone displacement: the current offset of the
   * active time zone at statement execution. Local TIME values have no date and
   * use this displacement; local timestamps use their own date's zone rules.
   *
   * @return the current offset of the active time zone
   */
  public static ZoneOffset sessionOffset() {
    return StatementTime.current().getOffset();
  }

  /**
   * Resolves local timestamp fields using the active zone's rules for their date.
   * Gaps shift forward by the transition duration, and overlaps choose the later
   * offset, matching ordinary JDBC Timestamp decoding.
   *
   * @param timestamp
   *          local date and time
   * @return timestamp with its date-specific displacement and normalized gap
   *         fields
   */
  public static OffsetDateTime offsetTimestamp(LocalDateTime timestamp) {
    return timestamp.atZone(defaultZone()).withLaterOffsetAtOverlap().toOffsetDateTime();
  }

  /**
   * Return the JDBC-style day-of-week number for the supplied date.
   *
   * @param value
   *          a date-like value
   * @return 1 for Sunday through 7 for Saturday, or {@code null} when the input
   *         is not a date
   */
  public static Integer dayOfWeek(Object value) {
    LocalDate date = toLocalDate(value);
    if (date == null) {
      return null;
    }
    // JDBC canonical: 1=Sunday..7=Saturday
    int dow = date.getDayOfWeek().getValue(); // 1=Monday..7=Sunday
    int sundayBased = dow == 7 ? 1 : dow + 1;
    return sundayBased;
  }

  /**
   * Extract the day of month from the supplied date.
   *
   * @param value
   *          a date-like value
   * @return day of month or {@code null} when the input is not a date
   */
  public static Integer dayOfMonth(Object value) {
    LocalDate date = toLocalDate(value);
    return date == null ? null : date.getDayOfMonth();
  }

  /**
   * Extract the ordinal day of year from the supplied date.
   *
   * @param value
   *          a date-like value
   * @return day of year or {@code null} when the input is not a date
   */
  public static Integer dayOfYear(Object value) {
    LocalDate date = toLocalDate(value);
    return date == null ? null : date.getDayOfYear();
  }

  /**
   * Extract the hour component from a time value.
   *
   * @param value
   *          a time-like value
   * @return hour value or {@code null} when the input is not a time
   */
  public static Integer hour(Object value) {
    LocalTime time = toLocalTime(value);
    return time == null ? null : time.getHour();
  }

  /**
   * Extract the minute component from a time value.
   *
   * @param value
   *          a time-like value
   * @return minute value or {@code null} when the input is not a time
   */
  public static Integer minute(Object value) {
    LocalTime time = toLocalTime(value);
    return time == null ? null : time.getMinute();
  }

  /**
   * Extract the second component from a time value.
   *
   * @param value
   *          a time-like value
   * @return second value or {@code null} when the input is not a time
   */
  public static Integer second(Object value) {
    LocalTime time = toLocalTime(value);
    return time == null ? null : time.getSecond();
  }

  /**
   * Extract the numeric month from a date.
   *
   * @param value
   *          a date-like value
   * @return month value or {@code null} when the input is not a date
   */
  public static Integer month(Object value) {
    LocalDate date = toLocalDate(value);
    return date == null ? null : date.getMonthValue();
  }

  /**
   * Extract the four-digit year from a date.
   *
   * @param value
   *          a date-like value
   * @return year value or {@code null} when the input is not a date
   */
  public static Integer year(Object value) {
    LocalDate date = toLocalDate(value);
    return date == null ? null : date.getYear();
  }

  /**
   * Calculate the quarter of the year (1-4) for the supplied date.
   *
   * @param value
   *          a date-like value
   * @return quarter number or {@code null} when the input is not a date
   */
  public static Integer quarter(Object value) {
    Integer month = month(value);
    if (month == null) {
      return null;
    }
    return (month - 1) / 3 + 1;
  }

  /**
   * Calculate the ISO week number for the supplied date.
   *
   * @param value
   *          a date-like value
   * @return ISO week number or {@code null} when the input is not a date
   */
  public static Integer week(Object value) {
    LocalDate date = toLocalDate(value);
    if (date == null) {
      return null;
    }
    return date.get(java.time.temporal.IsoFields.WEEK_OF_WEEK_BASED_YEAR);
  }

  /**
   * JDBC TIMESTAMPADD implementation supporting the SQL_TSI units and their bare
   * keyword forms, with fractional seconds measured in nanoseconds. A sub-day
   * unit applied to a date-only value promotes it to midnight and returns a
   * timestamp; a day-or-larger unit applied to a time-only value anchors the time
   * to the statement's current date and returns a timestamp, per the ODBC rule,
   * instead of leaking an unchecked temporal exception (issue #345). A time with
   * a time zone preserves its offset in the resulting timestamp with zone.
   *
   * @param args
   *          arguments: interval unit, interval value, timestamp
   * @return adjusted temporal or {@code null} on invalid input
   * @throws IllegalArgumentException
   *           if the amount is invalid (22018), numeric arithmetic overflows
   *           (22003), or the resulting datetime exceeds its range (22008)
   */
  public static Object timestampAdd(List<Object> args) {
    if (args == null || args.size() < 3) {
      return null;
    }
    String unitToken = args.get(0) == null ? null : args.get(0).toString();
    if (unitToken == null) {
      return null;
    }
    ChronoUnit unit = toChronoUnit(unitToken);
    boolean quarter = isQuarter(unitToken);
    Number amount = NumericCasts.convert(args.get(1), NumericCastTarget.BIGINT, "BIGINT");
    if (amount == null) {
      return null;
    }
    Object target = args.get(2);
    try {
      if (quarter) {
        return applyAdd(target, Math.multiplyExact(amount.longValue(), 3L), ChronoUnit.MONTHS);
      }
      if (unit == null) {
        return null;
      }
      return applyAdd(target, amount.longValue(), unit);
    } catch (ArithmeticException exception) {
      throw timestampOverflow("TIMESTAMPADD", "22003", "numeric value out of range", exception);
    } catch (DateTimeException exception) {
      throw timestampOverflow("TIMESTAMPADD", "22008", "datetime field overflow", exception);
    }
  }

  /**
   * JDBC TIMESTAMPDIFF implementation supporting the SQL_TSI units and their bare
   * keyword forms, with fractional seconds measured in nanoseconds. Date-only
   * operands are taken at midnight and time-only operands are anchored to the
   * statement's current date for day-or-larger units, per the ODBC rule that sets
   * the date portion of a time value to the current date, so every compatible
   * operand pair is measured without leaking an unchecked temporal exception
   * (issue #345). A sub-day unit mixing a time-only operand with a date or
   * timestamp operand is rejected because the time has no date of its own to
   * align with (issue #346).
   *
   * @param args
   *          arguments: interval unit, start timestamp, end timestamp
   * @return difference in requested unit or {@code null} on invalid input
   * @throws IllegalArgumentException
   *           if the difference overflows a signed long (22003) or a sub-day unit
   *           mixes a TIME operand with a DATE or TIMESTAMP operand (42000)
   */
  public static Long timestampDiff(List<Object> args) {
    if (args == null || args.size() < 3) {
      return null;
    }
    String unitToken = args.get(0) == null ? null : args.get(0).toString();
    if (unitToken == null) {
      return null;
    }
    ChronoUnit unit = toChronoUnit(unitToken);
    boolean quarter = isQuarter(unitToken);
    if (unit == null && !quarter) {
      return null;
    }
    java.time.temporal.Temporal start = toTemporal(args.get(1));
    java.time.temporal.Temporal end = toTemporal(args.get(2));
    if (start == null || end == null) {
      return null;
    }
    boolean calendarUnit = quarter || !isSubDay(unit);
    if (!calendarUnit && (start instanceof LocalTime) != (end instanceof LocalTime)) {
      String other = start instanceof LocalTime ? diffOperandType(end) : diffOperandType(start);
      throw SqlExceptions.syntaxFailure("TIMESTAMPDIFF: a TIME operand is incompatible with a " + other
          + " operand when the interval unit is smaller than a day");
    }
    LocalDateTime startLdt = toDiffLocalDateTime(start, calendarUnit);
    LocalDateTime endLdt = toDiffLocalDateTime(end, calendarUnit);
    try {
      if (quarter) {
        long months = ChronoUnit.MONTHS.between(startLdt, endLdt);
        return months / 3;
      }
      return unit.between(startLdt, endLdt);
    } catch (ArithmeticException exception) {
      throw timestampOverflow("TIMESTAMPDIFF", "22003", "numeric value out of range", exception);
    }
  }

  /**
   * Names a normalized TIMESTAMPDIFF operand by its SQL type for diagnostics.
   *
   * @param temporal
   *          the operand as resolved by {@link #toTemporal}
   * @return DATE, TIME, or TIMESTAMP
   */
  private static String diffOperandType(java.time.temporal.Temporal temporal) {
    if (temporal instanceof LocalDate) {
      return "DATE";
    }
    if (temporal instanceof LocalTime) {
      return "TIME";
    }
    return "TIMESTAMP";
  }

  /**
   * Reports the unit declared by an interval expression: the structured SQL
   * qualifier when present, otherwise the legacy unit field.
   *
   * @param expr
   *          the interval expression, or null
   * @return the unit text such as {@code DAY} or {@code DAY TO SECOND}, or null
   *         when no unit is declared
   */
  public static String intervalUnit(IntervalExpression expr) {
    if (expr == null) {
      return null;
    }
    IntervalQualifier qualifier = expr.getIntervalQualifier();
    return qualifier == null
        ? expr.getIntervalType()
        : qualifier.getTrailingField() == null
            ? qualifier.getLeadingField()
            : qualifier.getLeadingField() + " TO " + qualifier.getTrailingField();
  }

  /**
   * The declared unit and real operand of an interval value expression.
   *
   * @param qualifier
   *          the declared single-field unit
   * @param declaredPrecision
   *          explicitly declared fractional-second digits, or null when absent
   * @param operand
   *          the expression evaluated against the row to produce the amount
   */
  public record IntervalOperand(se.alipsa.jparq.helper.IntervalQualifier qualifier, Integer declaredPrecision,
      Expression operand) {
  }

  /**
   * Resolves the real operand of an interval value expression: nested interval
   * expressions carry the declared unit, and a wrapper function carries the
   * parenthesized operand. The declared unit must be a supported single field.
   *
   * @param expr
   *          the interval expression with an expression operand
   * @return the declared unit, its explicit precision, and the real operand
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the expression does not carry exactly
   *           one operand, or when a fractional-seconds precision is declared on
   *           a non-SECOND field or exceeds nine digits, or SQLState 0A000 when
   *           the declared unit is unsupported or compound
   */
  public static IntervalOperand intervalOperand(IntervalExpression expr) {
    Expression operand = expr.getExpression();
    IntervalExpression unitCarrier = expr;
    // A nested interval literal carries no further operand, so it is the
    // operand itself rather than another unit carrier to descend into.
    while (operand instanceof IntervalExpression nested && nested.getExpression() != null) {
      unitCarrier = nested;
      operand = nested.getExpression();
    }
    if (operand instanceof Function function && "INTERVAL".equalsIgnoreCase(function.getName())) {
      if (function.getParameters() == null || function.getParameters().size() != 1) {
        throw SqlExceptions
            .syntaxFailure("INTERVAL value expression requires exactly one operand: " + SqlExceptions.describe(expr));
      }
      operand = function.getParameters().getFirst();
    }
    String unit = intervalUnit(unitCarrier);
    if (unit == null || !TemporalInterval.supportsUnit(unit)) {
      throw SqlExceptions.unsupportedFeature("Unsupported interval unit: " + unit);
    }
    se.alipsa.jparq.helper.IntervalQualifier qualifier = se.alipsa.jparq.helper.IntervalQualifier.fromUnit(unit);
    if (qualifier.leading() != qualifier.trailing()) {
      String message = "Unsupported interval expression operand: " + SqlExceptions.describe(expr);
      throw SqlExceptions.unsupportedFeature(message);
    }
    IntervalQualifier declared = unitCarrier.getIntervalQualifier();
    rejectFractionalQualifier(declared, expr);
    return new IntervalOperand(qualifier, declared == null ? null : declared.getFractionalSecondsPrecision(), operand);
  }

  /**
   * Rejects a declared interval qualifier whose fractional-seconds precision is
   * invalid: the standard only allows that precision on a SECOND field, and the
   * implementation supports at most nine fractional digits. Both are invalid
   * declarations, reported before any row is read.
   *
   * @param qualifier
   *          the declared interval qualifier, possibly {@code null}
   * @param expression
   *          the interval expression, for diagnostics
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when a fractional-seconds precision is
   *           declared on a non-SECOND field or exceeds nine digits
   */
  public static void rejectFractionalQualifier(IntervalQualifier qualifier, Expression expression) {
    Integer precision = qualifier == null ? null : qualifier.getFractionalSecondsPrecision();
    if (precision == null) {
      return;
    }
    String field = qualifier.getTrailingField() != null ? qualifier.getTrailingField() : qualifier.getLeadingField();
    if (!"SECOND".equalsIgnoreCase(field)) {
      throw SqlExceptions.syntaxFailure(
          "Fractional seconds precision is only allowed on a SECOND field: " + SqlExceptions.describe(expression));
    }
    if (precision < 0 || precision > 9) {
      throw SqlExceptions.syntaxFailure(
          "Interval fractional seconds precision must be between 0 and 9: " + SqlExceptions.describe(expression));
    }
  }

  /**
   * Identifies interval value expression operands that are static non-numeric
   * literals, whose type is known without evaluating rows.
   *
   * @param operand
   *          the real operand of an interval value expression, possibly null
   * @return whether the operand is a boolean, string, date, time, or timestamp
   *         literal or a nested interval literal
   */
  public static boolean isStaticLiteral(Expression operand) {
    return operand instanceof BooleanValue || operand instanceof StringValue || operand instanceof DateValue
        || operand instanceof TimeValue || operand instanceof TimestampValue
        || operand instanceof DateTimeLiteralExpression || operand instanceof IntervalExpression;
  }

  /**
   * Rejects interval value expression operands that are static non-numeric
   * literals. Preparation-time validation calls this before rows exist; values
   * that are only known at evaluation time are classified by the numeric check on
   * the evaluated value instead.
   *
   * @param operand
   *          the real operand of an interval value expression, possibly null
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 when the operand is a boolean, string,
   *           date, time, or timestamp literal or a nested interval literal
   */
  public static void rejectNonNumericLiteral(Expression operand) {
    if (isStaticLiteral(operand)) {
      throw SqlExceptions
          .syntaxFailure("INTERVAL value expression requires a numeric operand: " + SqlExceptions.describe(operand));
    }
  }

  /**
   * Parses an interval literal using its structured SQL qualifier, or the legacy
   * unit field when no qualifier is present. Unqualified literals contain
   * value/unit pairs in a single string. Expression operands are evaluated with
   * row context by the value evaluator and are rejected here.
   *
   * <p>
   * Fractional seconds beyond a declared seconds precision are truncated to the
   * declared digits, matching the standard's interval literal rules.
   * </p>
   *
   * @param expr
   *          the interval expression
   * @return the parsed interval
   * @throws IllegalArgumentException
   *           if parsing fails, carrying SQLState 22007 for invalid interval text
   *           or 22003 for numeric values that cannot be represented; unsupported
   *           qualifiers and expression operands carry SQLState 0A000, and a
   *           fractional amount on a non-SECOND field, or a fractional-seconds
   *           precision on a non-SECOND field or above nine digits, carry syntax
   *           SQLState 42000
   */
  @SuppressWarnings("deprecation") // Preserve legacy non-standard interval units.
  public static TemporalInterval toInterval(IntervalExpression expr) {
    if (expr == null) {
      return TemporalInterval.of(Period.ZERO, Duration.ZERO);
    }
    String unit = intervalUnit(expr);
    if (expr.getExpression() != null) {
      String message = "Unsupported interval expression operand: " + SqlExceptions.describe(expr);
      throw SqlExceptions.unsupportedFeature(message);
    }
    if (unit != null && !TemporalInterval.supportsUnit(unit)) {
      String message = "Unsupported interval unit: " + unit;
      throw SqlExceptions.unsupportedFeature(message);
    }
    if (unit != null && List.of("YEAR", "MONTH", "DAY", "HOUR", "MINUTE").contains(unit.toUpperCase(Locale.ROOT))
        && expr.getParameter() != null && expr.getParameter().replace("'", "").matches("[+-]?\\d*\\.\\d+")) {
      throw SqlExceptions.syntaxFailure("Fractional fields require SECOND in an INTERVAL literal: " + expr);
    }
    IntervalQualifier qualifier = expr.getIntervalQualifier();
    rejectFractionalQualifier(qualifier, expr);
    Integer precision = qualifier == null ? null : qualifier.getFractionalSecondsPrecision();
    try {
      return TemporalInterval.parse(expr.getParameter(), unit, precision);
    } catch (UnsupportedOperationException failure) {
      String message = failure.getMessage();
      throw SqlExceptions.unsupportedFeature(message, failure);
    } catch (ArithmeticException | DateTimeException | IllegalArgumentException failure) {
      String state = failure instanceof ArithmeticException ? "22003" : "22007";
      String message = "Invalid INTERVAL value: " + SqlExceptions.diagnosticValue(expr.getParameter()) + ": "
          + failure.getMessage();
      throw new IllegalArgumentException(message, new SQLDataException(message, state, failure));
    }
  }

  /**
   * Perform EXTRACT(field FROM source).
   *
   * @param field
   *          the requested field
   * @param source
   *          the value to extract from
   * @return the extracted component or {@code null}
   */
  public static Object extract(String field, Object source) {
    if (field == null || source == null) {
      return null;
    }
    String upper = field.toUpperCase(Locale.ROOT);
    if (source instanceof Timestamp ts) {
      return extractFromLocalDateTime(upper, ts.toLocalDateTime());
    }
    if (source instanceof Date d) {
      return extractFromLocalDateTime(upper, d.toLocalDate().atStartOfDay());
    }
    if (source instanceof Time t) {
      return extractFromLocalTime(upper, toLocalTime(t));
    }
    if (source instanceof LocalDateTime ldt) {
      return extractFromLocalDateTime(upper, ldt);
    }
    if (source instanceof LocalDate ld) {
      return extractFromLocalDateTime(upper, ld.atStartOfDay());
    }
    if (source instanceof LocalTime lt) {
      return extractFromLocalTime(upper, lt);
    }
    if (source instanceof OffsetDateTime odt) {
      return extractFromLocalDateTime(upper, odt.toLocalDateTime());
    }
    if (source instanceof TemporalInterval interval) {
      return switch (upper) {
        case "DAY" -> interval.period().getDays() + interval.duration().toDays();
        case "HOUR" -> interval.duration().toHours();
        case "MINUTE" -> interval.duration().toMinutes();
        case "SECOND" -> interval.duration().toSeconds();
        default -> null;
      };
    }
    return null;
  }

  private static Object extractFromLocalDateTime(String field, LocalDateTime dateTime) {
    return switch (field) {
      case "YEAR" -> dateTime.getYear();
      case "MONTH" -> dateTime.getMonthValue();
      case "DAY" -> dateTime.getDayOfMonth();
      case "HOUR" -> dateTime.getHour();
      case "MINUTE" -> dateTime.getMinute();
      case "SECOND" -> dateTime.getSecond();
      default -> null;
    };
  }

  private static Object extractFromLocalTime(String field, LocalTime time) {
    return switch (field) {
      case "HOUR" -> time.getHour();
      case "MINUTE" -> time.getMinute();
      case "SECOND" -> time.getSecond();
      default -> null;
    };
  }

  /**
   * Handle addition between date/time values and intervals.
   *
   * @param left
   *          the left operand
   * @param right
   *          the right operand
   * @return the resulting value or {@code null} if no temporal addition applies
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for incompatible interval families
   */
  public static Object plus(Object left, Object right) {
    if (left instanceof TemporalInterval li && right instanceof TemporalInterval ri) {
      li.qualifier().requireCompatible(ri.qualifier());
      return li.plus(ri);
    }
    if (left instanceof TemporalInterval li) {
      return applyInterval(right, li);
    }
    if (right instanceof TemporalInterval ri) {
      return applyInterval(left, ri);
    }
    return null;
  }

  /**
   * Handles temporal subtraction, using UTC for offset datetime differences.
   *
   * @param left
   *          the left operand
   * @param right
   *          the right operand
   * @return the signed day count as a {@link Long} for two DATE values, an
   *         internal interval for other temporal differences, the result of an
   *         interval offset, or {@code null} if not a supported temporal
   *         subtraction, including datetime values with different primary
   *         datetime fields such as DATE paired with TIMESTAMP or TIME paired
   *         with either, except while {@link BoundParameters#active()} is true,
   *         where bound values keep the pre-#375 promotion rules (#751); internal
   *         differences support comparison, extraction, and JDBC interval values
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for incompatible interval families
   */
  public static Object minus(Object left, Object right) {
    if (left instanceof TemporalInterval li && right instanceof TemporalInterval ri) {
      li.qualifier().requireCompatible(ri.qualifier());
      return li.minus(ri);
    }
    if (right instanceof TemporalInterval ri) {
      return applyInterval(left, ri.negate());
    }
    if (left instanceof OffsetDateTime end && right instanceof OffsetDateTime start) {
      return TemporalInterval.between(start.toInstant(), end.toInstant());
    }
    if (left instanceof OffsetTime end && right instanceof OffsetTime start) {
      return TemporalInterval.between(start.withOffsetSameInstant(ZoneOffset.UTC).toLocalTime(),
          end.withOffsetSameInstant(ZoneOffset.UTC).toLocalTime());
    }
    if (isTemporal(left) && isTemporal(right)) {
      TemporalAccessor start = toTemporalAccessor(right);
      TemporalAccessor end = toTemporalAccessor(left);
      if (start == null || end == null || (start.getClass() != end.getClass() && !BoundParameters.active())) {
        return null;
      }
      if (start instanceof LocalDate startDate && end instanceof LocalDate endDate) {
        return ChronoUnit.DAYS.between(startDate, endDate);
      }
      return TemporalInterval.between(start, end);
    }
    return null;
  }

  /**
   * Determines whether a value is a supported date or time operand.
   *
   * @param value
   *          the operand to inspect
   * @return whether the value is a supported temporal type
   */
  public static boolean isTemporal(Object value) {
    return value instanceof Date || value instanceof Time || value instanceof Timestamp || value instanceof LocalDate
        || value instanceof LocalDateTime || value instanceof LocalTime || value instanceof OffsetDateTime
        || value instanceof OffsetTime;
  }

  private static TemporalAccessor toTemporalAccessor(Object value) {
    if (value instanceof Timestamp ts) {
      return ts.toLocalDateTime();
    }
    if (value instanceof Date d) {
      return d.toLocalDate();
    }
    if (value instanceof Time t) {
      return toLocalTime(t);
    }
    if (value instanceof LocalDateTime ldt) {
      return ldt;
    }
    if (value instanceof LocalDate ld) {
      return ld;
    }
    if (value instanceof LocalTime lt) {
      return lt;
    }
    if (value instanceof OffsetTime ot) {
      return ot.toLocalTime();
    }
    if (value instanceof OffsetDateTime odt) {
      return odt.toLocalDateTime();
    }
    return null;
  }

  private static LocalDate toLocalDate(Object value) {
    TemporalAccessor ta = toTemporalAccessor(value);
    if (ta instanceof LocalDate ld) {
      return ld;
    }
    if (ta instanceof LocalDateTime ldt) {
      return ldt.toLocalDate();
    }
    if (ta instanceof OffsetDateTime odt) {
      return odt.toLocalDate();
    }
    return null;
  }

  /**
   * Reads a JDBC time's local clock fields including its stored milliseconds. The
   * reading is shared with the character text renderer through
   * {@link TimeValues#toLocalTime(Time)}.
   *
   * @param time
   *          the JDBC time
   * @return the local time with millisecond precision
   */
  public static LocalTime toLocalTime(Time time) {
    return TimeValues.toLocalTime(time);
  }

  private static LocalTime toLocalTime(Object value) {
    TemporalAccessor ta = toTemporalAccessor(value);
    if (ta instanceof LocalTime lt) {
      return lt;
    }
    if (ta instanceof LocalDateTime ldt) {
      return ldt.toLocalTime();
    }
    if (ta instanceof OffsetTime ot) {
      return ot.toLocalTime();
    }
    if (ta instanceof OffsetDateTime odt) {
      return odt.toLocalTime();
    }
    return null;
  }

  /**
   * Creates a classified failure for timestamp interval or datetime field
   * overflow.
   *
   * @param function
   *          timestamp function name
   * @param state
   *          SQLState identifying numeric or datetime field overflow
   * @param description
   *          diagnostic description
   * @param cause
   *          original overflow failure
   * @return exception carrying the specified SQLState and original cause
   */
  private static IllegalArgumentException timestampOverflow(String function, String state, String description,
      RuntimeException cause) {
    String message = function + ": " + description;
    return new IllegalArgumentException(message, new SQLDataException(message, state, cause));
  }

  /**
   * Reports whether an interval unit is shorter than one day and therefore needs
   * time-of-day fields that a bare DATE does not carry.
   *
   * @param unit
   *          the interval unit
   * @return true for NANOS through HOURS, false for DAYS and larger units
   */
  private static boolean isSubDay(ChronoUnit unit) {
    return unit.getDuration().compareTo(Duration.ofDays(1)) < 0;
  }

  /**
   * Validates a locally computed timestamp for JDBC storage. The millisecond
   * representation wraps near year 294243, and JDBC results before year 1 are
   * rejected because their era cannot round-trip. Normalization may cross New
   * Year, so a one-year difference is allowed; millisecond wrapping shifts the
   * result by hundreds of millions of years.
   *
   * @param adjusted
   *          computed local timestamp
   * @return the validated JDBC timestamp
   * @throws DateTimeException
   *           if the result exceeds the JDBC timestamp range
   */
  private static Timestamp checkedTimestamp(LocalDateTime adjusted) {
    Timestamp result = Timestamp.valueOf(adjusted);
    if (adjusted.getYear() < 1 || Math.abs((long) result.toLocalDateTime().getYear() - adjusted.getYear()) > 1) {
      throw new DateTimeException("TIMESTAMP out of range: " + adjusted);
    }
    return result;
  }

  /**
   * Applies a day-or-larger interval to a time-only value per the ODBC
   * specification, which sets the date portion of a time value to the current
   * date before calculating the resulting timestamp.
   *
   * @param lt
   *          time-of-day value
   * @param amount
   *          interval count
   * @param unit
   *          day-or-larger interval unit
   * @return the timestamp anchored to the statement's current date
   * @throws DateTimeException
   *           if the result exceeds the JDBC timestamp range
   */
  private static Object odbcAnchoredTimestamp(LocalTime lt, long amount, ChronoUnit unit) {
    LocalDate date = StatementTime.current().toLocalDate();
    return checkedTimestamp(LocalDateTime.of(date, lt).plus(amount, unit));
  }

  /**
   * Applies a day-or-larger interval to a time value with a time zone per the
   * ODBC specification, which sets the date portion of a time value to the
   * current date before calculating the resulting timestamp. The standard's
   * time-with-zone to timestamp-with-zone conversion keeps the displacement, so
   * the result preserves the input offset.
   *
   * @param ot
   *          time-of-day value with its zone offset
   * @param amount
   *          interval count
   * @param unit
   *          day-or-larger interval unit
   * @return the timestamp with zone anchored to the statement's current date
   * @throws DateTimeException
   *           if the result exceeds the temporal range
   */
  private static Object odbcAnchoredOffsetTimestamp(OffsetTime ot, long amount, ChronoUnit unit) {
    LocalDate date = StatementTime.current().toLocalDate();
    return OffsetDateTime.of(date, ot.toLocalTime(), ot.getOffset()).plus(amount, unit);
  }

  /**
   * Adds a signed interval without narrowing its amount, rejecting JDBC storage
   * overflow while preserving calendar and time-zone normalization. A sub-day
   * unit applied to a date-only value promotes it to midnight and returns a
   * timestamp, and a day-or-larger unit applied to a time-only value anchors it
   * to the statement's current date and returns a timestamp, per the ODBC rule
   * (issue #345).
   *
   * @param target
   *          temporal input
   * @param amount
   *          interval count
   * @param unit
   *          interval unit
   * @return adjusted temporal, or null for an unsupported input type
   * @throws ArithmeticException
   *           if interval arithmetic overflows
   * @throws DateTimeException
   *           if the result exceeds the temporal range
   */
  private static Object applyAdd(Object target, long amount, ChronoUnit unit) {
    if (target instanceof OffsetDateTime odt) {
      return odt.plus(amount, unit);
    }
    if (target instanceof LocalDateTime ldt) {
      return ldt.plus(amount, unit);
    }
    if (target instanceof Timestamp ts) {
      return checkedTimestamp(ts.toLocalDateTime().plus(amount, unit));
    }
    if (target instanceof Date d) {
      if (isSubDay(unit)) {
        // A sub-day unit needs time-of-day fields a DATE lacks, so promote the
        // date to midnight, add, and return a TIMESTAMP (issue #345).
        return checkedTimestamp(d.toLocalDate().atStartOfDay().plus(amount, unit));
      }
      LocalDate adjusted = d.toLocalDate().plus(amount, unit);
      Date result = Date.valueOf(adjusted);
      if (adjusted.getYear() < 1 || Math.abs((long) result.toLocalDate().getYear() - adjusted.getYear()) > 1) {
        throw new DateTimeException("DATE out of range: " + adjusted);
      }
      return result;
    }
    if (target instanceof LocalDate ld) {
      if (isSubDay(unit)) {
        // Promote a date to midnight so a sub-day unit has fields to adjust
        // (issue #345).
        return ld.atStartOfDay().plus(amount, unit);
      }
      return ld.plus(amount, unit);
    }
    if (target instanceof LocalTime lt) {
      return isSubDay(unit) ? lt.plus(amount, unit) : odbcAnchoredTimestamp(lt, amount, unit);
    }
    if (target instanceof Time t) {
      LocalTime lt = toLocalTime(t);
      return isSubDay(unit) ? toTime(lt.plus(amount, unit)) : odbcAnchoredTimestamp(lt, amount, unit);
    }
    if (target instanceof OffsetTime ot) {
      return isSubDay(unit) ? ot.plus(amount, unit) : odbcAnchoredOffsetTimestamp(ot, amount, unit);
    }
    return null;
  }

  private static ChronoUnit toChronoUnit(String token) {
    String normalized = token.replace("'", "").trim().toUpperCase(Locale.ROOT);
    ChronoUnit unit = UNIT_TO_CHRONO.get(normalized);
    if (unit != null) {
      return unit;
    }
    return LEGACY_DAY_TOKENS.contains(normalized) ? ChronoUnit.DAYS : null;
  }

  private static boolean isQuarter(String token) {
    String normalized = token.replace("'", "").trim().toUpperCase(Locale.ROOT);
    return QUARTER_UNITS.contains(normalized);
  }

  /**
   * Reports whether an unquoted identifier names an interval unit accepted by
   * TIMESTAMPADD and TIMESTAMPDIFF, in either the {@code SQL_TSI_*} JDBC constant
   * form or the bare unprefixed keyword form. Unlike {@link #toChronoUnit} this
   * matches the exact keyword set only, so lookalike column names such as
   * {@code DAYOFYEAR} are not treated as units.
   *
   * @param token
   *          interval unit token, possibly null
   * @return true when the token is a recognized interval unit keyword
   */
  public static boolean isTimestampUnit(String token) {
    if (token == null) {
      return false;
    }
    String normalized = token.toUpperCase(Locale.ROOT);
    return UNIT_TO_CHRONO.containsKey(normalized) || QUARTER_UNITS.contains(normalized);
  }

  /**
   * Reports whether an unquoted identifier names an interval unit that covers a
   * day or more, in either the {@code SQL_TSI_*} JDBC constant form or the bare
   * keyword form, including {@code QUARTER} and the legacy day tokens. A
   * day-or-larger unit applied to a time-only value anchors that value to the
   * current date, so callers use this test to detect execution-date dependencies.
   *
   * @param token
   *          interval unit token, possibly null
   * @return true when the token is a recognized day-or-larger interval unit
   */
  public static boolean isCalendarUnit(String token) {
    if (token == null) {
      return false;
    }
    if (isQuarter(token)) {
      return true;
    }
    ChronoUnit unit = toChronoUnit(token);
    return unit != null && !isSubDay(unit);
  }

  private static java.time.temporal.Temporal toTemporal(Object value) {
    TemporalAccessor ta = toTemporalAccessor(value);
    if (ta instanceof java.time.temporal.Temporal temporal) {
      return temporal;
    }
    return null;
  }

  /**
   * Normalizes a TIMESTAMPDIFF operand to a local timestamp so that every
   * interval unit is supported. A date-only operand is taken at midnight. A
   * time-only operand is anchored to the statement's current date for
   * day-or-larger units, per the ODBC rule that sets the date portion of a time
   * value to the current date, and to the fixed 1970-01-01 date for sub-day units
   * so that time-versus-time differences measure time of day only (issue #345).
   *
   * @param temporal
   *          the operand as resolved by {@link #toTemporal}, possibly null
   * @param calendarUnit
   *          whether the interval unit covers a day or more
   * @return the operand as a local timestamp, or null when not a supported type
   */
  private static LocalDateTime toDiffLocalDateTime(java.time.temporal.Temporal temporal, boolean calendarUnit) {
    if (temporal instanceof LocalDateTime ldt) {
      return ldt;
    }
    if (temporal instanceof LocalDate ld) {
      return ld.atStartOfDay();
    }
    if (temporal instanceof LocalTime lt) {
      LocalDate date = calendarUnit ? StatementTime.current().toLocalDate() : LocalDate.of(1970, 1, 1);
      return LocalDateTime.of(date, lt);
    }
    return null;
  }

  private static Object applyInterval(Object temporal, TemporalInterval interval) {
    Objects.requireNonNull(interval, "interval");
    if (temporal instanceof Timestamp ts) {
      LocalDateTime adjusted = ts.toLocalDateTime().plus(interval.period()).plus(interval.duration());
      return Timestamp.valueOf(adjusted);
    }
    if (temporal instanceof Date d) {
      IntervalExpressionTypes.requireDatetimeFields(Types.DATE, interval.qualifier());
      return Date.valueOf(d.toLocalDate().plus(interval.period()).plus(interval.duration()));
    }
    if (temporal instanceof Time t) {
      IntervalExpressionTypes.requireDatetimeFields(Types.TIME, interval.qualifier());
      Duration dur = interval.duration();
      long days = dur.toDays();
      Duration remainder = dur.minus(Duration.ofDays(days));
      LocalTime lt = toLocalTime(t).plus(remainder);
      lt = lt.plusHours(days * 24);
      return toTime(lt);
    }
    if (temporal instanceof LocalDateTime ldt) {
      return ldt.plus(interval.period()).plus(interval.duration());
    }
    if (temporal instanceof LocalDate ld) {
      IntervalExpressionTypes.requireDatetimeFields(Types.DATE, interval.qualifier());
      return ld.plus(interval.period()).plus(interval.duration());
    }
    if (temporal instanceof LocalTime lt) {
      IntervalExpressionTypes.requireDatetimeFields(Types.TIME, interval.qualifier());
      Duration dur = interval.duration();
      long days = dur.toDays();
      Duration remainder = dur.minus(Duration.ofDays(days));
      LocalTime adjusted = lt.plus(remainder).plusHours(days * 24);
      return adjusted;
    }
    if (temporal instanceof OffsetDateTime odt) {
      return odt.plus(interval.period()).plus(interval.duration());
    }
    return null;
  }

  /**
   * Apply a CAST expression for literals.
   *
   * @param cast
   *          the cast expression
   * @param value
   *          the evaluated inner value
   * @return the cast result converted to the requested type when possible
   * @throws IllegalArgumentException
   *           if a numeric operand is cast to a datetime type, or decimal bounds
   *           or binary lengths or source types are invalid (SQLState 42000) or
   *           the target is not a recognized CAST data type (42000) or the
   *           rounded value exceeds the target's range or precision (SQLState
   *           22003), or numeric input is invalid or non-finite or Boolean text
   *           does not fit its target (SQLState 22018), or a character target
   *           would truncate numeric, datetime, or interval text (22001), or
   *           temporal input has invalid format (22007) or out-of-range fields
   *           (22008), or a non-character interval operand is used implicitly as
   *           text (42000), carried by the cause
   */
  public static Object castLiteral(CastExpression cast, Object value) {
    return castLiteral(cast, value, null);
  }

  /**
   * Apply a CAST expression for literals, fixing the fraction digit count of time
   * character text from the source declaration per ISO/IEC 9075-2 6.13 GR 11 d).
   *
   * @param cast
   *          the cast expression
   * @param value
   *          the evaluated inner value
   * @param timePrecision
   *          source declared TIME precision, or null for the shortest valid time
   *          text form
   * @return the cast result converted to the requested type when possible
   * @throws IllegalArgumentException
   *           if the conversion is invalid, carried by the cause as documented
   *           for {@link #castLiteral(CastExpression, Object)}
   */
  public static Object castLiteral(CastExpression cast, Object value, Integer timePrecision) {
    if (cast != null && cast.getColDataType() != null
        && DecimalCasts.isDecimalType(cast.getColDataType().getDataType())) {
      return castToBigDecimal(cast, value);
    }
    IntervalCasts.Converter interval = cast == null ? null : IntervalCasts.compile(cast);
    if (interval != null) {
      return interval.convert(value);
    }
    if (cast == null || value == null) {
      return value;
    }
    if (value instanceof Number && ScalarExpressionSchemas.isTemporalCast(cast)) {
      throw SqlExceptions.syntaxFailure("Cannot cast a numeric operand to a datetime type");
    }
    ColDataType colType = cast.getColDataType();
    String dataType = colType == null ? null : colType.getDataType();
    String normalized = dataType == null ? "" : normalizeTypeName(dataType);
    if (cast.isTimeStamp() || "timestamp".equals(normalized)) {
      Timestamp timestamp = toTimestamp(value);
      int nanos = castFractionalNanos(cast, timestamp.getNanos(), 6);
      if (nanos == timestamp.getNanos()) {
        return timestamp;
      }
      Timestamp converted = Timestamp.from(timestamp.toInstant());
      converted.setNanos(nanos);
      return converted;
    }
    if (cast.isDate() || "date".equals(normalized)) {
      return toDate(value);
    }
    if (cast.isTime() || "time".equals(normalized)) {
      Time time = toTime(value);
      LocalTime local = toLocalTime(time);
      int nanos = castFractionalNanos(cast, local.getNano(), 0);
      return nanos == local.getNano() ? time : toTime(local.withNano(nanos));
    }
    if (dataType == null) {
      return value;
    }
    NumericCastTarget target = NumericCastTarget.fromNormalizedName(normalized);
    if (target != null) {
      return NumericCasts.convert(value, target, colType.toString());
    }
    if (FIXED_CHARACTER_TARGETS.contains(normalized)) {
      return castToString(cast, value, timePrecision);
    }
    return switch (normalized) {
      case "boolean", "bool" -> BooleanCasts.toBoolean(value);
      case "varchar", "charactervarying", "nvarchar", "nationalcharactervarying", "string" ->
        castToString(cast, value, timePrecision);
      case "text", "clob", "characterlargeobject", "nclob", "nationalcharacterlargeobject" ->
        characterCastText(value, timePrecision);
      case "binary", "varbinary", "binaryvarying", "blob", "binarylargeobject" ->
        compileBinaryCast(cast).convert(value);
      default -> unsupportedCastTarget(normalized, dataType, value);
    };
  }

  /**
   * Retains temporal alias targets whose conversion the temporal promotion path
   * applies, and rejects declarations that no converter recognizes.
   *
   * @param normalized
   *          normalized target name
   * @param dataType
   *          declared type text for diagnostics
   * @param value
   *          evaluated operand, possibly null
   * @return value unchanged for temporal promotion targets
   * @throws IllegalArgumentException
   *           carrying SQLState 42000 for an unrecognized target
   */
  private static Object unsupportedCastTarget(String normalized, String dataType, Object value) {
    if (isTemporalPromotionTarget(normalized)) {
      return value;
    }
    throw SqlExceptions.syntaxFailure("Invalid data type for CAST: " + dataType);
  }

  /**
   * Identifies temporal CAST aliases converted by the temporal promotion path
   * after literal conversion instead of by this converter.
   *
   * @param normalized
   *          normalized target name
   * @return whether temporal promotion applies the conversion
   */
  static boolean isTemporalPromotionTarget(String normalized) {
    return switch (normalized) {
      case "datetime", "timestampwithouttimezone", "timewithouttimezone", "timewithtimezone", "timestampwithtimezone" ->
        true;
      default -> false;
    };
  }

  /**
   * Compiles immutable binary rules for an evaluator's local expression cache.
   * One-shot literal folding can compile directly without shared mutable state.
   *
   * @param cast
   *          CAST expression
   * @return compiled binary conversion, or null for another type
   * @throws IllegalArgumentException
   *           if the declaration is invalid, carrying SQLState 42000
   */
  public static BinaryCast compileBinaryCast(CastExpression cast) {
    if (cast.getColDataType() == null) {
      return null;
    }
    JDBCType type = ScalarExpressionSchemas.declaredJdbcType(cast.getColDataType().getDataType());
    if (type == null || !JdbcTypeMapper.isBinaryType(type.getVendorTypeNumber())) {
      return null;
    }
    Long length = ScalarExpressionSchemas.binaryLength(cast);
    if (length == null && type == JDBCType.BINARY) {
      length = 1L;
    }
    return new BinaryCast(length, type == JDBCType.BINARY);
  }

  /**
   * Immutable binary length and padding rules compiled from a CAST declaration.
   */
  public static final class BinaryCast {
    private final Long length;
    private final boolean fixed;

    /**
     * Retains validated conversion bounds.
     *
     * @param length
     *          declared maximum length, or null when unbounded
     * @param fixed
     *          whether zero-octet padding is required
     */
    private BinaryCast(Long length, boolean fixed) {
      this.length = length;
      this.fixed = fixed;
    }

    /**
     * Copies and converts a row value using the compiled bounds.
     *
     * @param value
     *          character or binary input, possibly null
     * @return independent binary value, or null for SQL NULL
     * @throws IllegalArgumentException
     *           if the operand is incompatible, carrying SQLState 42000
     */
    public byte[] convert(Object value) {
      if (value == null) {
        return null;
      }
      byte[] bytes = binaryBytes(value);
      return length != null && (fixed || bytes.length > length) ? Arrays.copyOf(bytes, length.intValue()) : bytes;
    }
  }

  /**
   * Copies binary input or encodes character input as UTF-8 for binary casts.
   *
   * @param value
   *          non-null CAST operand
   * @return independent binary value
   * @throws IllegalArgumentException
   *           if the operand is not character or binary, carrying SQLState 42000
   */
  private static byte[] binaryBytes(Object value) {
    if (value instanceof byte[] bytes) {
      return bytes.clone();
    }
    if (value instanceof ByteBuffer buffer) {
      ByteBuffer copy = buffer.duplicate();
      byte[] bytes = new byte[copy.remaining()];
      copy.get(bytes);
      return bytes;
    }
    if (value instanceof CharSequence || value instanceof Character) {
      return value.toString().getBytes(StandardCharsets.UTF_8);
    }
    throw SqlExceptions.syntaxFailure("Binary CAST requires a character or binary operand");
  }

  /**
   * Truncates a datetime fractional field to its declared precision, defaulting
   * to six digits for TIMESTAMP and zero for TIME.
   *
   * @param cast
   *          datetime CAST expression
   * @param nanos
   *          source fractional field
   * @param defaultPrecision
   *          fractional precision of the resolved target when none is specified
   * @return nanoseconds truncated to the explicit or default precision
   * @throws IllegalArgumentException
   *           if precision is outside the supported range, carrying SQLState
   *           42000
   */
  public static int castFractionalNanos(CastExpression cast, int nanos, int defaultPrecision) {
    Integer precision = firstIntegerArgument(cast);
    if (precision == null) {
      precision = defaultPrecision;
    }
    if (precision < 0 || precision > 9) {
      throw SqlExceptions.syntaxFailure("Datetime fractional precision must be between 0 and 9");
    }
    int unit = (int) Math.pow(10, 9 - precision);
    return nanos / unit * unit;
  }

  /**
   * Resolves the fractional-second precision argument declared by a datetime CAST
   * target type, such as the 3 of {@code TIME(3) WITH TIME ZONE}.
   *
   * @param cast
   *          datetime CAST expression
   * @return the declared precision, or null when the target declares none
   */
  public static Integer castDeclaredPrecision(CastExpression cast) {
    return firstIntegerArgument(cast);
  }

  /**
   * Converts character CAST input, padding fixed-width targets by code points.
   *
   * @param cast
   *          character target declaration
   * @param value
   *          source value
   * @param timePrecision
   *          source declared TIME precision fixing the fraction digit count of
   *          time text, or null for the shortest valid form
   * @return converted text, or null for SQL NULL
   * @throws IllegalArgumentException
   *           carrying SQLState 22018 if Boolean text does not fit, or 22001 if
   *           numeric, datetime, or interval text does not fit
   */
  private static String castToString(CastExpression cast, Object value, Integer timePrecision) {
    String text = characterCastText(value, timePrecision);
    if (text == null) {
      return null;
    }
    Integer length = firstIntegerArgument(cast);
    String target = normalizeTypeName(cast.getColDataType().getDataType());
    boolean fixed = FIXED_CHARACTER_TARGETS.contains(target);
    if (length == null && fixed) {
      length = 1;
    }
    if (length == null || length < 0) {
      return text;
    }
    int characters = text.codePointCount(0, text.length());
    if (characters > length) {
      if (value instanceof Boolean) {
        throw new IllegalArgumentException("Character cast cannot represent " + text + " in " + length + " characters",
            new SQLDataException("Invalid character value for cast", "22018"));
      }
      if (value instanceof Number || value instanceof TemporalAccessor || value instanceof java.util.Date
          || value instanceof TemporalInterval) {
        throw new IllegalArgumentException("Character cast would truncate a numeric, datetime, or interval value",
            new SQLDataException("String data, right truncation", "22001"));
      }
      return text.substring(0, text.offsetByCodePoints(0, length));
    }
    return fixed ? text + " ".repeat(length - characters) : text;
  }

  /**
   * Spells scalar Booleans for explicit character CAST without changing JDBC text
   * rendering.
   *
   * @param value
   *          source value, possibly null
   * @param timePrecision
   *          source declared TIME precision fixing the fraction digit count of
   *          time text, or null for the shortest valid form
   * @return SQL Boolean spelling or the ordinary character CAST representation
   */
  private static String characterCastText(Object value, Integer timePrecision) {
    if (value instanceof Boolean bool) {
      return bool ? "TRUE" : "FALSE";
    }
    return timePrecision == null ? SqlText.cast(value) : SqlText.timeText(value, timePrecision);
  }

  /**
   * Rounds a decimal to declared scale and rejects invalid bounds or precision
   * overflow.
   *
   * @param cast
   *          the decimal CAST expression
   * @param value
   *          the numeric input, possibly null
   * @return the converted decimal, or null for a null input
   * @throws IllegalArgumentException
   *           if the declared bounds cannot represent the result
   */
  private static BigDecimal castToBigDecimal(CastExpression cast, Object value) {
    return DecimalCasts.convert(cast, NumericCasts.toBigDecimal(value));
  }

  private static Integer firstIntegerArgument(CastExpression cast) {
    return integerArgument(cast, 0);
  }

  private static Integer integerArgument(CastExpression cast, int index) {
    ColDataType colType = cast.getColDataType();
    if (colType == null) {
      return null;
    }
    List<Integer> args = parseIntegerArguments(colType);
    if (index >= args.size()) {
      return null;
    }
    return args.get(index);
  }

  /**
   * Normalizes a CAST type name by removing precision, spaces, and underscores.
   *
   * @param dataType
   *          declared type name
   * @return lowercase type name without its precision suffix
   */
  public static String normalizeTypeName(String dataType) {
    String normalized = dataType.toLowerCase(Locale.ROOT).trim().replace("_", "");
    int paren = normalized.indexOf('(');
    if (paren >= 0) {
      normalized = normalized.substring(0, paren);
    }
    return normalized.replace(" ", "");
  }

  private static List<Integer> parseIntegerArguments(ColDataType colType) {
    if (colType == null) {
      return Collections.emptyList();
    }
    List<String> args = colType.getArgumentsStringList();
    if (args != null && !args.isEmpty()) {
      List<Integer> ints = new ArrayList<>(args.size());
      for (String arg : args) {
        addIfInteger(ints, arg);
      }
      if (!ints.isEmpty()) {
        return ints;
      }
    }
    String type = colType.getDataType();
    if (type == null) {
      return Collections.emptyList();
    }
    int start = type.indexOf('(');
    int end = type.indexOf(')', start + 1);
    if (start < 0 || end < 0 || end <= start + 1) {
      return Collections.emptyList();
    }
    String slice = type.substring(start + 1, end).replace(" ", "");
    if (slice.isEmpty()) {
      return Collections.emptyList();
    }
    String[] parts = slice.split(",");
    List<Integer> ints = new ArrayList<>(parts.length);
    for (String part : parts) {
      addIfInteger(ints, part);
    }
    return ints;
  }

  private static void addIfInteger(List<Integer> target, String text) {
    if (text == null) {
      return;
    }
    String trimmed = text.trim();
    if (trimmed.isEmpty()) {
      return;
    }
    int startIdx = (trimmed.charAt(0) == '-' || trimmed.charAt(0) == '+') ? 1 : 0;
    if (startIdx == trimmed.length()) {
      return;
    }
    for (int i = startIdx; i < trimmed.length(); i++) {
      if (!Character.isDigit(trimmed.charAt(i))) {
        return;
      }
    }
    target.add(Integer.valueOf(trimmed));
  }

  /**
   * Converts a value to a timestamp, accepting unpadded SQL fields, date-only and
   * ISO date-time strings while rejecting invalid calendar and clock fields.
   *
   * @param value
   *          the temporal, numeric, or string value
   * @return the converted SQL temporal value
   * @throws IllegalArgumentException
   *           if the value cannot be converted, carrying SQLState 22007 for
   *           invalid format or 22008 for out-of-range fields
   */
  public static Timestamp toTimestamp(Object value) {
    if (value instanceof Timestamp ts) {
      return ts;
    }
    if (value instanceof Date d) {
      return new Timestamp(d.getTime());
    }
    if (value instanceof Time t) {
      return new Timestamp(t.getTime());
    }
    if (value instanceof Number n) {
      return new Timestamp(n.longValue());
    }
    if (value instanceof OffsetDateTime odt) {
      return Timestamp.from(odt.toInstant());
    }
    if (value instanceof LocalDateTime ldt) {
      return Timestamp.valueOf((LocalDateTime) value);
    }
    if (value instanceof LocalDate ld) {
      return Timestamp.valueOf(((LocalDate) value).atStartOfDay());
    }
    String text = SqlText.valueOf(value).trim();
    String normalized = text.replace('T', ' ');
    try {
      return Timestamp.valueOf(LocalDateTime.parse(normalized, SQL_TIMESTAMP));
    } catch (DateTimeParseException ex) {
      try {
        return Timestamp.from(OffsetDateTime.parse(text, DateTimeFormatter.ISO_DATE_TIME).toInstant());
      } catch (DateTimeParseException ignore) {
        try {
          LocalDateTime ldt = LocalDateTime.parse(text, DateTimeFormatter.ISO_DATE_TIME);
          return Timestamp.valueOf(ldt);
        } catch (DateTimeParseException ignore2) {
          try {
            return Timestamp.valueOf(LocalDate.parse(text, SQL_DATE).atStartOfDay());
          } catch (DateTimeParseException invalid) {
            throw temporalFailure("TIMESTAMP", text, ex, ignore, ignore2, invalid);
          }
        }
      }
    }
  }

  /**
   * Converts a value to a date, accepting unpadded SQL dates and ISO date-time
   * strings while rejecting invalid calendar dates.
   *
   * @param value
   *          the temporal, numeric, or string value
   * @return the converted SQL temporal value
   * @throws IllegalArgumentException
   *           if the value cannot be converted, carrying SQLState 22007 for
   *           invalid format or 22008 for out-of-range fields
   */
  public static Date toDate(Object value) {
    if (value instanceof Date d) {
      return d;
    }
    if (value instanceof Timestamp ts) {
      return new Date(ts.getTime());
    }
    if (value instanceof LocalDate ld) {
      return Date.valueOf(ld);
    }
    if (value instanceof LocalDateTime ldt) {
      return Date.valueOf(((LocalDateTime) value).toLocalDate());
    }
    if (value instanceof Number n) {
      return new Date(n.longValue());
    }
    String text = SqlText.valueOf(value).trim();
    try {
      return Date.valueOf(LocalDate.parse(text, SQL_DATE));
    } catch (DateTimeParseException ex) {
      try {
        LocalDate parsed = LocalDate.parse(text.replace(' ', 'T'), DateTimeFormatter.ISO_DATE_TIME);
        return Date.valueOf(parsed);
      } catch (DateTimeParseException invalid) {
        throw temporalFailure("DATE", text, ex, invalid);
      }
    }
  }

  /**
   * Converts a value to a time, accepting unpadded SQL fields, fractional
   * seconds, and ISO date-time strings while rejecting out-of-range clock fields.
   * Fractions retain milliseconds; sub-millisecond digits are truncated. JDBC
   * times use the local date 1970-01-01, including conversions from timestamps,
   * epoch milliseconds, and Time instances carrying a different date. An
   * OffsetTime and an OffsetDateTime convert at the same instant to the current
   * SQL session displacement, as a cast to TIME WITHOUT TIME ZONE requires, while
   * a LocalDateTime contributes its own clock fields (#357).
   *
   * @param value
   *          the temporal, numeric, or string value
   * @return the converted SQL temporal value
   * @throws IllegalArgumentException
   *           if the value cannot be converted, carrying SQLState 22007 for
   *           invalid format or 22008 for out-of-range fields
   */
  public static Time toTime(Object value) {
    if (value instanceof Time t) {
      Time normalized = toTime(toLocalTime(t));
      return normalized.equals(t) ? t : normalized;
    }
    if (value instanceof Timestamp ts) {
      return toTime(ts.toLocalDateTime().toLocalTime());
    }
    if (value instanceof LocalTime lt) {
      Time time = Time.valueOf(lt);
      time.setTime(time.getTime() + lt.getNano() / 1_000_000);
      return time;
    }
    if (value instanceof OffsetTime offsetTime) {
      return toTime(offsetTime.withOffsetSameInstant(sessionOffset()).toLocalTime());
    }
    if (value instanceof OffsetDateTime offsetDateTime) {
      return toTime(offsetDateTime.withOffsetSameInstant(sessionOffset()).toLocalTime());
    }
    if (value instanceof LocalDateTime localDateTime) {
      return toTime(localDateTime.toLocalTime());
    }
    if (value instanceof Number n) {
      return toTime(new Time(n.longValue()));
    }
    String text = SqlText.valueOf(value).trim();
    try {
      return toTime(LocalTime.parse(text, SQL_TIME));
    } catch (DateTimeParseException ex) {
      try {
        LocalTime parsed = LocalTime.parse(text.replace(' ', 'T'), DateTimeFormatter.ISO_DATE_TIME);
        return toTime(parsed);
      } catch (DateTimeParseException invalid) {
        throw temporalFailure("TIME", text, ex, invalid);
      }
    }
  }

  /**
   * Classifies failed temporal parsing after all supported formats were tried. A
   * parser failure caused by DateTimeException means the format was read but its
   * fields could not be resolved; lexical failures have no such cause.
   *
   * @param target
   *          the SQL temporal type
   * @param text
   *          the input text
   * @param failures
   *          the failures from supported formats, in preference order
   * @return an engine exception carrying a data SQLState and the original parser
   *         failure
   */
  private static IllegalArgumentException temporalFailure(String target, String text,
      DateTimeParseException... failures) {
    DateTimeParseException original = failures[0];
    String state = "22007";
    for (DateTimeParseException failure : failures) {
      if (failure.getCause() instanceof DateTimeException) {
        original = failure;
        state = "22008";
        break;
      }
    }
    String message = "Invalid " + target + " value: " + SqlExceptions.diagnosticValue(text);
    return new IllegalArgumentException(message, new SQLDataException(message, state, original));
  }

}
