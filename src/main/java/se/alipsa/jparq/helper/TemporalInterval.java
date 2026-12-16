package se.alipsa.jparq.helper;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Period;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.regex.Pattern;

/**
 * Represents a SQL style interval with separate {@link Period} and
 * {@link Duration} components.
 *
 * <p>
 * The implementation keeps the calendar based portion (years/months/days) in
 * the {@link Period} and the time based portion (hours/minutes/seconds/nanos)
 * in the {@link Duration}. Instances are immutable.
 * </p>
 */
public final class TemporalInterval implements Comparable<TemporalInterval> {

  private static final ZoneId UTC = ZoneId.of("UTC");
  private static final long NANOS_PER_SECOND = 1_000_000_000L;
  private static final long NANOS_PER_DAY = 86_400L * NANOS_PER_SECOND;
  private static final Map<String, BiFunction<String, Integer, TemporalInterval>> UNIT_PARSERS = createUnitParsers();
  private static final Set<String> UNSUPPORTED_UNITS = Set.of("week", "weeks", "quarter", "quarters", "millisecond",
      "milliseconds", "microsecond", "microseconds");
  private static final Pattern DAY_FIELD = Pattern.compile("[0-9]+");
  // The seconds value grammar accepts a trailing period with no fractional
  // digits, e.g. '45.'; BigDecimal parses that form directly.
  private static final Pattern FRACTIONAL_FIELD = Pattern.compile("[0-9]+(\\.[0-9]*)?");

  private final Period period;
  private final Duration duration;
  private final boolean temporalDifference;
  private final IntervalQualifier qualifier;
  private final int fractionalPrecision;

  /**
   * Creates an interval, retaining whether temporal subtraction contributed to
   * it.
   *
   * @param period
   *          the calendar component
   * @param duration
   *          the time component
   * @param temporalDifference
   *          whether this value contains a temporal difference
   */
  TemporalInterval(Period period, Duration duration, boolean temporalDifference) {
    this(period, duration, temporalDifference,
        period.toTotalMonths() == 0
            ? IntervalQualifier.DAY_TO_SECOND
            : period.getDays() == 0 && duration.isZero() ? IntervalQualifier.YEAR_TO_MONTH : IntervalQualifier.MIXED,
        durationPrecision(duration));
  }

  /**
   * Restores interval components and declared fields from materialized storage.
   *
   * @param period
   *          calendar component
   * @param duration
   *          day/time component
   * @param temporalDifference
   *          subtraction provenance
   * @param qualifier
   *          retained SQL field range
   * @param fractionalPrecision
   *          retained fractional-second digits
   */
  TemporalInterval(Period period, Duration duration, boolean temporalDifference, IntervalQualifier qualifier,
      int fractionalPrecision) {
    this.period = Objects.requireNonNull(period, "period").normalized();
    this.duration = Objects.requireNonNull(duration, "duration");
    this.temporalDifference = temporalDifference;
    this.qualifier = Objects.requireNonNull(qualifier, "qualifier");
    if (fractionalPrecision < 0 || fractionalPrecision > 9) {
      throw new IllegalArgumentException("Interval fractional precision must be between 0 and 9");
    }
    this.fractionalPrecision = fractionalPrecision;
  }

  /**
   * Create a new interval from a {@link Period} and {@link Duration}.
   *
   * @param period
   *          the calendar component, not {@code null}
   * @param duration
   *          the time component, not {@code null}
   * @return the new interval instance
   */
  public static TemporalInterval of(Period period, Duration duration) {
    return new TemporalInterval(period, duration, false);
  }

  /**
   * Creates an interval of a declared single unit from a numeric amount, as
   * {@code INTERVAL (expression) unit} requires. Only a SECOND amount may be
   * fractional, since the text of the other single units cannot show a smaller
   * field; the text precision follows the digits the value itself carries.
   *
   * @param amount
   *          the numeric amount, not {@code null}
   * @param qualifier
   *          the declared unit, a single field
   * @return the interval bound to the declared unit
   * @throws IllegalArgumentException
   *           if the unit is not a supported single field or a fractional amount
   *           is given for a whole-number field
   * @throws ArithmeticException
   *           if the amount cannot be represented
   */
  public static TemporalInterval ofAmount(BigDecimal amount, IntervalQualifier qualifier) {
    switch (qualifier) {
      case YEAR:
        return new TemporalInterval(Period.ofYears(wholeAmount(amount, "YEAR").intValueExact()), Duration.ZERO, false,
            qualifier, 0);
      case MONTH:
        return new TemporalInterval(Period.ofMonths(wholeAmount(amount, "MONTH").intValueExact()), Duration.ZERO, false,
            qualifier, 0);
      case DAY:
        return new TemporalInterval(Period.ofDays(wholeAmount(amount, "DAY").intValueExact()), Duration.ZERO, false,
            qualifier, 0);
      case HOUR:
        return new TemporalInterval(Period.ZERO, Duration.ofHours(wholeAmount(amount, "HOUR").longValueExact()), false,
            qualifier, 0);
      case MINUTE:
        return new TemporalInterval(Period.ZERO, Duration.ofMinutes(wholeAmount(amount, "MINUTE").longValueExact()),
            false, qualifier, 0);
      case SECOND:
        Duration duration = secondsDuration(amount);
        return new TemporalInterval(Period.ZERO, duration, false, qualifier, durationPrecision(duration));
      default:
        throw new IllegalArgumentException("Unsupported interval unit: " + qualifier);
    }
  }

  /**
   * Reports the fractional digit count carried by a duration's sub-second
   * component.
   *
   * @param duration
   *          the time component
   * @return the non-negative digit count of the nanosecond component
   */
  private static int durationPrecision(Duration duration) {
    return Math.max(0, BigDecimal.valueOf(duration.getNano(), 9).stripTrailingZeros().scale());
  }

  /**
   * Reports a whole-number calendar or day amount unchanged.
   *
   * @param amount
   *          the numeric amount
   * @param unit
   *          the declared unit for diagnostics
   * @return the amount
   * @throws IllegalArgumentException
   *           if the amount is fractional
   */
  private static BigDecimal wholeAmount(BigDecimal amount, String unit) {
    if (amount.stripTrailingZeros().scale() > 0) {
      throw new IllegalArgumentException(
          "Fractional " + unit + " fields are not supported in an interval value expression: " + amount);
    }
    return amount;
  }

  /**
   * Reports whether temporal subtraction contributed to this interval. This
   * provenance does not affect interval equality or ordering.
   *
   * @return true for differences and interval arithmetic involving differences
   */
  public boolean isTemporalDifference() {
    return temporalDifference;
  }

  /**
   * Reports whether a unit or compound qualifier is supported by the parser.
   *
   * @param unit
   *          the unit name without precision decorations, or null
   * @return true if the unit is supported, ignoring case
   */
  public static boolean supportsUnit(String unit) {
    return unit != null && UNIT_PARSERS.containsKey(unit.toLowerCase(Locale.ROOT));
  }

  /**
   * Parses an interval literal. A leading sign on a DAY TO SECOND value applies
   * to the entire duration, including fractional seconds.
   *
   * @param literal
   *          the literal text (possibly quoted), may be {@code null}
   * @param explicitUnit
   *          optional explicit unit (e.g. {@code DAY}) or {@code null}
   * @return the parsed interval (never {@code null})
   * @throws IllegalArgumentException
   *           if the text or unit is invalid
   * @throws ArithmeticException
   *           if an amount cannot be represented
   * @throws java.time.DateTimeException
   *           if a compound time component is invalid
   * @throws UnsupportedOperationException
   *           if a known unit such as WEEK is not implemented
   */
  public static TemporalInterval parse(String literal, String explicitUnit) {
    return parse(literal, explicitUnit, null);
  }

  /**
   * Parses an interval literal, truncating fractional seconds to the declared
   * precision when one is given, as the standard's literal rules require.
   *
   * @param literal
   *          the literal text (possibly quoted), may be {@code null}
   * @param explicitUnit
   *          optional explicit unit (e.g. {@code DAY}) or {@code null}
   * @param fractionalPrecision
   *          declared fractional-second digits, or {@code null} when absent
   * @return the parsed interval (never {@code null})
   * @throws IllegalArgumentException
   *           if the text or unit is invalid
   * @throws ArithmeticException
   *           if an amount cannot be represented
   * @throws java.time.DateTimeException
   *           if a compound time component is invalid
   * @throws UnsupportedOperationException
   *           if a known unit such as WEEK is not implemented
   */
  public static TemporalInterval parse(String literal, String explicitUnit, Integer fractionalPrecision) {
    if ((literal == null || literal.isBlank()) && (explicitUnit == null || explicitUnit.isBlank())) {
      return of(Period.ZERO, Duration.ZERO);
    }

    String value = literal == null ? "" : literal.trim();
    if (value.startsWith("'") && value.endsWith("'") && value.length() >= 2) {
      value = value.substring(1, value.length() - 1);
    }

    if (explicitUnit != null && !explicitUnit.isBlank()) {
      return fromUnit(explicitUnit, value, fractionalPrecision);
    }

    if (value.isBlank()) {
      return of(Period.ZERO, Duration.ZERO);
    }

    String[] tokens = value.split("\\s+");
    if (tokens.length % 2 != 0) {
      throw new IllegalArgumentException("Interval literal must contain value/unit pairs: " + literal);
    }

    TemporalInterval result = null;
    for (int i = 0; i < tokens.length; i += 2) {
      String amount = tokens[i];
      String unit = tokens[i + 1];
      TemporalInterval next = fromUnit(unit, amount, fractionalPrecision);
      result = result == null ? next : result.plus(next);
    }
    return result;
  }

  /**
   * Dispatches a value to the registered parser for its unit or plural alias.
   *
   * @param unitRaw
   *          the unit name
   * @param amountLiteral
   *          the possibly quoted amount
   * @param declaredPrecision
   *          declared fractional-second digits, or {@code null} when absent
   * @return the parsed interval
   * @throws IllegalArgumentException
   *           if the amount is malformed or the unit is unknown
   * @throws ArithmeticException
   *           if the amount cannot be represented
   * @throws java.time.DateTimeException
   *           if a clock component is invalid
   * @throws UnsupportedOperationException
   *           if the unit is known but not implemented
   */
  private static TemporalInterval fromUnit(String unitRaw, String amountLiteral, Integer declaredPrecision) {
    String unit = unitRaw.toLowerCase(Locale.ROOT);
    String amt = amountLiteral.trim();
    if (amt.startsWith("'") && amt.endsWith("'")) {
      amt = amt.substring(1, amt.length() - 1);
    }
    if (amt.isBlank()) {
      throw new IllegalArgumentException("Empty interval value for unit " + unitRaw);
    }

    BiFunction<String, Integer, TemporalInterval> parser = UNIT_PARSERS.get(unit);
    if (parser != null) {
      TemporalInterval parsed = parser.apply(amt, declaredPrecision);
      int decimal = amt.lastIndexOf('.');
      int precision = declaredPrecision != null ? declaredPrecision : decimal < 0 ? 0 : amt.length() - decimal - 1;
      return new TemporalInterval(parsed.period, parsed.duration, false, IntervalQualifier.fromUnit(unit), precision);
    }
    if (UNSUPPORTED_UNITS.contains(unit)) {
      throw new UnsupportedOperationException("Unsupported interval unit: " + unitRaw);
    }
    throw new IllegalArgumentException("Unknown interval unit: " + unitRaw);
  }

  /**
   * Builds the shared unit registry, including plural aliases for single fields
   * and every standard compound qualifier.
   *
   * @return immutable unit-to-parser mappings
   */
  private static Map<String, BiFunction<String, Integer, TemporalInterval>> createUnitParsers() {
    Map<String, BiFunction<String, Integer, TemporalInterval>> parsers = new HashMap<>();
    parsers.put("year",
        (amount, precision) -> of(Period.ofYears(new BigDecimal(amount).intValueExact()), Duration.ZERO));
    parsers.put("month",
        (amount, precision) -> of(Period.ofMonths(new BigDecimal(amount).intValueExact()), Duration.ZERO));
    parsers.put("day", (amount, precision) -> of(Period.ofDays(new BigDecimal(amount).intValueExact()), Duration.ZERO));
    parsers.put("hour",
        (amount, precision) -> of(Period.ZERO, Duration.ofHours(new BigDecimal(amount).longValueExact())));
    parsers.put("minute",
        (amount, precision) -> of(Period.ZERO, Duration.ofMinutes(new BigDecimal(amount).longValueExact())));
    parsers.put("second", (amount, precision) -> of(Period.ZERO, secondsDuration(new BigDecimal(amount), precision)));
    Map.copyOf(parsers).forEach((unit, parser) -> parsers.put(unit + "s", parser));
    parsers.put("year to month", (amount, precision) -> parseYearToMonth(amount));
    parsers.put("day to hour",
        (amount, precision) -> parseCompoundClock(amount, true, 1, false, "DAY TO HOUR", precision));
    parsers.put("day to minute",
        (amount, precision) -> parseCompoundClock(amount, true, 2, false, "DAY TO MINUTE", precision));
    parsers.put("hour to minute",
        (amount, precision) -> parseCompoundClock(amount, false, 2, false, "HOUR TO MINUTE", precision));
    parsers.put("hour to second",
        (amount, precision) -> parseCompoundClock(amount, false, 3, false, "HOUR TO SECOND", precision));
    parsers.put("minute to second",
        (amount, precision) -> parseCompoundClock(amount, false, 2, true, "MINUTE TO SECOND", precision));
    parsers.put("day to second", (amount, precision) -> parseDayToSecond(amount, precision));
    return Map.copyOf(parsers);
  }

  /**
   * Converts a signed seconds amount to a duration at nanosecond precision.
   *
   * @param seconds
   *          the seconds amount
   * @return the time interval
   * @throws IllegalArgumentException
   *           if the amount carries more than nine fractional digits
   * @throws ArithmeticException
   *           if the amount cannot be represented
   */
  private static Duration secondsDuration(BigDecimal seconds) {
    return secondsDuration(seconds, null);
  }

  /**
   * Converts a signed seconds amount to a duration at nanosecond precision,
   * dropping fractional digits beyond the declared precision first, as the
   * standard's literal rules require.
   *
   * @param seconds
   *          the seconds amount
   * @param fractionalPrecision
   *          declared fractional-second digits, or {@code null} when absent
   * @return the time interval
   * @throws IllegalArgumentException
   *           if the amount carries more than nine fractional digits
   * @throws ArithmeticException
   *           if the amount cannot be represented
   */
  private static Duration secondsDuration(BigDecimal seconds, Integer fractionalPrecision) {
    BigDecimal effective = seconds;
    if (fractionalPrecision != null && effective.scale() > fractionalPrecision) {
      effective = effective.setScale(fractionalPrecision, RoundingMode.DOWN);
    }
    BigDecimal nanosValue = effective.movePointRight(9);
    BigDecimal integral = nanosValue.setScale(0, RoundingMode.DOWN);
    if (integral.compareTo(nanosValue) != 0) {
      throw new IllegalArgumentException(
          "Interval seconds value has more than nine fractional digits: " + effective.toPlainString());
    }
    long nanosTotal = integral.longValueExact();
    long whole = Math.floorDiv(nanosTotal, 1_000_000_000L);
    long nanos = Math.floorMod(nanosTotal, 1_000_000_000L);
    return Duration.ofSeconds(whole, nanos);
  }

  /**
   * Parses a [sign] year-month value such as {@code 1-2}. The sign applies to the
   * whole value.
   *
   * @param amount
   *          the compound amount
   * @return the signed period interval
   * @throws IllegalArgumentException
   *           if the year or month field is malformed
   * @throws ArithmeticException
   *           if a field cannot be represented
   */
  private static TemporalInterval parseYearToMonth(String amount) {
    boolean negative = amount.startsWith("-");
    String magnitude = negative || amount.startsWith("+") ? amount.substring(1) : amount;
    String[] fields = magnitude.split("-", -1);
    if (fields.length != 2 || !DAY_FIELD.matcher(fields[0]).matches() || !DAY_FIELD.matcher(fields[1]).matches()) {
      throw new IllegalArgumentException("Invalid YEAR TO MONTH interval literal: " + amount);
    }
    int years;
    int months;
    try {
      years = new BigDecimal(fields[0]).intValueExact();
      months = new BigDecimal(fields[1]).intValueExact();
    } catch (ArithmeticException overflow) {
      ArithmeticException failure = new ArithmeticException("YEAR TO MONTH field out of range");
      failure.initCause(overflow);
      throw failure;
    }
    if (months > 11) {
      throw new IllegalArgumentException("Invalid YEAR TO MONTH interval literal: " + amount);
    }
    Period period = Period.of(negative ? -years : years, negative ? -months : months, 0);
    return of(period, Duration.ZERO);
  }

  /**
   * Parses a [sign] day-and-clock or clock-only compound value such as
   * {@code 1 02:30} or {@code 1:30:45.5}. The sign applies to the whole value;
   * only a trailing SECOND field may carry a fraction.
   *
   * @param amount
   *          the compound amount
   * @param dayLeading
   *          whether a space-separated day field precedes the clock
   * @param clockFields
   *          the number of colon-separated clock fields
   * @param minuteLeading
   *          whether the clock starts at minutes rather than hours
   * @param label
   *          the qualifier name for diagnostics
   * @param fractionalPrecision
   *          declared fractional-second digits, or {@code null} when absent
   * @return the signed duration interval
   * @throws IllegalArgumentException
   *           if a field or format is invalid
   * @throws ArithmeticException
   *           if the day field cannot be represented
   */
  private static TemporalInterval parseCompoundClock(String amount, boolean dayLeading, int clockFields,
      boolean minuteLeading, String label, Integer fractionalPrecision) {
    boolean negative = amount.startsWith("-");
    String magnitude = negative || amount.startsWith("+") ? amount.substring(1) : amount;
    long days = 0;
    String clock = magnitude;
    if (dayLeading) {
      String[] parts = magnitude.split("\\s+");
      if (parts.length != 2 || !DAY_FIELD.matcher(parts[0]).matches()) {
        throw new IllegalArgumentException("Invalid " + label + " interval literal: " + amount);
      }
      try {
        days = Long.parseLong(parts[0]);
      } catch (NumberFormatException failure) {
        ArithmeticException overflow = new ArithmeticException(label + " day value out of range");
        overflow.initCause(failure);
        throw overflow;
      }
      clock = parts[1];
    }
    String[] fields = clock.split(":", -1);
    if (fields.length != clockFields) {
      throw new IllegalArgumentException("Invalid " + label + " interval literal: " + amount);
    }
    long hours = 0;
    long minutes = 0;
    BigDecimal seconds = null;
    for (int i = 0; i < fields.length; i++) {
      int fieldIndex = (minuteLeading ? 4 : 3) + i;
      String field = fields[i];
      boolean fractional = field.indexOf('.') >= 0;
      if (!FRACTIONAL_FIELD.matcher(field).matches() || (fractional && fieldIndex != 5)) {
        throw new IllegalArgumentException("Invalid " + label + " interval literal: " + amount);
      }
      if (fieldIndex == 5) {
        seconds = new BigDecimal(field);
        if (seconds.compareTo(BigDecimal.valueOf(60)) >= 0) {
          throw new IllegalArgumentException("Invalid " + label + " interval literal: " + amount);
        }
      } else {
        long value;
        try {
          value = Long.parseLong(field);
        } catch (NumberFormatException failure) {
          ArithmeticException overflow = new ArithmeticException(label + " field value out of range");
          overflow.initCause(failure);
          throw overflow;
        }
        // The field range only applies to non-leading fields; the leading
        // field may exceed it, e.g. '25:30' HOUR TO MINUTE.
        if (dayLeading || i > 0) {
          long maximum = fieldIndex == 3 ? 23 : 59;
          if (value > maximum) {
            throw new IllegalArgumentException("Invalid " + label + " interval literal: " + amount);
          }
        }
        if (fieldIndex == 3) {
          hours = value;
        } else {
          minutes = value;
        }
      }
    }
    Duration duration = Duration.ofDays(days).plusHours(hours).plusMinutes(minutes);
    if (seconds != null) {
      duration = duration.plus(secondsDuration(seconds, fractionalPrecision));
    }
    return of(Period.ZERO, negative ? duration.negated() : duration);
  }

  /**
   * Parses an optional sign, digit-only day field, and clock component.
   * Fractional seconds beyond a declared precision are dropped before the clock
   * is parsed, since the clock parser only accepts nine digits.
   *
   * @param amount
   *          the compound amount
   * @param fractionalPrecision
   *          declared fractional-second digits, or {@code null} when absent
   * @return the signed duration interval
   * @throws IllegalArgumentException
   *           if the day field or format is invalid
   * @throws ArithmeticException
   *           if the duration cannot be represented
   * @throws java.time.DateTimeException
   *           if the clock component is invalid
   */
  private static TemporalInterval parseDayToSecond(String amount, Integer fractionalPrecision) {
    boolean negative = amount.startsWith("-");
    String magnitude = negative || amount.startsWith("+") ? amount.substring(1) : amount;
    String[] parts = magnitude.split("\\s+");
    if (parts.length != 2 || !DAY_FIELD.matcher(parts[0]).matches()) {
      throw new IllegalArgumentException("Invalid DAY TO SECOND interval literal: " + amount);
    }
    long days;
    try {
      days = Long.parseLong(parts[0]);
    } catch (NumberFormatException failure) {
      ArithmeticException overflow = new ArithmeticException("DAY TO SECOND day value out of range");
      overflow.initCause(failure);
      throw overflow;
    }
    String clock = parts[1];
    if (fractionalPrecision != null) {
      int decimal = clock.lastIndexOf('.');
      String fraction = decimal >= 0 ? clock.substring(decimal + 1) : "";
      // Truncate only an all-ASCII-digit fraction: any other character (including
      // non-ASCII Unicode digits) after the kept digits must still fail the clock
      // parse instead of being silently dropped.
      if (decimal >= 0 && fraction.chars().allMatch(c -> c >= '0' && c <= '9')
          && fraction.length() > fractionalPrecision) {
        clock = fractionalPrecision == 0
            ? clock.substring(0, decimal)
            : clock.substring(0, decimal + 1 + fractionalPrecision);
      }
    }
    LocalTime timePart = LocalTime.parse(clock);
    Duration duration = Duration.ofDays(days).plusHours(timePart.getHour()).plusMinutes(timePart.getMinute())
        .plusSeconds(timePart.getSecond()).plusNanos(timePart.getNano());
    return of(Period.ZERO, negative ? duration.negated() : duration);
  }

  /**
   * Add another interval.
   *
   * @param other
   *          the interval to add
   * @return the combined interval
   */
  public TemporalInterval plus(TemporalInterval other) {
    return new TemporalInterval(period.plus(other.period), duration.plus(other.duration),
        temporalDifference || other.temporalDifference, qualifier.common(other.qualifier),
        Math.max(fractionalPrecision, other.fractionalPrecision));
  }

  /**
   * Subtract another interval.
   *
   * @param other
   *          the interval to subtract
   * @return the resulting interval
   */
  public TemporalInterval minus(TemporalInterval other) {
    return new TemporalInterval(period.minus(other.period), duration.minus(other.duration),
        temporalDifference || other.temporalDifference, qualifier.common(other.qualifier),
        Math.max(fractionalPrecision, other.fractionalPrecision));
  }

  /**
   * Negate this interval.
   *
   * @return the negated interval
   */
  public TemporalInterval negate() {
    return new TemporalInterval(period.negated(), duration.negated(), temporalDifference, qualifier,
        fractionalPrecision);
  }

  /**
   * Multiplies an interval, truncating toward zero to its last declared field.
   *
   * @param factor
   *          exact numeric multiplier
   * @return the scaled interval with the same fields and precision
   * @throws ArithmeticException
   *           if the result exceeds the interval range
   */
  public TemporalInterval multipliedBy(BigDecimal factor) {
    Accumulator accumulator = new Accumulator();
    accumulator.add(this);
    return accumulator.result(factor, BigDecimal.ONE);
  }

  /**
   * Divides an interval, truncating toward zero to its last declared field.
   *
   * @param divisor
   *          exact numeric divisor, which may be negative
   * @return the scaled interval with the same fields and precision
   * @throws ArithmeticException
   *           if the divisor is zero or the result exceeds the interval range
   */
  public TemporalInterval dividedBy(BigDecimal divisor) {
    Accumulator accumulator = new Accumulator();
    accumulator.add(this);
    return accumulator.result(BigDecimal.ONE, divisor);
  }

  /**
   * Convenience wrapper around {@link Accumulator} that divides this interval by
   * a positive count. Aggregates use the accumulator directly. Quotients are
   * truncated toward zero to the last declared field and the retained
   * fractional-second precision.
   *
   * @param divisor
   *          the positive count
   * @return the divided interval
   * @throws IllegalArgumentException
   *           if the divisor is not positive
   * @throws ArithmeticException
   *           if the quotient exceeds the component or epoch comparison range
   */
  public TemporalInterval dividedBy(long divisor) {
    Accumulator accumulator = new Accumulator();
    accumulator.add(this);
    return accumulator.result(divisor);
  }

  /**
   * Computes exact day-time nanoseconds without a calendar anchor.
   *
   * @return total day-time nanoseconds
   */
  private BigInteger totalNanos() {
    return BigInteger.valueOf(period.getDays()).multiply(BigInteger.valueOf(NANOS_PER_DAY))
        .add(BigInteger.valueOf(duration.getSeconds()).multiply(BigInteger.valueOf(NANOS_PER_SECOND)))
        .add(BigInteger.valueOf(duration.getNano()));
  }

  /**
   * Accumulates exact interval totals, checking component ranges only on output.
   */
  public static final class Accumulator {
    private BigInteger months = BigInteger.ZERO;
    private BigInteger nanos = BigInteger.ZERO;
    private IntervalQualifier qualifier;
    private int precision;
    private boolean temporalDifference;

    /** Creates an empty interval accumulator. */
    public Accumulator() {
      // Totals start at zero; the first operand supplies the field range.
    }

    /**
     * Adds an interval without narrowing intermediate totals.
     *
     * @param interval
     *          the non-null operand
     */
    public void add(TemporalInterval interval) {
      months = months.add(BigInteger.valueOf(interval.period.toTotalMonths()));
      nanos = nanos.add(BigInteger.valueOf(interval.period.getDays()).multiply(BigInteger.valueOf(NANOS_PER_DAY)))
          .add(BigInteger.valueOf(interval.duration.getSeconds()).multiply(BigInteger.valueOf(NANOS_PER_SECOND)))
          .add(BigInteger.valueOf(interval.duration.getNano()));
      qualifier = qualifier == null ? interval.qualifier : qualifier.common(interval.qualifier);
      precision = Math.max(precision, interval.fractionalPrecision);
      temporalDifference |= interval.temporalDifference;
    }

    /**
     * Produces a sum or average, truncating toward zero to the retained type.
     * Day-leading and mixed results keep whole days in the calendar component when
     * they fit its integer field. Results must fit the epoch comparison range used
     * by {@link TemporalInterval#toDuration()}.
     *
     * @param divisor
     *          one for SUM, or the positive non-null operand count for AVG
     * @return the interval result, or null if no operands were added
     * @throws IllegalArgumentException
     *           if the divisor is not positive
     * @throws ArithmeticException
     *           if the result exceeds the component or epoch comparison range
     */
    public TemporalInterval result(long divisor) {
      if (divisor <= 0) {
        throw new IllegalArgumentException("Interval divisor must be positive: " + divisor);
      }
      return result(BigDecimal.ONE, BigDecimal.valueOf(divisor));
    }

    /**
     * Scales totals directly in units of the last field, avoiding intermediate
     * rounding for repeating quotients.
     *
     * @param multiplier
     *          exact multiplier
     * @param divisor
     *          nonzero divisor
     * @return the scaled interval, or null for an empty accumulator
     * @throws ArithmeticException
     *           if division by zero or interval overflow occurs
     */
    private TemporalInterval result(BigDecimal multiplier, BigDecimal divisor) {
      if (qualifier == null) {
        return null;
      }
      BigDecimal monthUnit = qualifier == IntervalQualifier.YEAR ? BigDecimal.valueOf(12) : BigDecimal.ONE;
      BigInteger averageMonths = new BigDecimal(months).multiply(multiplier)
          .divide(divisor.multiply(monthUnit), 0, RoundingMode.DOWN).toBigIntegerExact()
          .multiply(monthUnit.toBigIntegerExact());
      long unitNanos = switch (qualifier.trailing()) {
        case 2 -> NANOS_PER_DAY;
        case 3 -> 3_600L * NANOS_PER_SECOND;
        case 4 -> 60L * NANOS_PER_SECOND;
        default -> BigInteger.TEN.pow(9 - precision).longValueExact();
      };
      BigInteger unit = BigInteger.valueOf(unitNanos);
      BigInteger averageNanos = new BigDecimal(nanos).multiply(multiplier)
          .divide(divisor.multiply(new BigDecimal(unit)), 0, RoundingMode.DOWN).toBigIntegerExact().multiply(unit);
      int days = 0;
      if (qualifier.leading() == IntervalQualifier.DAY.leading() || qualifier == IntervalQualifier.MIXED) {
        BigInteger[] dayParts = averageNanos.divideAndRemainder(BigInteger.valueOf(NANOS_PER_DAY));
        // Larger day counts stay in Duration; EXTRACT must account for those days
        // (#678).
        if (dayParts[0].bitLength() <= 31) {
          days = dayParts[0].intValueExact();
          averageNanos = dayParts[1];
        }
      }
      BigInteger[] seconds = averageNanos.divideAndRemainder(BigInteger.valueOf(NANOS_PER_SECOND));
      Duration resultDuration = Duration.ofSeconds(seconds[0].longValueExact(), seconds[1].intValueExact());
      BigInteger[] calendar = averageMonths.divideAndRemainder(BigInteger.valueOf(12));
      TemporalInterval result = new TemporalInterval(
          Period.of(calendar[0].intValueExact(), calendar[1].intValueExact(), days), resultDuration, temporalDifference,
          qualifier, precision);
      try {
        result.toDuration();
      } catch (DateTimeException outOfRange) {
        ArithmeticException overflow = new ArithmeticException("Interval result exceeds the epoch comparison range");
        overflow.initCause(outOfRange);
        throw overflow;
      }
      return result;
    }
  }

  /**
   * The calendar component of the interval.
   *
   * @return the calendar component of the interval.
   */
  public Period period() {
    return period;
  }

  /**
   * The time component of the interval.
   *
   * @return the time component of the interval.
   */
  public Duration duration() {
    return duration;
  }

  /**
   * Determine whether the interval has a time component that is not a whole
   * number of days.
   *
   * @return {@code true} if a sub-day component exists
   */
  public boolean hasTimeComponent() {
    Duration remainder = duration.minus(Duration.ofDays(duration.toDays()));
    return !remainder.isZero();
  }

  /**
   * Convert the interval to a {@link Duration} using a fixed calendar anchor (UTC
   * epoch). This enables comparisons between intervals that include calendar and
   * time portions.
   *
   * @return the derived duration
   */
  public Duration toDuration() {
    LocalDateTime base = LocalDate.ofEpochDay(0).atStartOfDay();
    LocalDateTime end = base.plus(period).plus(duration);
    return Duration.between(base.atZone(UTC), end.atZone(UTC));
  }

  /**
   * Compares same-family intervals by total months or exact day-time nanoseconds.
   * Legacy mixed values retain their calendar-anchor ordering.
   *
   * @param other
   *          the interval to compare
   * @return a negative value, zero, or a positive value according to interval
   *         order
   */
  @Override
  public int compareTo(TemporalInterval other) {
    if (qualifier.trailing() < 2 && other.qualifier.trailing() < 2) {
      return Long.compare(period.toTotalMonths(), other.period.toTotalMonths());
    }
    if (qualifier.leading() >= 2 && other.qualifier.leading() >= 2) {
      return totalNanos().compareTo(other.totalNanos());
    }
    return this.toDuration().compareTo(other.toDuration());
  }

  /**
   * Compute an interval representing {@code end - start}.
   *
   * @param start
   *          the starting temporal value
   * @param end
   *          the ending temporal value
   * @return the resulting interval, marked as an internal temporal difference
   */
  public static TemporalInterval between(java.time.temporal.TemporalAccessor start,
      java.time.temporal.TemporalAccessor end) {
    Objects.requireNonNull(start, "start");
    Objects.requireNonNull(end, "end");

    if (start instanceof LocalDate sDate && end instanceof LocalDate eDate) {
      Period diff = Period.between(sDate, eDate);
      return new TemporalInterval(diff, Duration.ZERO, true);
    }

    if (start instanceof LocalTime sTime && end instanceof LocalTime eTime) {
      Duration diff = Duration.between(sTime, eTime);
      return new TemporalInterval(Period.ZERO, diff, true, IntervalQualifier.HOUR_TO_SECOND, durationPrecision(diff));
    }

    LocalDateTime startDt = toDateTime(start);
    LocalDateTime endDt = toDateTime(end);
    if (startDt != null && endDt != null) {
      Duration diff = Duration.between(startDt, endDt);
      return new TemporalInterval(Period.ZERO, diff, true);
    }

    throw new IllegalArgumentException("Unsupported temporal types: " + start.getClass() + " and " + end.getClass());
  }

  private static LocalDateTime toDateTime(java.time.temporal.TemporalAccessor accessor) {
    if (accessor instanceof LocalDateTime ldt) {
      return ldt;
    }
    if (accessor instanceof LocalDate ld) {
      return ld.atStartOfDay();
    }
    if (accessor instanceof Instant instant) {
      return LocalDateTime.ofInstant(instant, UTC);
    }
    if (accessor instanceof java.sql.Timestamp ts) {
      return ts.toLocalDateTime();
    }
    if (accessor instanceof java.sql.Date date) {
      return date.toLocalDate().atStartOfDay();
    }
    return null;
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (!(obj instanceof TemporalInterval other)) {
      return false;
    }
    return period.equals(other.period) && duration.equals(other.duration);
  }

  @Override
  public int hashCode() {
    return Objects.hash(period, duration);
  }

  /**
   * Reports the retained SQL interval field range.
   *
   * @return the interval qualifier
   */
  public IntervalQualifier qualifier() {
    return qualifier;
  }

  /**
   * Reports fractional-second precision retained across materialization.
   *
   * @return the number of fractional-second digits
   */
  public int fractionalPrecision() {
    return fractionalPrecision;
  }

  /**
   * Applies an explicitly declared fractional-second precision, truncating the
   * sub-second value toward zero to the declared digits, as the standard's
   * interval literal and numeric conversion rules require.
   *
   * @param precision
   *          fractional digits from zero through nine
   * @return an interval whose value is truncated to the declared precision
   * @throws IllegalArgumentException
   *           if precision is invalid
   */
  public TemporalInterval withFractionalPrecision(int precision) {
    return new TemporalInterval(period, truncateFractionalSeconds(duration, precision), temporalDifference, qualifier,
        precision);
  }

  /**
   * Truncates the sub-second component of a duration toward zero to the given
   * fractional digit count, preserving the whole-second component and sign.
   *
   * @param duration
   *          the time component
   * @param precision
   *          fractional digits from zero through nine
   * @return the duration with excess sub-second digits dropped
   */
  private static Duration truncateFractionalSeconds(Duration duration, int precision) {
    if (precision >= 9) {
      return duration;
    }
    Duration magnitude = duration.abs();
    long divisor = 1;
    for (int digits = precision; digits < 9; digits++) {
      divisor *= 10;
    }
    long truncated = (magnitude.getNano() / divisor) * divisor;
    Duration result = magnitude.withNanos((int) truncated);
    return duration.isNegative() ? result.negated() : result;
  }

  /**
   * Returns an interval value string using its retained SQL fields. Positive
   * values omit the optional plus sign; fractional precision is preserved.
   *
   * @return value text without the INTERVAL keyword or qualifier
   */
  @Override
  public String toString() {
    long months = period.toTotalMonths();
    if (qualifier == IntervalQualifier.YEAR) {
      return Long.toString(months / 12);
    }
    if (qualifier == IntervalQualifier.MONTH) {
      return Long.toString(months);
    }
    if (qualifier == IntervalQualifier.YEAR_TO_MONTH) {
      return yearMonthText(months);
    }
    BigDecimal seconds = BigDecimal.valueOf(period.getDays()).multiply(BigDecimal.valueOf(86400))
        .add(BigDecimal.valueOf(duration.getSeconds())).add(BigDecimal.valueOf(duration.getNano(), 9));
    if (qualifier == IntervalQualifier.MIXED) {
      return yearMonthText(months) + " " + dayTimeText(seconds, IntervalQualifier.DAY_TO_SECOND);
    }
    return dayTimeText(seconds, qualifier);
  }

  /**
   * Formats day/time fields without changing the leading unit.
   *
   * @param seconds
   *          total signed seconds
   * @param fields
   *          output field range
   * @return SQL interval value text
   */
  private String dayTimeText(BigDecimal seconds, IntervalQualifier fields) {
    String sign = seconds.signum() < 0 ? "-" : "";
    BigDecimal magnitude = seconds.abs();
    long[] divisors = {
        86400, 3600, 60, 1
    };
    StringBuilder text = new StringBuilder(sign);
    for (int field = fields.leading(); field <= fields.trailing(); field++) {
      BigDecimal divisor = BigDecimal.valueOf(divisors[field - 2]);
      if (field == 5) {
        String second = magnitude.setScale(fractionalPrecision, RoundingMode.DOWN).toPlainString();
        if (field != fields.leading() && magnitude.compareTo(BigDecimal.TEN) < 0) {
          text.append('0');
        }
        text.append(second);
      } else {
        BigInteger whole = magnitude.divideToIntegralValue(divisor).toBigIntegerExact();
        if (field != fields.leading() && whole.compareTo(BigInteger.TEN) < 0) {
          text.append('0');
        }
        text.append(whole);
        magnitude = magnitude.remainder(divisor);
      }
      if (field < fields.trailing()) {
        text.append(field == 2 ? ' ' : ':');
      }
    }
    return text.toString();
  }

  /**
   * Formats normalized year/month fields without an optional positive sign.
   *
   * @param months
   *          signed total months
   * @return YEAR TO MONTH value text
   */
  private static String yearMonthText(long months) {
    long magnitude = Math.abs(months);
    return String.format(Locale.ROOT, "%s%d-%02d", months < 0 ? "-" : "", magnitude / 12, magnitude % 12);
  }
}
