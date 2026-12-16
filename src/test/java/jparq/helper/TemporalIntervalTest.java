package jparq.helper;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Period;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.TemporalInterval;

/** Tests for {@link TemporalInterval}. */
class TemporalIntervalTest {

  /** Keeps difference provenance through arithmetic without changing equality. */
  @Test
  void temporalDifferenceProvenanceSurvivesArithmetic() {
    TemporalInterval literal = TemporalInterval.parse("1", "HOUR");
    TemporalInterval difference = TemporalInterval.between(LocalTime.of(10, 0), LocalTime.of(11, 0));
    assertFalse(literal.isTemporalDifference());
    assertTrue(difference.isTemporalDifference());
    assertEquals(literal, difference);
    assertEquals(literal.hashCode(), difference.hashCode());
    assertEquals(0, literal.compareTo(difference));
    assertTrue(difference.negate().isTemporalDifference());
    assertTrue(literal.plus(difference).isTemporalDifference());
    assertTrue(difference.plus(literal).isTemporalDifference());
    assertTrue(literal.minus(difference).isTemporalDifference());
    assertTrue(difference.minus(literal).isTemporalDifference());
    assertFalse(literal.negate().isTemporalDifference());
    assertFalse(literal.plus(literal).isTemporalDifference());
    assertFalse(literal.minus(literal).isTemporalDifference());
  }

  /**
   * Exercises registered parsers and aliases with independent expectations.
   *
   * @param unit
   *          the unit or alias
   * @param amount
   *          the interval amount
   * @param period
   *          the expected ISO period
   * @param duration
   *          the expected ISO duration
   */
  @ParameterizedTest
  @CsvSource({
      "year,1,P1Y,PT0S", "years,1,P1Y,PT0S", "month,1,P1M,PT0S", "months,1,P1M,PT0S", "day,1,P1D,PT0S",
      "days,1,P1D,PT0S", "hour,1,P0D,PT1H", "hours,1,P0D,PT1H", "minute,1,P0D,PT1M", "minutes,1,P0D,PT1M",
      "second,1,P0D,PT1S", "seconds,1,P0D,PT1S", "day to second,1 00:00:00,P0D,PT24H", "year to month,1-2,P1Y2M,PT0S",
      "day to hour,1 02,P0D,PT26H", "day to minute,1 02:30,P0D,PT26H30M", "hour to minute,1:30,P0D,PT1H30M",
      "hour to second,1:30:45,P0D,PT1H30M45S", "minute to second,30:45,P0D,PT30M45S"
  })
  void registeredUnitParsers(String unit, String amount, String period, String duration) {
    assertTrue(TemporalInterval.supportsUnit(unit));
    assertEquals(TemporalInterval.of(Period.parse(period), Duration.parse(duration)),
        TemporalInterval.parse(amount, unit));
  }

  /**
   * Checks compound qualifier signs, fractional seconds, and text round-trips.
   */
  @Test
  void compoundQualifierSignsAndRoundTrips() {
    TemporalInterval yearToMonth = TemporalInterval.parse("-1-2", "YEAR TO MONTH");
    assertEquals(Period.of(-1, -2, 0), yearToMonth.period());
    assertEquals("-1-02", yearToMonth.toString());
    assertEquals(IntervalQualifier.YEAR_TO_MONTH, yearToMonth.qualifier());
    assertEquals(Duration.ofDays(1).plusHours(2), TemporalInterval.parse("1 02", "DAY TO HOUR").duration());
    assertEquals(Duration.ofHours(1).plusMinutes(30).plusSeconds(45).plusNanos(500_000_000),
        TemporalInterval.parse("1:30:45.5", "HOUR TO SECOND").duration());
    assertEquals(Duration.ofMinutes(30).plusSeconds(45),
        TemporalInterval.parse("30:45", "MINUTE TO SECOND").duration());
    assertEquals("1 02", TemporalInterval.parse("1 02", "DAY TO HOUR").toString());
    assertEquals("1:30", TemporalInterval.parse("1:30", "HOUR TO MINUTE").toString());
    assertEquals("30:45", TemporalInterval.parse("30:45", "MINUTE TO SECOND").toString());
    assertEquals("1:30:45.5", TemporalInterval.parse("1:30:45.5", "HOUR TO SECOND").toString());
    assertEquals(Duration.ofHours(25).plusMinutes(30), TemporalInterval.parse("25:30", "HOUR TO MINUTE").duration());
    assertEquals("25:30", TemporalInterval.parse("25:30", "HOUR TO MINUTE").toString());
    assertEquals(Duration.ofHours(30), TemporalInterval.parse("30:00:00", "HOUR TO SECOND").duration());
    assertEquals(Duration.ofMinutes(90), TemporalInterval.parse("90:00", "MINUTE TO SECOND").duration());
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("1-2-3", "YEAR TO MONTH"));
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("1-14", "YEAR TO MONTH"));
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("1:30.5", "HOUR TO MINUTE"));
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("1:30:45.1234567891", "HOUR TO SECOND"));
    assertThrows(ArithmeticException.class, () -> TemporalInterval.parse("99999999999999999999 02", "DAY TO HOUR"));
  }

  /**
   * Builds intervals of a declared single unit from numeric amounts.
   */
  @Test
  void ofAmountUsesTheDeclaredUnit() {
    assertEquals(Period.ofYears(2), TemporalInterval.ofAmount(BigDecimal.valueOf(2), IntervalQualifier.YEAR).period());
    assertEquals(IntervalQualifier.YEAR,
        TemporalInterval.ofAmount(BigDecimal.valueOf(2), IntervalQualifier.YEAR).qualifier());
    assertEquals(Duration.ofHours(3),
        TemporalInterval.ofAmount(BigDecimal.valueOf(3), IntervalQualifier.HOUR).duration());
    assertEquals(Duration.ofSeconds(1, 500_000_000),
        TemporalInterval.ofAmount(new BigDecimal("1.5"), IntervalQualifier.SECOND).duration());
    assertEquals(Duration.ofSeconds(1, 500_000_000),
        TemporalInterval.ofAmount(new BigDecimal("1.5000000000"), IntervalQualifier.SECOND).duration());
    assertEquals(1, TemporalInterval.ofAmount(new BigDecimal("1.5"), IntervalQualifier.SECOND).fractionalPrecision());
    assertEquals(0, TemporalInterval.ofAmount(new BigDecimal("3"), IntervalQualifier.HOUR).fractionalPrecision());
    assertEquals(Period.ofDays(-3), TemporalInterval.ofAmount(BigDecimal.valueOf(-3), IntervalQualifier.DAY).period());
    assertThrows(IllegalArgumentException.class,
        () -> TemporalInterval.ofAmount(new BigDecimal("1.5"), IntervalQualifier.DAY));
    assertThrows(IllegalArgumentException.class,
        () -> TemporalInterval.ofAmount(new BigDecimal("1.5"), IntervalQualifier.HOUR));
    assertThrows(IllegalArgumentException.class,
        () -> TemporalInterval.ofAmount(new BigDecimal("1.5"), IntervalQualifier.MINUTE));
    assertThrows(IllegalArgumentException.class,
        () -> TemporalInterval.ofAmount(BigDecimal.ONE, IntervalQualifier.YEAR_TO_MONTH));
  }

  @Test
  void parsesIntervalLiterals() {
    TemporalInterval years = TemporalInterval.parse("'2'", "YEAR");
    assertEquals(Period.ofYears(2), years.period());
    assertEquals(Duration.ZERO, years.duration());

    TemporalInterval months = TemporalInterval.parse("5", "MONTH");
    assertEquals(Period.ofMonths(5), months.period());
    assertEquals(Duration.ZERO, months.duration());

    TemporalInterval dayToSecond = TemporalInterval.parse("2 01:30:00", "DAY TO SECOND");
    assertEquals(Period.ZERO, dayToSecond.period());
    assertEquals(Duration.ofDays(2).plusHours(1).plusMinutes(30), dayToSecond.duration());
  }

  @Test
  void validatesIntervalLiterals() {
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("10 extra", null));
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("1", "DAY TO SECOND"));
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("5", "LIGHTYEAR"));
  }

  /**
   * Accepts a trailing period with no fractional digits in the seconds field
   * only; non-seconds fields still reject any period.
   */
  @Test
  void trailingPeriodSecondsField() {
    assertEquals(Duration.ofSeconds(45), TemporalInterval.parse("45.", "SECOND").duration());
    assertEquals(Duration.ofHours(1).plusMinutes(30).plusSeconds(45),
        TemporalInterval.parse("1:30:45.", "HOUR TO SECOND").duration());
    assertEquals(Duration.ofMinutes(30).plusSeconds(45),
        TemporalInterval.parse("30:45.", "MINUTE TO SECOND").duration());
    assertEquals("1:30:45", TemporalInterval.parse("1:30:45.", "HOUR TO SECOND").toString());
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("1:30.", "HOUR TO MINUTE"));
    assertThrows(IllegalArgumentException.class, () -> TemporalInterval.parse("30..45", "MINUTE TO SECOND"));
  }

  /**
   * Checks compound signs and fractional seconds independently of SQL parsing.
   */
  @Test
  void compoundSignsAndFractionalSeconds() {
    assertEquals(Duration.ofMillis(-93784500), TemporalInterval.parse("-1 02:03:04.5", "DAY TO SECOND").duration());
    assertEquals(Duration.ofMillis(93784500), TemporalInterval.parse("+1 02:03:04.5", "DAY TO SECOND").duration());
    assertEquals(Duration.ofMillis(-500), TemporalInterval.parse("-0 00:00:00.5", "DAY TO SECOND").duration());
    assertEquals(Duration.ofNanos(1), TemporalInterval.parse("0 00:00:00.000000001", "DAY TO SECOND").duration());
  }

  /** Checks supported units without parsing a literal amount. */
  @Test
  void supportedUnitNames() {
    assertTrue(TemporalInterval.supportsUnit("DaY"));
    assertTrue(TemporalInterval.supportsUnit("seconds"));
    assertTrue(TemporalInterval.supportsUnit("DAY TO SECOND"));
    assertTrue(TemporalInterval.supportsUnit("YEAR TO MONTH"));
    assertTrue(TemporalInterval.supportsUnit("DAY TO HOUR"));
    assertTrue(TemporalInterval.supportsUnit("DAY TO MINUTE"));
    assertTrue(TemporalInterval.supportsUnit("HOUR TO MINUTE"));
    assertTrue(TemporalInterval.supportsUnit("HOUR TO SECOND"));
    assertTrue(TemporalInterval.supportsUnit("MINUTE TO SECOND"));
    assertFalse(TemporalInterval.supportsUnit("WEEK"));
    assertFalse(TemporalInterval.supportsUnit("QUARTER TO YEAR"));
    assertFalse(TemporalInterval.supportsUnit(null));
  }

  @Test
  void supportsArithmeticAndComparison() {
    TemporalInterval left = TemporalInterval.parse("1", "DAY");
    TemporalInterval right = TemporalInterval.parse("12", "HOUR");

    TemporalInterval sum = left.plus(right);
    assertEquals(Period.ofDays(1), sum.period());
    assertEquals(Duration.ofHours(12), sum.duration());

    TemporalInterval difference = left.minus(right);
    assertEquals(Period.ofDays(1), difference.period());
    assertEquals(Duration.ofHours(-12), difference.duration());

    assertEquals(difference.negate(), right.minus(left));
    assertTrue(sum.hasTimeComponent());
    assertFalse(left.hasTimeComponent());
    assertTrue(sum.compareTo(right) > 0);
  }

  /** Verifies division truncation, provenance, and invalid count handling. */
  @Test
  void dividesWithinDeclaredFields() {
    for (String unit : java.util.List.of("YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND")) {
      TemporalInterval divided = TemporalInterval.parse("3", unit).dividedBy(2);
      assertEquals("1", divided.toString());
      assertEquals(TemporalInterval.parse("1", unit).toDuration(), divided.toDuration());
      assertEquals("0", TemporalInterval.parse("-1", unit).dividedBy(2).toString());
    }
    TemporalInterval fraction = TemporalInterval.parse("0.001", "SECOND", 3).dividedBy(2);
    assertEquals(Duration.ZERO, fraction.duration());
    assertEquals(3, fraction.fractionalPrecision());
    TemporalInterval difference = TemporalInterval.between(LocalTime.NOON, LocalTime.of(12, 0, 3));
    assertTrue(difference.dividedBy(2).isTemporalDifference());
    assertThrows(IllegalArgumentException.class, () -> difference.dividedBy(0));
    assertThrows(IllegalArgumentException.class, () -> difference.dividedBy(-1));
    assertNull(new TemporalInterval.Accumulator().result(1));
    TemporalInterval overflowing = TemporalInterval.of(Period.ofDays(1), Duration.ofSeconds(Long.MAX_VALUE));
    assertThrows(ArithmeticException.class, () -> overflowing.dividedBy(1));
  }

  /** Preserves calendar days without splitting hour-leading intervals. */
  @Test
  void retainsAggregateDayComponents() {
    for (String value : java.util.List.of("1 12", "-1 12")) {
      TemporalInterval interval = TemporalInterval.parse(value, "DAY TO HOUR");
      String sign = value.startsWith("-") ? "-" : "";
      TemporalInterval expected = TemporalInterval.parse(sign + "1", "DAY")
          .plus(TemporalInterval.parse(sign + "12", "HOUR"));
      assertEquals(expected, interval.dividedBy(1));
    }
    TemporalInterval mixed = TemporalInterval.of(Period.of(1, 2, 3), Duration.ofHours(12));
    assertEquals(mixed, mixed.dividedBy(1));
    TemporalInterval hours = TemporalInterval.parse("36", "HOUR").dividedBy(1);
    assertEquals(Period.ZERO, hours.period());
    assertEquals(Duration.ofHours(36), hours.duration());
    TemporalInterval.Accumulator days = new TemporalInterval.Accumulator();
    days.add(TemporalInterval.parse("1500000000", "DAY"));
    days.add(TemporalInterval.parse("1500000000", "DAY"));
    assertEquals(Period.ZERO, days.result(1).period());
    assertEquals(Duration.ofDays(3_000_000_000L), days.result(1).toDuration());
  }

  /**
   * Checks final epoch boundaries while allowing arbitrarily large cancellation.
   */
  @Test
  void checksAggregateComparisonRangeAfterCancellation() {
    for (LocalDate boundary : java.util.List.of(LocalDate.MIN, LocalDate.MAX)) {
      TemporalInterval.Accumulator total = new TemporalInterval.Accumulator();
      long days = boundary.toEpochDay();
      total.add(TemporalInterval.of(Period.ZERO, Duration.ofDays(days)));
      assertEquals(Duration.ofDays(days), total.result(1).toDuration());
      total.add(TemporalInterval.parse(days < 0 ? "-1" : "1", "DAY"));
      assertThrows(ArithmeticException.class, () -> total.result(1));
    }
    TemporalInterval.Accumulator total = new TemporalInterval.Accumulator();
    TemporalInterval large = TemporalInterval.of(Period.ZERO, Duration.ofSeconds(Long.MAX_VALUE));
    total.add(large);
    total.add(large);
    total.add(large.negate());
    total.add(large.negate());
    total.add(TemporalInterval.parse("1", "HOUR"));
    assertEquals(Duration.ofHours(1), total.result(1).toDuration());
  }

  @Test
  void convertsBetweenTemporalTypes() {
    TemporalInterval fromDates = TemporalInterval.between(LocalDate.of(2020, 1, 1), LocalDate.of(2020, 1, 3));
    assertEquals(Period.ofDays(2), fromDates.period());
    assertEquals(Duration.ZERO, fromDates.duration());

    TemporalInterval fromTimes = TemporalInterval.between(LocalTime.of(10, 0), LocalTime.of(11, 15));
    assertEquals(Period.ZERO, fromTimes.period());
    assertEquals(Duration.ofMinutes(75), fromTimes.duration());
    assertEquals(IntervalQualifier.HOUR_TO_SECOND, fromTimes.qualifier());

    Instant start = LocalDateTime.of(2020, 1, 1, 0, 0).toInstant(java.time.ZoneOffset.UTC);
    Instant end = start.plusSeconds(90);
    TemporalInterval fromInstants = TemporalInterval.between(start, end);
    assertEquals(Duration.ofSeconds(90), fromInstants.duration());
    assertEquals(Period.ZERO, fromInstants.period());
  }
}
