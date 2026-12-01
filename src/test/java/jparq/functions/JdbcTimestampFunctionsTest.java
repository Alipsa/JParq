package jparq.functions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Paths;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.TimeZone;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.engine.function.StatementTime;

/** JDBC regression tests for timestamp interval constants. */
class JdbcTimestampFunctionsTest {

  /**
   * Executes every JDBC interval with native and escape syntax in both query
   * shapes.
   *
   * @param unit
   *          JDBC interval constant
   * @param amount
   *          interval count
   * @param expected
   *          timestamp after adding the interval count
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "SQL_TSI_FRAC_SECOND, 123456789, 2024-01-01 00:00:00.123456789", "SQL_TSI_SECOND, 2, 2024-01-01 00:00:02",
      "SQL_TSI_FRAC_SECOND, 1, 2024-01-01 00:00:00.000000001", "SQL_TSI_FRAC_SECOND, -1, 2023-12-31 23:59:59.999999999",
      "SQL_TSI_MINUTE, 2, 2024-01-01 00:02:00", "SQL_TSI_HOUR, 2, 2024-01-01 02:00:00",
      "SQL_TSI_DAY, 2, 2024-01-03 00:00:00", "SQL_TSI_WEEK, 2, 2024-01-15 00:00:00",
      "SQL_TSI_MONTH, 2, 2024-03-01 00:00:00", "SQL_TSI_QUARTER, 2, 2024-07-01 00:00:00",
      "SQL_TSI_YEAR, 2, 2026-01-01 00:00:00", "SQL_TSI_FRAC_SECOND, 3000000000, 2024-01-01 00:00:03",
      "SQL_TSI_FRAC_SECOND, -3000000000, 2023-12-31 23:59:57"
  })
  void timestampIntervalsExecute(String unit, long amount, String expected) throws Exception {
    executeIntervalModes(unit, amount, expected);
  }

  /**
   * Executes every unprefixed interval keyword with native and escape syntax in
   * both query shapes.
   *
   * @param unit
   *          unprefixed interval keyword
   * @param amount
   *          interval count
   * @param expected
   *          timestamp after adding the interval count
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "FRAC_SECOND, 123456789, 2024-01-01 00:00:00.123456789", "SECOND, 2, 2024-01-01 00:00:02",
      "FRAC_SECOND, 1, 2024-01-01 00:00:00.000000001", "FRAC_SECOND, -1, 2023-12-31 23:59:59.999999999",
      "MINUTE, 2, 2024-01-01 00:02:00", "HOUR, 2, 2024-01-01 02:00:00", "DAY, 2, 2024-01-03 00:00:00",
      "WEEK, 2, 2024-01-15 00:00:00", "MONTH, 2, 2024-03-01 00:00:00", "QUARTER, 2, 2024-07-01 00:00:00",
      "YEAR, 2, 2026-01-01 00:00:00", "FRAC_SECOND, 3000000000, 2024-01-01 00:00:03",
      "FRAC_SECOND, -3000000000, 2023-12-31 23:59:57"
  })
  void timestampIntervalsExecuteUnprefixed(String unit, long amount, String expected) throws Exception {
    executeIntervalModes(unit, amount, expected);
  }

  /**
   * Pins the bare {@code DAY} keyword failure reported in issue 341.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void bareDayIntervalMatchesIssueReproduction() throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection
            .prepareStatement("SELECT TIMESTAMPADD(DAY, 1, TIMESTAMP '2024-01-01 00:00:00') FROM mtcars LIMIT 1");
        var result = statement.executeQuery()) {
      assertTrue(result.next());
      assertEquals("2024-01-02 00:00:00.0", result.getObject(1).toString());
      assertFalse(result.next());
    }
  }

  /**
   * Runs a timestamp interval through every pushdown, escape, and case mode.
   *
   * @param unit
   *          interval unit token, prefixed or bare
   * @param amount
   *          interval count
   * @param expected
   *          timestamp after adding the interval count
   * @throws Exception
   *           if JDBC execution fails
   */
  private void executeIntervalModes(String unit, long amount, String expected) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    for (int mode = 0; mode < 64; mode++) {
      boolean predicate = (mode & 1) != 0;
      boolean projection = (mode & 2) != 0;
      boolean from = (mode & 4) != 0;
      boolean escape = (mode & 8) != 0;
      String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
      boolean lowerCase = (mode & 16) != 0;
      boolean literalEscape = (mode & 32) != 0;
      String token = lowerCase ? unit.toLowerCase(Locale.ROOT) : unit;
      String start = literalEscape ? "{ts '2024-01-01 00:00:00'}" : "TIMESTAMP '2024-01-01 00:00:00'";
      String end = literalEscape ? "{ts '" + expected + "'}" : "TIMESTAMP '" + expected + "'";
      String add = "TIMESTAMPADD(" + token + ", " + amount + ", " + start + ")";
      String diff = "TIMESTAMPDIFF(" + token + ", " + start + ", " + end + ")";
      String query = "SELECT " + (escape ? "{fn " + add + "}, {fn " + diff + "}" : add + ", " + diff)
          + (from ? " FROM mtcars WHERE cyl = 6 LIMIT 1" : "");
      try (var connection = DriverManager.getConnection(url);
          var statement = connection.prepareStatement(query);
          var result = statement.executeQuery()) {
        assertTrue(result.next(), query);
        assertEquals(Timestamp.valueOf(expected), result.getTimestamp(1), query);
        assertEquals(amount, result.getLong(2), query);
        assertFalse(result.next(), query);
      }
    }
  }

  /** Uses long arithmetic when converting large quarter counts into months. */
  @Test
  void timestampAddLargeQuarterCount() {
    LocalDateTime start = LocalDateTime.of(2024, 1, 1, 0, 0);
    assertEquals(LocalDateTime.of(250002024, 1, 1, 0, 0),
        DateTimeFunctions.timestampAdd(List.of("SQL_TSI_QUARTER", 1000000000L, start)));
    assertEquals(LocalDateTime.of(-249997976, 1, 1, 0, 0),
        DateTimeFunctions.timestampAdd(List.of("SQL_TSI_QUARTER", -1000000000L, start)));
  }

  /**
   * Preserves large JDBC date and timestamp results within the storage range.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void largeJdbcTemporalResultsRemainExact() throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    String query = "SELECT TIMESTAMPADD(SQL_TSI_YEAR, 280000000, TIMESTAMP '2024-01-01 00:00:00.123456789'), "
        + "TIMESTAMPADD(SQL_TSI_YEAR, 280000000, CAST(TIMESTAMP '2024-01-01 00:00:00' AS DATE))";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.prepareStatement(query);
        var result = statement.executeQuery()) {
      assertTrue(result.next());
      assertEquals(LocalDateTime.of(280002024, 1, 1, 0, 0, 0, 123456789), result.getTimestamp(1).toLocalDateTime());
      assertEquals(LocalDate.of(280002024, 1, 1), result.getDate(2).toLocalDate());
      assertFalse(result.next());
    }
  }

  /**
   * Preserves JDBC calendar normalization and the valid year-1 boundary.
   *
   * @param zone
   *          JVM default time zone for the query
   * @param expression
   *          timestamp addition crossing a gap
   * @param expected
   *          normalized JDBC value
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource(value = {
      "Europe/Stockholm | TIMESTAMPADD(SQL_TSI_HOUR, 2, TIMESTAMP '2024-03-31 00:30:00') | 2024-03-31 03:30:00.0",
      "Europe/Stockholm | TIMESTAMPADD(SQL_TSI_DAY, 1, TIMESTAMP '2024-03-30 02:30:00') | 2024-03-31 03:30:00.0",
      "America/New_York | TIMESTAMPADD(SQL_TSI_HOUR, 2, TIMESTAMP '2024-03-10 00:30:00') | 2024-03-10 03:30:00.0",
      "UTC | TIMESTAMPADD(SQL_TSI_HOUR, 2, TIMESTAMP '2024-03-31 00:30:00') | 2024-03-31 02:30:00.0",
      "Pacific/Kiritimati | TIMESTAMPADD(SQL_TSI_DAY, 1, TIMESTAMP '1994-12-30 12:00:00') | 1995-01-01 12:00:00.0",
      "Pacific/Kiritimati | TIMESTAMPADD(SQL_TSI_DAY, 1, DATE '1994-12-30') | 1995-01-01",
      "UTC | TIMESTAMPADD(SQL_TSI_YEAR, -2023, TIMESTAMP '2024-01-01 00:00:00') | 0001-01-01 00:00:00.0",
      "UTC | TIMESTAMPADD(SQL_TSI_YEAR, -2023, DATE '2024-01-01') | 0001-01-01",
      "UTC | TIMESTAMPADD(SQL_TSI_DAY, 1, DATE '1582-10-04') | 1582-10-15",
      "Europe/Stockholm | TIMESTAMPADD(SQL_TSI_DAY, 1, DATE '1582-10-04') | 1582-10-15",
      "UTC | TIMESTAMPADD(SQL_TSI_DAY, 1, TIMESTAMP '1582-10-04 12:00:00') | 1582-10-15 12:00:00.0",
      "Europe/Stockholm | TIMESTAMPADD(SQL_TSI_DAY, 1, TIMESTAMP '1582-10-04 12:00:00') | 1582-10-15 12:00:00.0"
  }, delimiter = '|')
  void timestampAddPreservesCalendarNormalization(String zone, String expression, String expected) throws Exception {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
          var statement = connection.prepareStatement("SELECT " + expression);
          var result = statement.executeQuery()) {
        assertTrue(result.next());
        assertEquals(expected, result.getString(1));
        assertFalse(result.next());
      }
    } finally {
      TimeZone.setDefault(original);
    }
  }

  /**
   * Promotes a date to midnight for sub-day units instead of leaking an
   * unsupported-temporal-type exception (issue #345).
   */
  @Test
  void subDayUnitOnDatePromotesToMidnightTimestamp() {
    assertEquals(Timestamp.valueOf(LocalDateTime.of(2024, 1, 1, 1, 0)),
        DateTimeFunctions.timestampAdd(List.of("SQL_TSI_HOUR", 1L, Date.valueOf(LocalDate.of(2024, 1, 1)))));
    assertEquals(LocalDateTime.of(2024, 1, 1, 1, 0),
        DateTimeFunctions.timestampAdd(List.of("SQL_TSI_HOUR", 1L, LocalDate.of(2024, 1, 1))));
    assertEquals(24L, DateTimeFunctions.timestampDiff(
        List.of("SQL_TSI_HOUR", Date.valueOf(LocalDate.of(2024, 1, 1)), Date.valueOf(LocalDate.of(2024, 1, 2)))));
  }

  /**
   * Anchors a time operand to the statement's current date when a day-or-larger
   * unit is applied, returning a timestamp per the ODBC rule (issue #345).
   */
  @Test
  void dayUnitOnTimeAnchorsToCurrentDate() {
    try (var scope = new StatementTime().open()) {
      LocalDate today = StatementTime.current().toLocalDate();
      assertEquals(Timestamp.valueOf(today.plusDays(1).atTime(10, 0)),
          DateTimeFunctions.timestampAdd(List.of("SQL_TSI_DAY", 1L, Time.valueOf(LocalTime.of(10, 0)))));
      assertEquals(0L, DateTimeFunctions.timestampDiff(List.of("SQL_TSI_DAY", Time.valueOf(LocalTime.of(0, 0)),
          Timestamp.valueOf(StatementTime.current().toLocalDateTime()))));
    }
  }

  /**
   * Anchors a time with a time zone to the statement's current date for a
   * day-or-larger unit while preserving its offset, returning a timestamp with
   * zone.
   */
  @Test
  void dayUnitOnOffsetTimeAnchorsAndPreservesZone() {
    try (var scope = new StatementTime().open()) {
      OffsetTime time = OffsetTime.of(LocalTime.of(10, 0), ZoneOffset.ofHours(5));
      OffsetDateTime expected = OffsetDateTime
          .of(StatementTime.current().toLocalDate(), LocalTime.of(10, 0), ZoneOffset.ofHours(5)).plusDays(1);
      assertEquals(expected, DateTimeFunctions.timestampAdd(List.of("SQL_TSI_DAY", 1L, time)));
    }
  }

  /**
   * Classifies a sub-day difference mixing a time operand with a timestamp
   * operand instead of silently anchoring the time to an arbitrary date (issue
   * #346).
   */
  @Test
  void subDayDiffMixingTimeAndTimestampIsClassified() {
    IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
        () -> DateTimeFunctions.timestampDiff(List.of("SQL_TSI_HOUR", Time.valueOf(LocalTime.of(10, 0)),
            Timestamp.valueOf(LocalDateTime.of(2024, 1, 1, 12, 0)))));
    SQLException cause = (SQLException) failure.getCause();
    assertEquals("42000", cause.getSQLState());
  }

  /**
   * Classifies the datetime field overflow of a sub-day unit that promotes a date
   * to midnight beyond the timestamp range (issue #345).
   */
  @Test
  void subDayUnitOnDateOverflowIsClassified() {
    IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> DateTimeFunctions
        .timestampAdd(List.of("SQL_TSI_HOUR", 5_000_000_000_000L, Date.valueOf(LocalDate.of(2024, 1, 1)))));
    SQLException cause = (SQLException) failure.getCause();
    assertEquals("22008", cause.getSQLState());
  }

  /**
   * Executes the issue #345 addition reproductions: a sub-day unit on a DATE
   * literal promotes the date to midnight and returns a timestamp.
   *
   * @param unit
   *          sub-day JDBC interval constant
   * @param amount
   *          interval count
   * @param expectedAdd
   *          promoted timestamp after the addition
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource(value = {
      "SQL_TSI_FRAC_SECOND | 500000000 | 2024-01-01 00:00:00.500", "SQL_TSI_SECOND | 1 | 2024-01-01 00:00:01",
      "SQL_TSI_MINUTE | 30 | 2024-01-01 00:30:00", "SQL_TSI_HOUR | 1 | 2024-01-01 01:00:00"
  }, delimiter = '|')
  void subDayUnitOnDateLiteralExecutes(String unit, long amount, String expectedAdd) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT TIMESTAMPADD(" + unit + ", " + amount + ", DATE '2024-01-01')")) {
      assertTrue(result.next());
      assertEquals(Timestamp.valueOf(expectedAdd), result.getTimestamp(1));
      assertFalse(result.next());
    }
  }

  /**
   * Executes the issue #345 difference reproductions: a sub-day unit between two
   * DATE literals measures the promoted midnight-to-midnight span.
   *
   * @param unit
   *          sub-day JDBC interval constant
   * @param expected
   *          difference for one day expressed in the unit
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource(value = {
      "SQL_TSI_FRAC_SECOND | 86400000000000", "SQL_TSI_SECOND | 86400", "SQL_TSI_MINUTE | 1440", "SQL_TSI_HOUR | 24"
  }, delimiter = '|')
  void subDayUnitOnDateDiffExecutes(String unit, long expected) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT TIMESTAMPDIFF(" + unit + ", DATE '2024-01-01', DATE '2024-01-02')")) {
      assertTrue(result.next());
      assertEquals(expected, result.getLong(1));
      assertFalse(result.next());
    }
  }

  /**
   * Anchors a TIME literal to the execution date for day-or-larger units (ODBC):
   * TIMESTAMPADD returns a timestamp on the next day, TIMESTAMPDIFF measures from
   * midnight of the current day, and a DATE operand keeps its own date.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void dayUnitOnTimeAnchorsToCurrentDateExecutes() throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT TIMESTAMPADD(DAY, 1, TIME '10:00:00'), CURRENT_DATE")) {
        assertTrue(result.next());
        // Compare against CURRENT_DATE of the same statement: within one
        // statement it shares the anchor's clock, so the assertion cannot
        // straddle midnight.
        LocalDate today = result.getDate(2).toLocalDate();
        assertEquals(Timestamp.valueOf(today.plusDays(1).atTime(10, 0)), result.getTimestamp(1));
        assertFalse(result.next());
      }
      try (var result = statement.executeQuery("SELECT TIMESTAMPDIFF(DAY, TIME '00:00:00', CURRENT_TIMESTAMP)")) {
        assertTrue(result.next());
        assertEquals(0L, result.getLong(1));
        assertFalse(result.next());
      }
      try (var result = statement
          .executeQuery("SELECT TIMESTAMPDIFF(DAY, DATE '2024-01-01', TIME '10:00:00'), CURRENT_DATE")) {
        assertTrue(result.next());
        LocalDate today = result.getDate(2).toLocalDate();
        assertEquals(today.toEpochDay() - LocalDate.of(2024, 1, 1).toEpochDay(), result.getLong(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Anchors a day-or-larger addition on a time with a time zone to the
   * statement's current date while preserving the offset, returning a timestamp
   * with zone. The date and time come from the same statement so the assertion
   * cannot straddle midnight.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void dayUnitOnTimeWithZonePreservesOffsetExecutes() throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT TIMESTAMPADD(DAY, 1, CURRENT_TIME), CURRENT_DATE, CURRENT_TIME")) {
      assertTrue(result.next());
      Object value = result.getObject(1);
      LocalDate today = result.getDate(2).toLocalDate();
      OffsetTime time = (OffsetTime) result.getObject(3);
      assertInstanceOf(OffsetDateTime.class, value);
      assertEquals(today.plusDays(1).atTime(time.toLocalTime()).atOffset(time.getOffset()), value);
      assertFalse(result.next());
    }
  }

  /**
   * Classifies a sub-day difference between a TIME operand and a DATE or
   * TIMESTAMP operand in every argument order (issue #346) instead of failing
   * only for some orders.
   *
   * @param expression
   *          mixed-operand difference expression
   * @throws Exception
   *           if JDBC setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "TIMESTAMPDIFF(HOUR, TIME '10:00:00', TIMESTAMP '2024-01-01 12:00:00')",
      "TIMESTAMPDIFF(HOUR, TIMESTAMP '2024-01-01 12:00:00', TIME '10:00:00')",
      "TIMESTAMPDIFF(MINUTE, TIME '10:00:00', TIMESTAMP '2024-01-01 12:00:00')",
      "TIMESTAMPDIFF(HOUR, DATE '2024-01-01', TIME '10:00:00')",
      "TIMESTAMPDIFF(HOUR, TIME '10:00:00', DATE '2024-01-01')"
  })
  void subDayMixedTimeOperandIsClassified(String expression) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (var statement = connection.prepareStatement("SELECT " + expression);
            var result = statement.executeQuery()) {
          assertTrue(result.next());
          result.getObject(1);
        }
      });
      assertEquals("42000", failure.getSQLState());
    }
  }

  /**
   * Measures a difference between DATE and TIMESTAMP operands in either order by
   * promoting the date to midnight (issue #346).
   *
   * @param expression
   *          date/timestamp difference expression
   * @param expected
   *          expected difference in days
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource(value = {
      "TIMESTAMPDIFF(DAY, DATE '2024-01-01', TIMESTAMP '2024-01-03 06:00:00') | 2",
      "TIMESTAMPDIFF(DAY, TIMESTAMP '2024-01-01 00:00:00', DATE '2024-01-03') | 2"
  }, delimiter = '|')
  void dateTimestampDiffIsOrderInsensitive(String expression, long expected) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT " + expression)) {
      assertTrue(result.next());
      assertEquals(expected, result.getLong(1));
      assertFalse(result.next());
    }
  }

  /**
   * Measures a sub-day difference between two TIME literals as the time-of-day
   * span, independent of the anchor date.
   *
   * @param expression
   *          time/timestamp difference expression
   * @param expected
   *          expected difference
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource(value = {
      "TIMESTAMPDIFF(HOUR, TIME '10:00:00', TIME '14:00:00') | 4",
      "TIMESTAMPDIFF(MINUTE, TIME '10:00:00', TIME '10:01:00') | 1",
      "TIMESTAMPDIFF(SECOND, TIME '09:59:59', TIME '10:00:01') | 2"
  }, delimiter = '|')
  void subDayTimeTimeDiffMeasuresTimeOfDay(String expression, long expected) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT " + expression)) {
      assertTrue(result.next());
      assertEquals(expected, result.getLong(1));
      assertFalse(result.next());
    }
  }

  /**
   * Classifies numeric and datetime field overflow through the JDBC boundary.
   *
   * @param expression
   *          overflowing timestamp expression
   * @param expectedState
   *          expected JDBC SQLState
   * @throws Exception
   *           if JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource(value = {
      "TIMESTAMPADD(SQL_TSI_QUARTER, 9223372036854775807, TIMESTAMP '2024-01-01 00:00:00') | 22003",
      "TIMESTAMPADD(SQL_TSI_QUARTER, -9223372036854775807, TIMESTAMP '2024-01-01 00:00:00') | 22003",
      "TIMESTAMPADD(SQL_TSI_SECOND, 9223372036854775808, TIMESTAMP '2024-01-01 00:00:00') | 22003",
      "TIMESTAMPDIFF(SQL_TSI_FRAC_SECOND, TIMESTAMP '1700-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00') | 22003",
      "TIMESTAMPDIFF(SQL_TSI_FRAC_SECOND, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '1700-01-01 00:00:00') | 22003",
      "TIMESTAMPADD(SQL_TSI_DAY, 9000000000000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_MONTH, 9223372036854775807, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_SECOND, 9223372036854775807, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, 2000000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, -2024, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, -2024, DATE '2024-01-01') | 22008",
      "TIMESTAMPADD(SQL_TSI_HOUR, 5000000000000, DATE '2024-01-01') | 22008",
      "TIMESTAMPADD(SQL_TSI_DAY, -9000000000000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_MONTH, -9223372036854775807, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_SECOND, -9223372036854775807, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, -2000000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, 293000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, -293000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_DAY, 365000000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_DAY, -365000000000, TIMESTAMP '2024-01-01 00:00:00') | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, 999997975, CAST(TIMESTAMP '2024-01-01 00:00:00' AS DATE)) | 22008",
      "TIMESTAMPADD(SQL_TSI_YEAR, -293000000, CAST(TIMESTAMP '2024-01-01 00:00:00' AS DATE)) | 22008",
      "TIMESTAMPDIFF(SQL_TSI_YEAR, TIMESTAMP '2024-01-01 00:00:00', "
          + "TIMESTAMPADD(SQL_TSI_YEAR, 999997975, TIMESTAMP '2024-01-01 00:00:00')) | 22008"
  }, delimiter = '|')
  void timestampOverflowIsClassified(String expression, String expectedState) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (var statement = connection.prepareStatement("SELECT " + expression);
            var result = statement.executeQuery()) {
          assertTrue(result.next());
          result.getObject(1);
        }
      });
      assertEquals(expectedState, failure.getSQLState());
    }
  }

  /**
   * Supports date literal escapes nested inside JDBC function escapes.
   *
   * @param unit
   *          calendar interval constant
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SQL_TSI_DAY", "SQL_TSI_WEEK", "SQL_TSI_MONTH", "SQL_TSI_QUARTER", "SQL_TSI_YEAR"
  })
  void timestampIntervalsWithDateEscapes(String unit) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    String query = "SELECT {fn TIMESTAMPDIFF(" + unit + ", {d '2024-01-01'}, " + "{fn TIMESTAMPADD(" + unit
        + ", 2, {d '2024-01-01'})})}";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.prepareStatement(query);
        var result = statement.executeQuery()) {
      assertTrue(result.next());
      assertEquals(2, result.getLong(1));
    }
  }

  /**
   * Keeps similarly named columns bound outside the interval keyword position.
   *
   * @param expression
   *          projection using a column or an interval keyword
   * @param expected
   *          expected projection value
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource(value = {
      "SQL_TSI_DAY | 2", "ABS(SQL_TSI_DAY) | 2",
      "TIMESTAMPADD(SQL_TSI_DAY, SQL_TSI_DAY, TIMESTAMP '2024-01-01 00:00:00') | 2024-01-03 00:00:00.0",
      "TIMESTAMPADD(t.SQL_TSI_HOUR, 2, TIMESTAMP '2024-01-01 00:00:00') | 2024-01-01 00:02:00.0",
      "TIMESTAMPADD(\"SQL_TSI_HOUR\", 2, TIMESTAMP '2024-01-01 00:00:00') | 2024-01-03 00:00:00.0",
      "TIMESTAMPADD('SQL_TSI_DAY', 2, TIMESTAMP '2024-01-01 00:00:00') | 2024-01-03 00:00:00.0",
      "TIMESTAMPADD(week, 1, TIMESTAMP '2024-01-01 00:00:00') | 2024-01-08 00:00:00.0",
      "TIMESTAMPADD(\"week\", 1, TIMESTAMP '2024-01-01 00:00:00') | 2025-01-01 00:00:00.0",
      "TIMESTAMPADD(t.week, 1, TIMESTAMP '2024-01-01 00:00:00') | 2025-01-01 00:00:00.0",
      "TIMESTAMPADD(dayofyear, 1, TIMESTAMP '2024-01-01 00:00:00') | 2025-01-01 00:00:00.0"
  }, delimiter = '|', quoteCharacter = '`')
  void timestampUnitsPreserveColumnBindings(String expression, String expected) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    String query = "SELECT " + expression + " FROM (SELECT 2 AS sql_tsi_day, 'SQL_TSI_MINUTE' AS sql_tsi_hour, "
        + "'SQL_TSI_DAY' AS \"SQL_TSI_HOUR\", 'SQL_TSI_YEAR' AS week, 'SQL_TSI_YEAR' AS dayofyear) t";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.prepareStatement(query);
        var result = statement.executeQuery()) {
      assertTrue(result.next());
      assertEquals(expected, result.getString(1));
      assertFalse(result.next());
    }
  }

  /**
   * Normalizes interval keywords inside nested query scopes and predicates.
   *
   * @param query
   *          query returning a two-day difference
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "WITH c AS (SELECT TIMESTAMPADD(SQL_TSI_DAY, 2, TIMESTAMP '2024-01-01 00:00:00') AS ts) "
          + "SELECT TIMESTAMPDIFF(SQL_TSI_DAY, TIMESTAMP '2024-01-01 00:00:00', ts) FROM c",
      "SELECT (SELECT TIMESTAMPDIFF(SQL_TSI_DAY, TIMESTAMP '2024-01-01 00:00:00', "
          + "TIMESTAMP '2024-01-03 00:00:00')) FROM mtcars LIMIT 1",
      "SELECT 2 FROM mtcars WHERE cyl = 6 AND TIMESTAMPDIFF(SQL_TSI_DAY, "
          + "TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-03 00:00:00') = 2 LIMIT 1"
  })
  void timestampUnitsNormalizeNestedScopes(String query) throws Exception {
    var directory = Paths.get(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.prepareStatement(query);
        var result = statement.executeQuery()) {
      assertTrue(result.next());
      assertEquals(2, result.getLong(1));
      assertFalse(result.next());
    }
  }
}
