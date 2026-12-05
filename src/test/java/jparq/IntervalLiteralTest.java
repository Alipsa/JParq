package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.ResultSetMetaData;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Period;
import java.util.List;
import net.sf.jsqlparser.expression.IntervalExpression;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.function.DateTimeFunctions;
import se.alipsa.jparq.helper.TemporalInterval;

/** JDBC regressions for qualified interval literals and their data errors. */
class IntervalLiteralTest {

  @TempDir
  Path directory;

  /**
   * Checks each supported single-field unit with embedded and unary signs.
   *
   * @param unit
   *          the interval unit
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"
  })
  void qualifiedUnitsAndSigns(String unit) throws Exception {
    for (String amount : new String[]{
        "2", "-2", "+2"
    }) {
      for (String sign : new String[]{
          "", "+", "-"
      }) {
        int value = amount.startsWith("-") ? -2 : 2;
        value = "-".equals(sign) ? -value : value;
        TemporalInterval expected = switch (unit) {
          case "YEAR" -> TemporalInterval.of(Period.ofYears(value), Duration.ZERO);
          case "MONTH" -> TemporalInterval.of(Period.ofMonths(value), Duration.ZERO);
          case "DAY" -> TemporalInterval.of(Period.ofDays(value), Duration.ZERO);
          case "HOUR" -> TemporalInterval.of(Period.ZERO, Duration.ofHours(value));
          case "MINUTE" -> TemporalInterval.of(Period.ZERO, Duration.ofMinutes(value));
          case "SECOND" -> TemporalInterval.of(Period.ZERO, Duration.ofSeconds(value));
          default -> throw new AssertionError("Unexpected unit: " + unit);
        };
        assertEquals(expected, query(sign + "INTERVAL '" + amount + "' " + unit));
        assertEquals(expected, query(sign + "INTERVAL '" + amount + " " + unit + "'"));
      }
    }
  }

  /**
   * Verifies fractional seconds and compound qualifier support.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void fractionalAndCompoundIntervals() throws Exception {
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1250)), query("INTERVAL '1.25' SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofDays(1).plusHours(2).plusMinutes(3).plusSeconds(4)),
        query("INTERVAL '1 02:03:04' DAY TO SECOND"));
    assertEquals(TemporalInterval.of(Period.ofDays(1), Duration.ofHours(2)), query("INTERVAL '1 day 2 hours'"));
  }

  /**
   * Supports the standard multi-field qualifiers in literals and temporal
   * arithmetic, with the sign applying to the whole value.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void multiFieldQualifiers() throws Exception {
    assertEquals(TemporalInterval.of(Period.of(1, 2, 0), Duration.ZERO), query("INTERVAL '1-2' YEAR TO MONTH"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofDays(1).plusHours(2)),
        query("INTERVAL '1 02' DAY TO HOUR"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofDays(1).plusHours(2).plusMinutes(30)),
        query("INTERVAL '1 02:30' DAY TO MINUTE"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofHours(1).plusMinutes(30)),
        query("INTERVAL '1:30' HOUR TO MINUTE"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofHours(1).plusMinutes(30).plusSeconds(45)),
        query("INTERVAL '1:30:45' HOUR TO SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMinutes(30).plusSeconds(45)),
        query("INTERVAL '30:45' MINUTE TO SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofHours(25).plusMinutes(30)),
        query("INTERVAL '25:30' HOUR TO MINUTE"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofHours(30)), query("INTERVAL '30:00:00' HOUR TO SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMinutes(90)), query("INTERVAL '90:00' MINUTE TO SECOND"));
    assertEquals(Timestamp.valueOf("2022-11-30 00:00:00"),
        query("TIMESTAMP '2024-01-31 00:00:00' + INTERVAL '-1-2' YEAR TO MONTH"));
    assertEquals(Timestamp.valueOf("2024-01-02 02:00:00"),
        query("TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1 02' DAY TO HOUR"));
    assertEquals(Timestamp.valueOf("2024-01-02 02:30:00"),
        query("TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1 02:30' DAY TO MINUTE"));
    assertEquals(Timestamp.valueOf("2024-01-01 01:30:00"),
        query("TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1:30' HOUR TO MINUTE"));
    assertEquals(Timestamp.valueOf("2024-01-01 01:30:45"),
        query("TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1:30:45' HOUR TO SECOND"));
    assertEquals(Timestamp.valueOf("2024-01-01 00:30:45"),
        query("TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '30:45' MINUTE TO SECOND"));
    assertEquals(Timestamp.valueOf("2023-12-30 22:00:00"),
        query("TIMESTAMP '2024-01-01 00:00:00' - INTERVAL '1 02' DAY TO HOUR"));
  }

  /**
   * Classifies malformed multi-field values as data errors.
   *
   * @param expression
   *          the invalid interval
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '1-2-3' YEAR TO MONTH", "INTERVAL '1-12' YEAR TO MONTH", "INTERVAL '1-14' YEAR TO MONTH",
      "INTERVAL '1 02:30' DAY TO HOUR", "INTERVAL '1:30:45' HOUR TO MINUTE", "INTERVAL '1:60' HOUR TO MINUTE",
      "INTERVAL '1:30.5' HOUR TO MINUTE", "INTERVAL '1:30.' HOUR TO MINUTE",
      "INTERVAL '1:30:45.1234567891' HOUR TO SECOND", "INTERVAL '30..45' MINUTE TO SECOND",
      "INTERVAL '1 02' HOUR TO MINUTE", "INTERVAL '1 02:03:04.12abc' DAY TO SECOND(2)",
      "INTERVAL '1 02:03:04.1x' DAY TO SECOND(1)", "INTERVAL '1 02:03:04.12\u0663' DAY TO SECOND(2)",
      "INTERVAL '1 02:03:04.12\uFF134' DAY TO SECOND(2)"
  })
  void invalidMultiFieldQualifiers(String expression) throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class, () -> query(expression));
    assertEquals("22007", failure.getSQLState());
    assertNotNull(failure.getCause());
  }

  /**
   * Classifies overflowing multi-field day values as range errors.
   *
   * @param expression
   *          the overflowing interval
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '99999999999999999999 02' DAY TO HOUR", "INTERVAL '9223372036854775808 00' DAY TO MINUTE"
  })
  void overflowMultiFieldQualifiers(String expression) throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class, () -> query(expression));
    assertEquals("22003", failure.getSQLState());
    assertNotNull(failure.getCause());
  }

  /**
   * Accepts a trailing period with no fractional digits in the seconds field,
   * matching the single-unit seconds parser.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void trailingPeriodSecondsFieldIsAccepted() throws Exception {
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofSeconds(45)), query("INTERVAL '45.' SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofHours(1).plusMinutes(30).plusSeconds(45)),
        query("INTERVAL '1:30:45.' HOUR TO SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMinutes(30).plusSeconds(45)),
        query("INTERVAL '30:45.' MINUTE TO SECOND"));
  }

  /**
   * Supports INTERVAL (expression) unit by evaluating the operand against the row
   * and interpreting it in the declared unit.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void expressionValuedIntervals() throws Exception {
    assertEquals(TemporalInterval.of(Period.ofDays(2), Duration.ZERO), query("INTERVAL (1+1) DAY"));
    assertEquals(TemporalInterval.of(Period.ofYears(3), Duration.ZERO), query("INTERVAL (3) YEAR"));
    assertEquals(TemporalInterval.of(Period.ofMonths(5), Duration.ZERO), query("INTERVAL (5) MONTH"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMinutes(90)), query("INTERVAL (90) MINUTE"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1500)), query("INTERVAL (1.5) SECOND"));
    assertEquals("1.5", query("INTERVAL (1.5) SECOND").toString());
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1500)), query("INTERVAL (1.5000000000) SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1500)),
        query("INTERVAL (CAST(1.5 AS DECIMAL(20,10))) SECOND"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(300)),
        query("INTERVAL (CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE)) SECOND"));
    assertNull(query("CASE WHEN 1 = 1 THEN INTERVAL (NULL) DAY END"));
    assertEquals(Timestamp.valueOf("2024-01-05 00:00:00"), query("TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (4) DAY"));
    assertEquals(Timestamp.valueOf("2024-01-05 00:00:00"),
        query("(SELECT d + INTERVAL (c + 1) DAY FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00', 3)) t(d, c))"));
    assertEquals(Timestamp.valueOf("2024-01-05 00:00:00"),
        query("(SELECT d + INTERVAL c DAY FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00', 4)) t(d, c))"));
    assertEquals(Timestamp.valueOf("2024-01-03 00:00:00"),
        query("(SELECT d + INTERVAL (1+1) DAY FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00')) t(d))"));
    assertEquals(Timestamp.valueOf("2024-01-03 00:00:00"),
        query("(SELECT TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (1+1) DAY)"));
    SQLDataException fractionalDay = assertThrows(SQLDataException.class, () -> query("INTERVAL (1.5) DAY"));
    assertEquals("22007", fractionalDay.getSQLState());
    SQLDataException fractionalHour = assertThrows(SQLDataException.class, () -> query("INTERVAL (1.5) HOUR"));
    assertEquals("22007", fractionalHour.getSQLState());
    SQLDataException fractionalMinute = assertThrows(SQLDataException.class, () -> query("INTERVAL (1.5) MINUTE"));
    assertEquals("22007", fractionalMinute.getSQLState());
    SQLSyntaxErrorException notNumeric = assertThrows(SQLSyntaxErrorException.class,
        () -> query("INTERVAL ('abc') DAY"));
    assertEquals("42000", notNumeric.getSQLState());
    SQLSyntaxErrorException booleanOperand = assertThrows(SQLSyntaxErrorException.class,
        () -> query("INTERVAL (TRUE) DAY"));
    assertEquals("42000", booleanOperand.getSQLState());
    SQLSyntaxErrorException intervalOperand = assertThrows(SQLSyntaxErrorException.class,
        () -> query("INTERVAL (INTERVAL '2' YEAR) DAY"));
    assertEquals("42000", intervalOperand.getSQLState());
    SQLSyntaxErrorException multipleOperands = assertThrows(SQLSyntaxErrorException.class,
        () -> query("INTERVAL (1, 2) DAY"));
    assertEquals("42000", multipleOperands.getSQLState());
    SQLSyntaxErrorException castOperand = assertThrows(SQLSyntaxErrorException.class,
        () -> query("INTERVAL (CAST('3' AS VARCHAR)) DAY"));
    assertEquals("42000", castOperand.getSQLState());
    SQLSyntaxErrorException predicateOperand = assertThrows(SQLSyntaxErrorException.class,
        () -> query("INTERVAL (1=1) DAY"));
    assertEquals("42000", predicateOperand.getSQLState());
    SQLDataException nearIntegerDay = assertThrows(SQLDataException.class,
        () -> query("INTERVAL (CAST(2.0000000001 AS DOUBLE)) DAY"));
    assertEquals("22007", nearIntegerDay.getSQLState());
    SQLDataException fractionalDoubleDay = assertThrows(SQLDataException.class,
        () -> query("INTERVAL (CAST(2.000000001 AS DOUBLE)) DAY"));
    assertEquals("22007", fractionalDoubleDay.getSQLState());
    assertEquals(TemporalInterval.of(Period.ofDays(2), Duration.ZERO), query("INTERVAL (CAST(2 AS DOUBLE)) DAY"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1500)),
        query("INTERVAL (CAST(1.5 AS DOUBLE)) SECOND"));
  }

  /**
   * Rejects known nonnumeric interval operands from real table columns when the
   * statement is prepared, independently of whether rows match.
   *
   * @param sql
   *          the invalid interval projection
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT INTERVAL (model) DAY FROM mtcars", "SELECT INTERVAL (model) DAY FROM mtcars WHERE 1 = 0",
      "SELECT INTERVAL (UPPER(model)) DAY FROM mtcars", "SELECT INTERVAL (UPPER(model)) DAY FROM mtcars WHERE 1 = 0",
      "SELECT INTERVAL (LOWER(model)) DAY FROM mtcars WHERE 1 = 0",
      "SELECT INTERVAL (model || 'x') DAY FROM mtcars WHERE 1 = 0",
      "SELECT INTERVAL (TRIM(model)) DAY FROM mtcars WHERE 1 = 0",
      "SELECT INTERVAL ((SELECT MAX(model) FROM mtcars)) DAY", "SELECT INTERVAL (JSON_QUERY('{\"a\":3}', '$.a')) DAY",
      "SELECT INTERVAL (JSON_VALUE('{\"a\":3}', '$.a')) DAY", "SELECT INTERVAL (JSON_OBJECT('a': 1)) DAY",
      "SELECT INTERVAL (JSON_ARRAY(1)) DAY"
  })
  void nonnumericColumnOperandsFailPreparation(String sql) throws Exception {
    Path tableDirectory = Path.of(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + tableDirectory);
        var statement = connection.createStatement()) {
      SQLSyntaxErrorException failure = assertThrows(SQLSyntaxErrorException.class, () -> statement.executeQuery(sql));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("requires a numeric operand"), sql);
    }
  }

  /**
   * Accepts character-producing expressions whose declared type is numeric, so
   * the 42000 rejection is reserved for operands known to be nonnumeric.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void numericFunctionOperandsAreAccepted() throws Exception {
    Path tableDirectory = Path.of(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + tableDirectory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT INTERVAL (LENGTH(model)) DAY FROM mtcars WHERE 1 = 0")) {
      assertFalse(result.next());
    }
  }

  /**
   * Keeps unsupported JSON function results untyped so their own feature
   * diagnostic surfaces at execution instead of a mistaken nonnumeric-operand
   * rejection at preparation time.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void unsupportedJsonOperandsKeepTheirOwnDiagnosis() throws Exception {
    SQLSyntaxErrorException failure = assertThrows(SQLSyntaxErrorException.class, () -> {
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
          var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT INTERVAL (JSON_EXISTS('{\"a\":1}', '$.a')) DAY")) {
        while (result.next()) {
          result.getObject(1);
        }
      }
    });
    assertEquals("42000", failure.getSQLState());
    assertTrue(failure.getMessage().contains("Unsupported JSON function"));
  }

  /**
   * Pins the NULL-typed metadata of untyped NULL value-table columns, which
   * matches the derived-table form instead of the inferred VARCHAR default.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void nullOnlyValuesColumnRetainsNullType() throws Exception {
    for (String sql : new String[]{
        "SELECT c FROM (VALUES (NULL)) t(c)", "SELECT c FROM (SELECT NULL AS c) t"
    }) {
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        ResultSetMetaData metadata = result.getMetaData();
        assertEquals(Types.OTHER, metadata.getColumnType(1), sql);
        assertEquals(ResultSetMetaData.columnNullable, metadata.isNullable(1), sql);
        assertTrue(result.next(), sql);
        assertNull(result.getObject(1), sql);
      }
    }
  }

  /**
   * Treats NULL-only columns as compatible with any operand type: the interval
   * evaluates to NULL instead of being rejected as nonnumeric.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void nullOnlyColumnOperandsYieldNullIntervals() throws Exception {
    for (String sql : new String[]{
        "SELECT INTERVAL (c) DAY FROM (VALUES (NULL)) t(c)", "SELECT INTERVAL (c) DAY FROM (SELECT NULL AS c) t"
    }) {
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        assertTrue(result.next(), sql);
        assertNull(result.getObject(1), sql);
        assertFalse(result.next(), sql);
      }
    }
  }

  /**
   * Evaluates interval operands against real table columns, including
   * empty-result filters.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void columnOperandsFromTableColumns() throws Exception {
    Path tableDirectory = Path.of(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + tableDirectory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT model, INTERVAL (cyl + 1) DAY FROM mtcars WHERE model = 'Datsun 710'")) {
      assertTrue(result.next());
      assertEquals("Datsun 710", result.getString(1));
      assertEquals(TemporalInterval.of(Period.ofDays(5), Duration.ZERO), result.getObject(2));
    }
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + tableDirectory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT INTERVAL (cyl + 1) DAY FROM mtcars WHERE 1 = 0")) {
      assertFalse(result.next());
    }
  }

  /**
   * Retains expression-operand fractional digits through nested boundaries.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void expressionOperandTextRetention() throws Exception {
    String projection = "SELECT INTERVAL (1.5) SECOND AS x";
    for (String sql : List.of(projection, "SELECT x FROM (" + projection + ") q",
        "WITH q AS (" + projection + ") SELECT x FROM q", "SELECT CAST(x AS VARCHAR) FROM (" + projection + ") q")) {
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        assertTrue(result.next(), sql);
        assertEquals("1.5", result.getString(1), sql);
      }
    }
  }

  /**
   * Retains implicit-precision text of expression-operand intervals through
   * arithmetic, null handling, conditional branches, and result set boundaries.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void expressionOperandPrecisionSurvivesCombinations() throws Exception {
    String[][] combinations = new String[][]{
        {
            "SELECT INTERVAL (1.5) SECOND + INTERVAL '1' SECOND", "2.5"
        }, {
            "SELECT COALESCE(INTERVAL (1.5) SECOND, INTERVAL '0' SECOND)", "1.5"
        }, {
            "SELECT CASE WHEN 1 = 1 THEN INTERVAL (1.5) SECOND ELSE INTERVAL '0' SECOND END", "1.5"
        }, {
            "SELECT x FROM (SELECT INTERVAL (1.5) SECOND x UNION ALL SELECT INTERVAL '0' SECOND) q", "1.5"
        }
    };
    for (String[] combination : combinations) {
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
          var statement = connection.createStatement();
          var result = statement.executeQuery(combination[0])) {
        assertTrue(result.next(), combination[0]);
        assertEquals(combination[1], result.getString(1), combination[0]);
      }
    }
  }

  /**
   * Checks that qualifier precision does not become part of the unit name.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void qualifiedPrecision() throws Exception {
    assertEquals(TemporalInterval.of(Period.ofDays(1), Duration.ZERO), query("INTERVAL '1' DAY(3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1500)), query("INTERVAL '1.5' SECOND(2,3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofSeconds(93784)),
        query("INTERVAL '1 02:03:04' DAY TO SECOND(3)"));
  }

  /**
   * Truncates fractional seconds to a declared seconds precision rather than
   * failing, matching the standard's interval literal and numeric-to-interval
   * conversion rules.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void declaredPrecisionTruncatesFractionalSeconds() throws Exception {
    // Literal path: the value is truncated toward zero, not rounded or rejected.
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1123)), query("INTERVAL '1.123456' SECOND(2,3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1999)), query("INTERVAL '1.9999' SECOND(2,3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(-1123)), query("INTERVAL '-1.123456' SECOND(2,3)"));
    assertEquals(
        TemporalInterval.of(Period.ZERO, Duration.ofHours(1).plusMinutes(30).plusSeconds(45).plusNanos(100_000_000)),
        query("INTERVAL '1:30:45.123' HOUR TO SECOND(1)"));
    assertEquals(
        TemporalInterval.of(Period.ZERO,
            Duration.ofHours(1).plusMinutes(30).plusSeconds(45).plusNanos(100_000_000).negated()),
        query("INTERVAL '-1:30:45.123' HOUR TO SECOND(1)"));
    assertEquals(
        TemporalInterval.of(Period.ZERO,
            Duration.ofDays(1).plusHours(2).plusMinutes(3).plusSeconds(4).plusNanos(120_000_000)),
        query("INTERVAL '1 02:03:04.123456789' DAY TO SECOND(2)"));
    // A declared precision of zero drops the whole fraction.
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofHours(1).plusMinutes(30).plusSeconds(45)),
        query("INTERVAL '1:30:45.999' HOUR TO SECOND(0)"));
    // Expression path: the numeric operand is truncated to the declared precision.
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1123)), query("INTERVAL (1.123456) SECOND(2,3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1999)), query("INTERVAL (1.9999) SECOND(2,3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1123)),
        query("INTERVAL (CAST(1.123456 AS DECIMAL(10,6))) SECOND(2,3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(-1123)),
        query("INTERVAL (CAST(-1.123456 AS DECIMAL(10,6))) SECOND(2,3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1999)),
        query("INTERVAL (CAST(1.9999 AS DOUBLE)) SECOND(2,3)"));
    // More than nine fractional digits are truncated to the declared precision.
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1123)),
        query("INTERVAL (1.12345678901) SECOND(2,3)"));
  }

  /**
   * Guards that a single-value qualifier precision sets the leading field width
   * and leaves the fractional seconds untouched, so it does not truncate.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void singleValuePrecisionDoesNotTruncateFraction() throws Exception {
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofNanos(1_123_456_000L)),
        query("INTERVAL '1.123456' SECOND(3)"));
    assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(1500)), query("INTERVAL '1.5' SECOND(2)"));
  }

  /**
   * Preserves the whole compound interval's sign and fractional seconds.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void signedFractionalCompoundIntervals() throws Exception {
    for (String qualifier : new String[]{
        "DAY TO SECOND", "DAY(3) TO SECOND(3)"
    }) {
      assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofSeconds(-93784)),
          query("INTERVAL '-1 02:03:04' " + qualifier));
      assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(93784500)),
          query("INTERVAL '1 02:03:04.5' " + qualifier));
      assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(-93784500)),
          query("INTERVAL '-1 02:03:04.5' " + qualifier));
      assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(93784500)),
          query("INTERVAL '+1 02:03:04.5' " + qualifier));
      assertEquals(TemporalInterval.of(Period.ZERO, Duration.ofMillis(-500)),
          query("INTERVAL '-0 00:00:00.5' " + qualifier));
    }
    assertEquals(Timestamp.valueOf("2023-12-31 20:56:55.5"),
        query("TIMESTAMP '2024-01-01 23:00:00' + INTERVAL '-1 02:03:04.5' DAY TO SECOND"));
  }

  /**
   * Distinguishes unsupported SQL interval features from invalid literal data.
   *
   * @param expression
   *          the unsupported interval expression
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '1' WEEK", "(SELECT INTERVAL '1' WEEK)", "DATE '2024-01-01' + INTERVAL '1' WEEK", "INTERVAL '1 week'",
      "INTERVAL '1 weeks'", "(SELECT INTERVAL '1 week')", "INTERVAL (1+1) HOUR TO MINUTE", "INTERVAL (1+1) WEEK"
  })
  void unsupportedIntervalFeatures(String expression) throws Exception {
    SQLFeatureNotSupportedException failure = assertThrows(SQLFeatureNotSupportedException.class,
        () -> query(expression));
    assertEquals("0A000", failure.getSQLState());
    assertTrue(failure.getMessage().contains("Unsupported interval"));
    assertFalse(failure.getMessage().contains("value: null"));
    assertNotNull(failure.getCause());
  }

  /**
   * Classifies known unsupported units consistently in both literal forms.
   *
   * @param unit
   *          the unsupported unit or plural alias
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "week", "weeks", "quarter", "quarters", "millisecond", "milliseconds", "microsecond", "microseconds"
  })
  void unsupportedUnitsInBothForms(String unit) throws Exception {
    for (String expression : new String[]{
        "INTERVAL '1' " + unit, "INTERVAL '1 " + unit + "'"
    }) {
      SQLFeatureNotSupportedException failure = assertThrows(SQLFeatureNotSupportedException.class,
          () -> query(expression));
      assertEquals("0A000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("Unsupported interval unit: " + unit));
      assertNotNull(failure.getCause());
    }
  }

  /**
   * Rejects malformed compound day fields as format errors rather than ranges.
   *
   * @param days
   *          the malformed day field
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "-+1", "+-1", "--1", "++1", "1e1", "1E1", "1.0", "1.5", ".5", "-1.0"
  })
  void invalidCompoundDayField(String days) throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class,
        () -> query("INTERVAL '" + days + " 02:03:04' DAY TO SECOND"));
    assertEquals("22007", failure.getSQLState());
    assertTrue(failure.getMessage().contains("Invalid DAY TO SECOND interval literal"));
  }

  /**
   * Classifies digit-only compound day overflow as a range error.
   *
   * @param days
   *          the overflowing day field
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "9223372036854775808", "-9223372036854775808", "9999999999999999999999999999999999", "9223372036854775807"
  })
  void compoundDayOverflow(String days) throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class,
        () -> query("INTERVAL '" + days + " 02:03:04' DAY TO SECOND"));
    assertEquals("22003", failure.getSQLState());
    assertNotNull(failure.getCause());
  }

  /**
   * Includes the complete parsed interval expression in operand diagnostics.
   *
   * @param expression
   *          the unsupported operand form
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL (1+1) DAY", "INTERVAL c DAY"
  })
  void expressionOperandDiagnostics(String expression) throws Exception {
    var parsed = CCJSqlParserUtil.parseExpression(expression);
    var failure = assertThrows(IllegalArgumentException.class,
        () -> DateTimeFunctions.toInterval((IntervalExpression) parsed));
    assertEquals("Unsupported interval expression operand: " + parsed, failure.getMessage());
  }

  /**
   * Verifies calendar and time arithmetic with qualified intervals.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void dateAndTimestampArithmetic() throws Exception {
    assertEquals(Date.valueOf("2024-01-01"), query("DATE '2024-01-02' + -INTERVAL '1' DAY"));
    assertEquals(Date.valueOf("2024-01-01"), query("DATE '2024-01-02' - INTERVAL '1' DAY"));
    assertEquals(Date.valueOf("2024-02-29"), query("DATE '2024-01-31' + INTERVAL '1' MONTH"));
    assertEquals(Timestamp.valueOf("2024-01-02 01:00:00"),
        query("TIMESTAMP '2024-01-01 23:00:00' + INTERVAL '2' HOUR"));
    assertEquals(Timestamp.valueOf("2024-01-01 22:59:59.5"),
        query("TIMESTAMP '2024-01-01 23:00:00' - INTERVAL '0.5' SECOND"));
  }

  /**
   * Checks that malformed text is classified at the JDBC boundary.
   *
   * @param expression
   *          the invalid interval expression
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL 'oops' DAY", "INTERVAL '' DAY", "INTERVAL '1'", "INTERVAL 'oops day'", "INTERVAL '1 lightyear'",
      "INTERVAL '1 broken' DAY TO SECOND", "DATE '2024-01-01' + INTERVAL 'oops' DAY", "(SELECT INTERVAL 'oops' DAY)",
      "CASE WHEN INTERVAL 'oops' DAY = INTERVAL '1' DAY THEN 1 ELSE 0 END"
  })
  void invalidIntervalText(String expression) throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class, () -> query(expression));
    assertEquals("22007", failure.getSQLState());
    assertNotNull(failure.getCause());
    assertTrue(failure.getMessage().contains("INTERVAL"));
  }

  /**
   * Rejects fractional fields outside SECOND as invalid literal syntax.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void fractionalNonsecondFieldsAreSyntaxErrors() throws Exception {
    for (String unit : List.of("YEAR", "MONTH", "DAY", "HOUR", "MINUTE")) {
      SQLException failure = assertThrows(SQLException.class, () -> query("INTERVAL '0.5' " + unit));
      assertEquals("42000", failure.getSQLState());
    }
  }

  /**
   * Rejects a declared fractional-seconds precision on a field other than SECOND,
   * which the standard only allows on a SECOND field.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void fractionalPrecisionOnNonsecondFieldIsSyntaxError() throws Exception {
    for (String expression : List.of("INTERVAL (1.5) DAY(2,0)", "INTERVAL (1.5) HOUR(2,0)",
        "INTERVAL (1.99) MINUTE(2,1)", "INTERVAL '1' DAY(2,3)", "INTERVAL '1 02:03' DAY TO MINUTE(3)",
        "INTERVAL '1-2' YEAR TO MONTH(3)", "INTERVAL '1:30' HOUR TO MINUTE(2)")) {
      SQLException failure = assertThrows(SQLException.class, () -> query(expression));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("only allowed on a SECOND field"), expression);
    }
  }

  /**
   * Rejects a declared fractional-seconds precision outside the supported 0 to 9
   * range as an invalid declaration, before any row is read.
   *
   * @throws Exception
   *           if opening the connection fails
   */
  @Test
  void fractionalPrecisionOutOfRangeIsSyntaxError() throws Exception {
    for (String expression : List.of("INTERVAL '1.234' SECOND(2,12)", "INTERVAL (1.234) SECOND(2,12)")) {
      SQLException failure = assertThrows(SQLException.class, () -> query(expression));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("between 0 and 9"), expression);
    }
    Path tableDirectory = Path.of(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + tableDirectory);
        var statement = connection.createStatement()) {
      SQLSyntaxErrorException failure = assertThrows(SQLSyntaxErrorException.class,
          () -> statement.executeQuery("SELECT INTERVAL (cyl) SECOND(2,12) FROM mtcars WHERE 1 = 0"));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("between 0 and 9"));
    }
  }

  /**
   * Checks that unrepresentable interval amounts retain a range SQLState.
   *
   * @param expression
   *          the out-of-range interval
   * @throws Exception
   *           if the assertion cannot execute
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '2147483648' DAY", "INTERVAL '9223372036854775807' HOUR", "INTERVAL '9223372036854775807' SECOND"
  })
  void unrepresentableIntervalAmount(String expression) throws Exception {
    SQLDataException failure = assertThrows(SQLDataException.class, () -> query(expression));
    assertEquals("22003", failure.getSQLState());
    assertNotNull(failure.getCause());
  }

  /**
   * Executes a scalar expression and reads its JDBC value.
   *
   * @param expression
   *          the SQL expression
   * @return the expression value
   * @throws Exception
   *           if execution or value access fails
   */
  private Object query(String expression) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT " + expression)) {
      assertTrue(result.next());
      Object value = result.getObject(1);
      if (expression.startsWith("INTERVAL")) {
        assertInstanceOf(TemporalInterval.class, value);
      }
      return value;
    }
  }
}
