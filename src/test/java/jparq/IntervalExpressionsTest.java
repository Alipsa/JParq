package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.helper.TemporalInterval;

/** JDBC regressions for interval families, numeric scaling, and CAST (#367). */
class IntervalExpressionsTest {
  @TempDir
  Path directory;

  /**
   * Rejects incompatible declared families even when rows or values are absent.
   *
   * @param expression
   *          the incompatible interval expression
   * @throws Exception
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "INTERVAL '1' MONTH > INTERVAL '30' DAY", "INTERVAL '1' MONTH = INTERVAL '30' DAY",
      "INTERVAL '0' MONTH = INTERVAL '0' DAY", "INTERVAL '1' MONTH + INTERVAL '1' DAY",
      "INTERVAL '1' DAY - INTERVAL '1' YEAR", "INTERVAL '1' MONTH IN (INTERVAL '30' DAY)",
      "INTERVAL '1' MONTH BETWEEN INTERVAL '1' DAY AND INTERVAL '2' DAY",
      "INTERVAL '1' MONTH IS DISTINCT FROM INTERVAL '30' DAY", "NULLIF(INTERVAL '1' YEAR, INTERVAL '365' DAY)",
      "CASE INTERVAL '1' YEAR WHEN INTERVAL '365' DAY THEN 1 ELSE 0 END",
      "CAST(NULL AS INTERVAL MONTH) = CAST(NULL AS INTERVAL DAY)",
      "CAST(NULL AS INTERVAL MONTH) + CAST(NULL AS INTERVAL DAY)", "INTERVAL '1' MONTH = ANY (SELECT INTERVAL '30' DAY)"
  })
  void incompatibleFamilies(String expression) throws Exception {
    assertState("42", expression);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      SQLException failure = assertThrows(SQLException.class,
          () -> connection.prepareStatement("SELECT " + expression + " WHERE 1 = 0"));
      assertTrue(failure.getSQLState().startsWith("42"), failure.toString());
    }
  }

  /**
   * Scales signed, fractional, and compound intervals within their declared
   * fields.
   *
   * @param expression
   *          arithmetic expression
   * @param expected
   *          exact SQL character representation
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "INTERVAL '1' DAY * 2 | 2", "2 * INTERVAL '1' DAY | 2", "INTERVAL '5' DAY / 2 | 2", "INTERVAL '-5' DAY / 2 | -2",
      "INTERVAL '5' DAY / -2 | -2", "INTERVAL '3' HOUR * 1.5 | 4", "INTERVAL '1-06' YEAR TO MONTH * 0.5 | 0-09",
      "INTERVAL '3' YEAR / 2 | 1", "INTERVAL '1 12:00:00' DAY TO SECOND * 2 | 3 00:00:00",
      "INTERVAL '1.234' SECOND * 0.5 | 0.617", "INTERVAL '1.000' SECOND / 3 | 0.333",
      "INTERVAL '-1.000' SECOND / 3 | -0.333", "INTERVAL '0' MONTH * -1 | 0", "INTERVAL '10' MINUTE / 0.5 | 20",
      "(INTERVAL '1' DAY * 2) + INTERVAL '3' HOUR | 2 03", "(INTERVAL '1' DAY * 2) = INTERVAL '48' HOUR | true",
      "INTERVAL '1' YEAR = INTERVAL '12' MONTH | true",
      "(DATE '2024-01-02' - DATE '2024-01-01') * INTERVAL '2' DAY | 2",
      "INTERVAL '1' DAY - INTERVAL '12' HOUR > INTERVAL '11' HOUR | true"
  })
  void scalingAndSameFamilyOperations(String expression, String expected) throws Exception {
    assertEquals(expected, queryText(expression));
  }

  /**
   * Parses all standard qualifier forms into interval objects and preserves text.
   *
   * @param qualifier
   *          target interval qualifier
   * @param literal
   *          character input and expected output
   * @throws Exception
   *           if query execution fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "YEAR | 2", "MONTH | -14", "DAY | 1", "DAY(3) | 100", "HOUR | 25", "MINUTE | 90", "SECOND(2,3) | -1.250",
      "YEAR TO MONTH | 1-02", "DAY TO HOUR | 1 02", "DAY TO MINUTE | 1 02:03", "DAY TO SECOND(3) | 1 02:03:04.500",
      "HOUR TO MINUTE | 25:30", "HOUR TO SECOND(2) | 25:30:45.50", "MINUTE TO SECOND(0) | 90:45"
  })
  void characterCast(String qualifier, String literal) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CAST('" + literal + "' AS INTERVAL " + qualifier + ")")) {
      assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
      assertTrue(result.next());
      assertInstanceOf(TemporalInterval.class, result.getObject(1));
      assertEquals(literal, result.getString(1));
    }
  }

  /**
   * Covers invalid formats, overflow, zero divisors, and unsupported operand
   * types.
   *
   * @param state
   *          expected SQLState class
   * @param expression
   *          invalid expression
   * @throws Exception
   *           if connection setup fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "22 | CAST('oops' AS INTERVAL DAY)", "22 | CAST('1e1' AS INTERVAL DAY)", "22 | CAST('1e1' AS INTERVAL SECOND)",
      "22 | CAST('1.0' AS INTERVAL HOUR)", "22 | CAST('''1''' AS INTERVAL DAY)",
      "22 | CAST('1-12' AS INTERVAL YEAR TO MONTH)", "22 | CAST('1.5' AS INTERVAL DAY)",
      "22 | CAST('1 24:00:00' AS INTERVAL DAY TO SECOND)", "22 | CAST('100' AS INTERVAL DAY)",
      "22 | CAST('9999999999999999999999' AS INTERVAL YEAR)", "22012 | INTERVAL '1' DAY / 0",
      "22012 | INTERVAL '1' MONTH / 0.0", "22003 | INTERVAL '1' DAY * 999999999999999999999999999999",
      "42 | INTERVAL '1' DAY * INTERVAL '1' DAY", "42 | 2 / INTERVAL '1' DAY",
      "42 | INTERVAL '1' DAY / INTERVAL '1' HOUR", "42 | INTERVAL '1' DAY * '2'", "42 | INTERVAL '1' DAY % 2",
      "42 | CAST(INTERVAL '1' YEAR AS INTERVAL DAY)", "42 | CAST(NULL AS INTERVAL DAY(2,3))",
      "42 | CAST(NULL AS INTERVAL SECOND(2,12))"
  })
  void invalidExpressions(String state, String expression) throws Exception {
    assertState(state, expression);
  }

  /**
   * Keeps interval types through NULL, prepared operands, CTEs, and empty
   * results.
   *
   * @throws Exception
   *           if query execution fails
   */
  @Test
  void preparedAndMaterializedIntervals() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var prepared = connection.prepareStatement("SELECT CAST(? AS INTERVAL DAY TO SECOND(3)) * ?")) {
      prepared.setString(1, "1 00:00:00.500");
      prepared.setBigDecimal(2, new java.math.BigDecimal("2"));
      try (var result = prepared.executeQuery()) {
        assertTrue(result.next());
        assertInstanceOf(TemporalInterval.class, result.getObject(1));
        assertEquals("2 00:00:01.000", result.getString(1));
      }
      prepared.setNull(1, Types.VARCHAR);
      try (var result = prepared.executeQuery()) {
        assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertNull(result.getObject(1));
      }
    }
    assertEquals("2 00:00:00.000000",
        queryText("(SELECT x * 2 FROM (SELECT CAST('1 00:00:00' AS INTERVAL DAY TO SECOND) AS x) t)"));
    assertEquals("1.234", queryText("CAST('1.234567' AS INTERVAL SECOND(2,3))"));
    assertEquals("1.234567", queryText("CAST('1.2345678901' AS INTERVAL SECOND)"));
    assertEquals("2", queryText("(SELECT x FROM UNNEST(ARRAY[CAST('1' AS INTERVAL DAY) * 2]) AS u(x))"));
    assertEquals("2", queryText("CAST(INTERVAL '49' HOUR AS INTERVAL DAY)"));
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("WITH t AS (SELECT CAST(NULL AS INTERVAL DAY) AS x) " + "SELECT x * 2 FROM t WHERE 1 = 0")) {
      assertEquals(Types.OTHER, result.getMetaData().getColumnType(1));
      assertFalse(result.next());
    }
  }

  /**
   * Executes a scalar expression and reads its JDBC text value.
   *
   * @param expression
   *          SQL expression
   * @return the result's text
   * @throws Exception
   *           if execution fails
   */
  private String queryText(String expression) throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT " + expression)) {
      assertTrue(result.next());
      return result.getString(1);
    }
  }

  /**
   * Checks errors across execution, iteration, and deferred value access.
   *
   * @param state
   *          SQLState or its class prefix
   * @param expression
   *          SQL expression
   * @throws Exception
   *           if setup fails
   */
  private void assertState(String state, String expression) throws Exception {
    SQLException failure = assertThrows(SQLException.class, () -> queryText(expression));
    assertTrue(failure.getSQLState() != null && failure.getSQLState().startsWith(state), expression + ": " + failure);
  }
}
