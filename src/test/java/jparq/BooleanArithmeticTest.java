package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLDataException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Verifies that arithmetic rejects BOOLEAN and other non-numeric operands with
 * classified errors instead of leaking raw parse failures (#361).
 */
class BooleanArithmeticTest {

  /**
   * Rejects boolean operands in binary arithmetic across JDBC evaluation
   * boundaries.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsBooleanArithmetic(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      for (String bool : List.of("TRUE", "FALSE", "CAST(1 AS BOOLEAN)", "(cyl > 3)")) {
        for (String operator : List.of("+", "-", "*", "/", "%")) {
          for (String number : List.of("1", "CAST(1 AS DOUBLE)")) {
            for (String expression : List.of(bool + operator + number, number + operator + bool)) {
              assertRejected(statement, expression, "BOOLEAN is not a numeric operand");
            }
          }
        }
      }
    }
  }

  /**
   * Rejects boolean arguments in numeric aggregates through the same classified
   * operand check.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsBooleanAggregates(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT SUM(cyl > 3) FROM mtcars", "SELECT AVG(cyl > 3) FROM mtcars",
          "SELECT SUM(CAST(1 AS BOOLEAN)) FROM mtcars", "SELECT AVG(CAST(0 AS BOOLEAN)) FROM mtcars",
          "SELECT SUM(cyl > 3) FROM mtcars GROUP BY gear", "SELECT AVG(cyl > 3) FROM mtcars GROUP BY carb")) {
        assertSqlRejected(statement, sql, "BOOLEAN is not a numeric operand");
      }
    }
  }

  /**
   * Rejects binary operands with their SQL type names, including through
   * prepared-statement parameters.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsBinaryOperands(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      for (String binary : List.of("X'01'", "CAST('a' AS VARBINARY)")) {
        for (String expression : List.of(binary + " + 1", "1 - " + binary, binary + " * 2")) {
          assertRejected(statement, expression, "VARBINARY is not a numeric operand");
        }
      }
      for (String sql : List.of("SELECT SUM(X'01') FROM mtcars", "SELECT AVG(CAST('a' AS VARBINARY)) FROM mtcars")) {
        assertSqlRejected(statement, sql, "VARBINARY is not a numeric operand");
      }
      var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
        try (var prepared = connection.prepareStatement("SELECT ? + 1")) {
          prepared.setBytes(1, new byte[]{
              1
          });
          try (var result = prepared.executeQuery()) {
            assertTrue(result.next());
            result.getObject(1);
          }
        }
      });
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("VARBINARY is not a numeric operand"), failure::getMessage);
    }
  }

  /**
   * Reports SUM and AVG over INTERVAL values, including temporal differences, as
   * an unsupported feature rather than a syntax error, because the SQL standard
   * admits interval sums and averages and their implementation is tracked
   * separately (#365).
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void reportsIntervalAggregatesAsUnsupported(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      for (String sql : List.of("SELECT SUM(INTERVAL '1' DAY) FROM mtcars", "SELECT AVG(INTERVAL '1' DAY) FROM mtcars",
          "SELECT SUM(cyl) + SUM(INTERVAL '1' DAY) FROM mtcars",
          "SELECT SUM(TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00') FROM mtcars")) {
        var failure = assertThrows(SQLFeatureNotSupportedException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            assertTrue(result.next(), sql);
            result.getObject(1);
          }
        }, sql);
        assertEquals("0A000", failure.getSQLState(), sql);
        assertTrue(failure.getMessage().contains("INTERVAL"), failure::getMessage);
      }
    }
  }

  /**
   * Names temporal aggregate operands by their SQL types instead of OTHER,
   * including the offset representations of CURRENT_TIMESTAMP and CURRENT_TIME,
   * which are named with their time zone (#664 review).
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void namesTemporalAggregateOperands(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      assertSqlRejected(statement, "SELECT SUM(CURRENT_TIMESTAMP) FROM mtcars",
          "TIMESTAMP WITH TIME ZONE is not a numeric operand");
      assertSqlRejected(statement, "SELECT AVG(CURRENT_TIMESTAMP) FROM mtcars",
          "TIMESTAMP WITH TIME ZONE is not a numeric operand");
      assertSqlRejected(statement, "SELECT SUM(CURRENT_TIME) FROM mtcars",
          "TIME WITH TIME ZONE is not a numeric operand");
      assertSqlRejected(statement, "SELECT AVG(CURRENT_TIME) FROM mtcars",
          "TIME WITH TIME ZONE is not a numeric operand");
      assertSqlRejected(statement, "SELECT SUM(LOCALTIMESTAMP) FROM mtcars", "TIMESTAMP is not a numeric operand");
    }
  }

  /**
   * Keeps CAST coercion and numeric-text aggregation working, with invalid text
   * in aggregates classified like arithmetic text.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void keepsValidConversions(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT CAST(TRUE AS INTEGER), CAST(FALSE AS INTEGER)")) {
        assertTrue(result.next());
        assertEquals(1, result.getInt(1));
        assertEquals(0, result.getInt(2));
      }
      try (var result = statement
          .executeQuery("SELECT SUM(CAST(cyl AS VARCHAR)), AVG(CAST(cyl AS VARCHAR)) FROM mtcars")) {
        assertTrue(result.next());
        assertEquals(0, new BigDecimal("198.0").compareTo(result.getBigDecimal(1)));
        assertEquals(0, new BigDecimal("6.1875").compareTo(result.getBigDecimal(2)));
      }
      try (var result = statement
          .executeQuery("SELECT SUM(CAST('5' AS VARCHAR)), SUM(CAST(' 5 ' AS VARCHAR)) FROM mtcars")) {
        assertTrue(result.next());
        assertEquals(0, result.getBigDecimal(1).compareTo(result.getBigDecimal(2)));
      }
      var failure = assertThrows(SQLDataException.class, () -> {
        try (var result = statement.executeQuery("SELECT SUM(model) FROM mtcars")) {
          assertTrue(result.next());
          result.getObject(1);
        }
      });
      assertEquals("22018", failure.getSQLState());
    }
  }

  /**
   * Checks direct, materialized, and predicate evaluation of one rejected
   * expression.
   *
   * @param statement
   *          the JDBC statement
   * @param expression
   *          arithmetic with a non-numeric operand
   * @param diagnostic
   *          expected error detail
   */
  private void assertRejected(Statement statement, String expression, String diagnostic) {
    String body = "SELECT " + expression + " AS x FROM mtcars LIMIT 1";
    for (String sql : List.of(body, "SELECT x FROM (" + body + ") d", "WITH c AS (" + body + ") SELECT x FROM c",
        "SELECT cyl FROM mtcars WHERE " + expression + " > 0 LIMIT 1",
        "SELECT cyl FROM mtcars WHERE cyl > " + expression + " LIMIT 1")) {
      assertSqlRejected(statement, sql, diagnostic);
    }
    if (!expression.contains("cyl")) {
      assertSqlRejected(statement, "SELECT " + expression, diagnostic);
    }
  }

  /**
   * Asserts one classified rejection with SQLState 42000 and no leaked parse
   * error in the cause chain.
   *
   * @param statement
   *          the JDBC statement
   * @param sql
   *          the rejected query
   * @param diagnostic
   *          expected error detail
   */
  private void assertSqlRejected(Statement statement, String sql, String diagnostic) {
    var failure = assertThrows(SQLSyntaxErrorException.class, () -> {
      try (var result = statement.executeQuery(sql)) {
        assertTrue(result.next(), sql);
        result.getObject(1);
      }
    }, sql);
    assertEquals("42000", failure.getSQLState(), sql);
    assertTrue(failure.getMessage().contains(diagnostic), failure::getMessage);
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      assertFalse(cause instanceof NumberFormatException, sql + ": " + cause);
    }
  }

  /**
   * Opens a connection to the fixture with the given pushdown settings.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @return a new JDBC connection
   * @throws Exception
   *           if fixture lookup or connection setup fails
   */
  private Connection openConnection(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    Path directory = Path.of(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    return DriverManager.getConnection("jdbc:jparq:" + directory + "?predicatePushdown=" + predicatePushdown
        + "&projectionPushdown=" + projectionPushdown);
  }
}