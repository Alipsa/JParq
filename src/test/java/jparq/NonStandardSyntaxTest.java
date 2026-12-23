package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import org.junit.jupiter.api.Test;

/**
 * Verifies that JParq rejects the query syntax shapes ISO/IEC 9075-2 forbids
 * but the relaxed JSqlParser 5.4.334 grammar accepts — FROM-first query
 * specifications, doubled unary signs, and the {@code ==} comparison operator —
 * in every query scope, and that the legal neighbors of those shapes still run.
 */
class NonStandardSyntaxTest {

  /**
   * Opens the shared Parquet fixtures.
   *
   * @return a JDBC connection
   * @throws SQLException
   *           if connection setup fails
   */
  private Connection connect() throws SQLException {
    return DriverManager.getConnection("jdbc:jparq:" + Path.of("src/test/resources").toAbsolutePath());
  }

  /**
   * Asserts that preparing the query fails with SQLState 42000.
   *
   * @param sql
   *          query to prepare
   * @throws SQLException
   *           if connection setup fails
   */
  private void assertRejected(String sql) throws SQLException {
    try (Connection connection = connect()) {
      var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
      assertEquals("42000", error.getSQLState(), sql);
    }
  }

  /**
   * Counts the rows a query returns.
   *
   * @param sql
   *          query to execute
   * @return the number of result rows
   * @throws SQLException
   *           if preparation or execution fails
   */
  private int countRows(String sql) throws SQLException {
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet rows = statement.executeQuery()) {
      int count = 0;
      while (rows.next()) {
        count++;
      }
      return count;
    }
  }

  /**
   * Rejects FROM-first query specifications at the top level and as set operation
   * operands; the 7.12 &lt;query specification&gt; Format puts SELECT before the
   * select list and the table expression.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsFromFirstSelects() throws SQLException {
    for (String sql : new String[]{
        "SELECT carb except FROM mtcars", "SELECT carb union FROM mtcars", "SELECT carb minus FROM mtcars",
        "SELECT carb FROM mtcars UNION FROM mtcars", "FROM mtcars SELECT carb WHERE carb = 8",
        "FROM mtcars SELECT carb UNION ALL SELECT carb FROM mtcars",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects FROM-first query specifications in nested scopes that execution might
   * skip.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsFromFirstSelectsInNestedScopes() throws SQLException {
    for (String sql : new String[]{
        "SELECT * FROM (FROM mtcars SELECT carb) nested LIMIT 1", "WITH c AS (FROM mtcars SELECT carb) SELECT * FROM c",
        "SELECT (SELECT COUNT(*) FROM (FROM mtcars SELECT carb) nested) AS n",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects doubled unary signs; the 6.27 &lt;factor&gt; production allows at
   * most one sign per numeric value, so nested signs need parentheses.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsDoubledUnarySigns() throws SQLException {
    for (String sql : new String[]{
        "SELECT - - 1", "SELECT + + 1", "SELECT - - carb FROM mtcars", "SELECT - - - 1",
        "SELECT carb FROM mtcars WHERE carb = - -1", "SELECT carb FROM mtcars ORDER BY - -1",
        "SELECT (SELECT - -1) AS n", "WITH c AS (SELECT - -1 AS n FROM mtcars) SELECT * FROM c",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects the {@code ==} comparison operator at prepare time; the 8.2 &lt;comp
   * op&gt; production defines only the standard six comparison operators.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsDoubleEqualsOperator() throws SQLException {
    for (String sql : new String[]{
        "SELECT carb FROM mtcars WHERE carb == 8", "SELECT 1 == 1",
        "SELECT carb FROM mtcars WHERE carb == ANY (SELECT carb FROM mtcars)",
        "SELECT carb FROM mtcars PREWHERE carb == 8", "SELECT (SELECT 1 FROM mtcars WHERE carb == 8) AS n",
        "WITH c AS (SELECT carb FROM mtcars WHERE carb == 8) SELECT * FROM c",
        "SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars WHERE carb == 8",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Runs the legal neighbors of the rejected shapes: single signs, parenthesized
   * signs, a binary minus followed by a negative operand, the standard not-equals
   * operators, and the 6.35 boolean test
   * {@code <boolean primary> [ IS [ NOT ] <truth value> ]}.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void acceptsStandardSignAndComparisonForms() throws SQLException {
    assertEquals(1, countRows("SELECT -1 AS n"));
    assertEquals(1, countRows("SELECT - (-1) AS n"));
    assertEquals(1, countRows("SELECT 1 - -1 AS n"));
    assertEquals(1, countRows("SELECT 1 AS n FROM mtcars WHERE 1 != 2 LIMIT 1"));
    assertEquals(1, countRows("SELECT 1 AS n FROM mtcars WHERE 1 <> 2 LIMIT 1"));
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement("SELECT 1 = 1 IS TRUE");
        ResultSet rows = statement.executeQuery()) {
      assertTrue(rows.next());
      assertTrue(rows.getBoolean(1));
    }
  }
}