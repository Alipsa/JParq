package jparq.aggregate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLSyntaxErrorException;
import java.sql.Types;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Verifies DISTINCT aggregate operands and independent group state (#366). */
class DistinctAggregateTest {
  private static String jdbcUrl;

  /**
   * Locates the fixture database.
   *
   * @throws Exception
   *           if the fixture cannot be located
   */
  @BeforeAll
  static void locateFixtures() throws Exception {
    jdbcUrl = "jdbc:jparq:" + Path.of(DistinctAggregateTest.class.getResource("/mtcars.parquet").toURI()).getParent();
  }

  /**
   * Supports all ordinary aggregates while keeping ALL and DISTINCT independent.
   *
   * @param predicatePushdown
   *          predicate pushdown setting
   * @param projectionPushdown
   *          projection pushdown setting
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void aggregatesDistinctValues(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    String sql = "SELECT COUNT(DISTINCT x), COUNT(x), COUNT(ALL x), SUM(DISTINCT x), SUM(x), "
        + "AVG(DISTINCT x), MIN(DISTINCT x), MAX(DISTINCT x), STRING_AGG(DISTINCT CAST(x AS VARCHAR), ',') "
        + "FROM (VALUES (1), (1), (3), (NULL)) AS t(x)";
    try (
        var connection = DriverManager.getConnection(
            jdbcUrl + "?predicatePushdown=" + predicatePushdown + "&projectionPushdown=" + projectionPushdown);
        var statement = connection.prepareStatement(sql);
        var result = statement.executeQuery()) {
      assertTrue(result.next());
      assertEquals(2, result.getLong(1));
      assertEquals(3, result.getLong(2));
      assertEquals(3, result.getLong(3));
      assertEquals(4, result.getLong(4));
      assertEquals(5, result.getLong(5));
      assertEquals(2.0, result.getDouble(6));
      assertEquals(1, result.getInt(7));
      assertEquals(3, result.getInt(8));
      assertEquals("1,3", result.getString(9));
      assertEquals(Types.BIGINT, result.getMetaData().getColumnType(1));
      assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(6));
      assertFalse(result.next());
    }
  }

  /**
   * Distinguishes SELECT, HAVING, and hidden ORDER BY aggregate slots.
   *
   * @param sql
   *          grouped query returning the same two counts
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT g, COUNT(x) FROM (VALUES (1,1), (1,1), (2,1), (2,2), (2,2)) t(g,x) "
          + "GROUP BY g HAVING COUNT(DISTINCT x) >= 1 ORDER BY COUNT(DISTINCT x) DESC",
      "SELECT g, COUNT(x) FROM (VALUES (1,1), (1,1), (2,1), (2,2), (2,2)) t(g,x) "
          + "GROUP BY g HAVING COUNT(x) > COUNT(DISTINCT x) ORDER BY COUNT(DISTINCT x) DESC"
  })
  void separatesAggregateSlots(String sql) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(2, result.getInt(1));
      assertEquals(3, result.getInt(2));
      assertTrue(result.next());
      assertEquals(1, result.getInt(1));
      assertEquals(2, result.getInt(2));
      assertFalse(result.next());
    }
  }

  /**
   * Applies duplicate elimination to evaluated expressions within each grouping
   * set.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void keepsDistinctStatePerGroupingSet() throws Exception {
    String sql = "SELECT g, COUNT(DISTINCT ABS(x)), SUM(DISTINCT ABS(x)) "
        + "FROM (VALUES (1,-1), (1,1), (2,1), (2,3)) t(g,x) "
        + "GROUP BY GROUPING SETS ((g), ()) ORDER BY GROUPING(g), g";
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      for (int[] expected : new int[][]{
          {
              1, 1, 1
          }, {
              2, 2, 4
          }, {
              0, 2, 4
          }
      }) {
        assertTrue(result.next());
        assertEquals(expected[0], result.getInt(1));
        assertEquals(expected[1], result.getLong(2));
        assertEquals(expected[2], result.getLong(3));
      }
      assertFalse(result.next());
    }
  }

  /**
   * Keeps empty and all-NULL aggregate behavior.
   *
   * @param predicate
   *          predicate producing empty or all-NULL input
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "1 = 0", "x IS NULL"
  })
  void handlesEmptyAndNullInput(String predicate) throws Exception {
    String sql = "SELECT COUNT(DISTINCT x), SUM(DISTINCT x), AVG(DISTINCT x), MIN(DISTINCT x), "
        + "MAX(DISTINCT x), STRING_AGG(DISTINCT CAST(x AS VARCHAR), ',') "
        + "FROM (VALUES (1), (NULL), (NULL)) t(x) WHERE " + predicate;
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(0, result.getLong(1));
      for (int i = 2; i <= 6; i++) {
        assertNull(result.getObject(i));
      }
      assertFalse(result.next());
    }
  }

  /**
   * Reuses content equality for binary, decimal, and structured operands.
   *
   * @param expression
   *          operand whose repeated values must compare equal
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "CAST(x AS DECIMAL(10,2))", "ARRAY[x, x]", "CAST('a' AS VARBINARY)", "CASE WHEN x = 1 THEN 1 ELSE 1.0 END"
  })
  void comparesOperandContents(String expression) throws Exception {
    String sql = "SELECT COUNT(DISTINCT " + expression + ") FROM (VALUES (1), (1)) t(x)";
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(1, result.getLong(1));
      assertFalse(result.next());
    }
  }

  /**
   * Preserves DISTINCT through nested query planning and grouped scalar
   * expressions.
   *
   * @param sql
   *          query returning the unique cylinder count
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT COUNT(DISTINCT cyl) + COUNT(cyl) - COUNT(cyl) FROM mtcars HAVING COUNT(cyl) > COUNT(DISTINCT cyl)",
      "WITH c AS (SELECT COUNT(DISTINCT cyl) AS n FROM mtcars) SELECT n FROM c",
      "SELECT (SELECT COUNT(DISTINCT cyl) FROM mtcars)",
      "SELECT n FROM (SELECT COUNT(DISTINCT cyl) AS n FROM mtcars) t",
      "SELECT COUNT(DISTINCT cyl) FROM mtcars HAVING COUNT(DISTINCT cyl) = 3 AND COUNT(cyl) = 32"
  })
  void supportsNestedQueries(String sql) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(3, result.getLong(1));
      assertFalse(result.next());
    }
  }

  /**
   * Uses interval equality while retaining interval aggregate results.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void aggregatesDistinctIntervals() throws Exception {
    String sql = "SELECT COUNT(DISTINCT v), EXTRACT(DAY FROM SUM(DISTINCT v)), EXTRACT(DAY FROM AVG(DISTINCT v)) "
        + "FROM (VALUES (INTERVAL '1' DAY), (INTERVAL '1' DAY), (INTERVAL '3' DAY)) t(v)";
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(2, result.getLong(1));
      assertEquals(4, result.getLong(2));
      assertEquals(2, result.getLong(3));
      assertFalse(result.next());
    }
  }

  /**
   * Rejects DISTINCT * with an actionable syntax error during preparation.
   *
   * @param sql
   *          query with an invalid DISTINCT star argument
   * @throws Exception
   *           if the connection cannot be opened
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT COUNT(DISTINCT *) FROM mtcars", "SELECT COUNT(DISTINCT t.*) FROM mtcars t"
  })
  void rejectsDistinctStar(String sql) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl)) {
      var failure = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("DISTINCT"));
    }
  }

  /**
   * Rejects aggregate syntax that would otherwise be silently ignored or fail
   * late.
   *
   * @param sql
   *          query containing an unsupported modifier or star argument
   * @param function
   *          function that must be named in the error message
   * @throws Exception
   *           if JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT STRING_AGG(DISTINCT CAST(cyl AS VARCHAR), ',' ORDER BY cyl DESC) FROM mtcars|STRING_AGG",
      "SELECT STRING_AGG(DISTINCT CAST(cyl AS VARCHAR), ',' ORDER BY mpg) FROM mtcars|STRING_AGG",
      "SELECT STRING_AGG(CAST(cyl AS VARCHAR), ',' ORDER BY cyl DESC) FROM mtcars|STRING_AGG",
      "SELECT SUM(DISTINCT *) FROM mtcars|SUM", "SELECT SUM(*) FROM mtcars|SUM",
      "SELECT AVG(DISTINCT *) FROM mtcars|AVG", "SELECT MIN(DISTINCT t.*) FROM mtcars t|MIN",
      "SELECT MAX(*) FROM mtcars|MAX", "SELECT STRING_AGG(DISTINCT *, ',') FROM mtcars|STRING_AGG",
      "SELECT COUNT(UNIQUE cyl) FROM mtcars|COUNT", "SELECT SUM(UNIQUE cyl) FROM mtcars|SUM",
      "SELECT cyl FROM mtcars GROUP BY cyl HAVING COUNT(UNIQUE mpg) > 0|COUNT"
  })
  void rejectsUnsupportedAggregateSyntax(String sql, String function) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      var failure = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains(function));
      var executionFailure = assertThrows(SQLSyntaxErrorException.class, () -> statement.executeQuery(sql));
      assertEquals("42000", executionFailure.getSQLState());
    }
  }

  /**
   * Counts unique Parquet string values as well as numeric values.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void countsDistinctPhysicalStrings() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT COUNT(DISTINCT model) FROM mtcars")) {
      assertTrue(result.next());
      assertEquals(32, result.getLong(1));
      assertFalse(result.next());
    }
  }

  /**
   * Rejects non-character literals and separator expressions, including
   * constants.
   *
   * @param sql
   *          aggregate with an invalid separator literal or expression
   * @throws Exception
   *           if JDBC setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT STRING_AGG(DISTINCT x, sep) FROM (VALUES ('a',';'), ('a','/'), ('b','|')) t(x,sep)",
      "SELECT STRING_AGG(x, sep) FROM (VALUES ('a',';'), ('b','|')) t(x,sep)",
      "SELECT STRING_AGG(DISTINCT x, sep) FROM (VALUES ('a',';'), ('a','/')) t(x,sep) WHERE 1 = 0",
      "SELECT STRING_AGG(DISTINCT CAST(cyl AS VARCHAR), CAST(gear AS VARCHAR)) FROM mtcars",
      "SELECT STRING_AGG(model, CHR(10)) FROM mtcars", "SELECT STRING_AGG(model, CAST(', ' AS VARCHAR)) FROM mtcars",
      "SELECT STRING_AGG(model, ', ' || '') FROM mtcars", "SELECT STRING_AGG(model, -1) FROM mtcars",
      "SELECT STRING_AGG(model, 1) FROM mtcars", "SELECT STRING_AGG(model, DATE '2020-01-01') FROM mtcars",
      "SELECT STRING_AGG(model, X'2C') FROM mtcars"
  })
  void rejectsInvalidSeparators(String sql) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      var failure = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("STRING_AGG"));
      assertTrue(failure.getMessage().contains("character string literal"));
      var executionFailure = assertThrows(SQLSyntaxErrorException.class, () -> statement.executeQuery(sql));
      assertEquals("42000", executionFailure.getSQLState());
    }
  }

  /**
   * Keeps literal NULL and empty separators and parameterized separator reuse.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void supportsCharacterAndNullSeparators() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      for (String separator : new String[]{
          "NULL", "''", "('')"
      }) {
        try (var result = statement
            .executeQuery("SELECT STRING_AGG(DISTINCT x, " + separator + ") FROM (VALUES ('a'), ('a'), ('b')) t(x)")) {
          assertTrue(result.next());
          assertEquals("ab", result.getString(1));
          assertFalse(result.next());
        }
      }
      try (var prepared = connection
          .prepareStatement("SELECT STRING_AGG(DISTINCT x, ?) FROM (VALUES ('a'), ('a'), ('b')) t(x)")) {
        for (String separator : new String[]{
            ",", "|", null
        }) {
          prepared.setString(1, separator);
          try (var result = prepared.executeQuery()) {
            assertTrue(result.next());
            assertEquals("a" + (separator == null ? "" : separator) + "b", result.getString(1));
            assertFalse(result.next());
          }
        }
      }
    }
  }

  /**
   * Applies the character-only rule after a numeric parameter has been bound.
   *
   * @throws Exception
   *           if JDBC setup fails
   */
  @Test
  void rejectsNoncharacterSeparatorParameter() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var prepared = connection.prepareStatement("SELECT STRING_AGG(model, ?) FROM mtcars")) {
      for (Number separator : new Number[]{
          1, new BigDecimal("1.5")
      }) {
        prepared.setObject(1, separator);
        var failure = assertThrows(SQLSyntaxErrorException.class, prepared::executeQuery);
        assertEquals("42000", failure.getSQLState());
        assertTrue(failure.getMessage().contains("parameter bound to a character string or NULL"));
      }
    }
  }

  /**
   * Rejects invalid window stars before execution, naming the aggregate.
   *
   * @param function
   *          window aggregate function
   * @param argument
   *          plain or qualified star argument
   * @throws Exception
   *           if JDBC setup fails
   */
  @ParameterizedTest
  @CsvSource({
      "SUM,*", "AVG,*", "MIN,t.*", "MAX,t.*"
  })
  void rejectsWindowStarArguments(String function, String argument) throws Exception {
    String sql = "SELECT " + function + "(" + argument + ") OVER () FROM (VALUES (1), (2)) t(x)";
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      var failure = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains(function));
      assertTrue(failure.getMessage().contains("sole argument of COUNT"));
      var executionFailure = assertThrows(SQLSyntaxErrorException.class, () -> statement.executeQuery(sql));
      assertEquals("42000", executionFailure.getSQLState());
    }
  }

  /**
   * Explains why a star cannot follow another operand even for COUNT itself.
   *
   * @throws Exception
   *           if JDBC setup fails
   */
  @Test
  void explainsCountWithMultipleStarArguments() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl)) {
      var failure = assertThrows(SQLSyntaxErrorException.class,
          () -> connection.prepareStatement("SELECT COUNT(x, *) FROM (VALUES (1)) t(x)"));
      assertEquals("42000", failure.getSQLState());
      assertTrue(failure.getMessage().contains("sole argument of COUNT"));
    }
  }

  /**
   * COUNT(ALL expression) in windows excludes NULLs, while COUNT(*) includes
   * them.
   *
   * @param window
   *          window partition or frame specification
   * @throws Exception
   *           if JDBC execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "", "PARTITION BY g", "ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
  })
  void windowCountAllExcludesNulls(String window) throws Exception {
    String sql = "SELECT COUNT(ALL x) OVER (" + window + "), COUNT(x) OVER (" + window + "), COUNT(*) OVER (" + window
        + ") FROM (VALUES (1,1,1), (2,1,NULL)) t(id,g,x)";
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.prepareStatement(sql);
        var result = statement.executeQuery()) {
      for (int i = 0; i < 2; i++) {
        assertTrue(result.next());
        assertEquals(1, result.getLong(1));
        assertEquals(1, result.getLong(2));
        assertEquals(2, result.getLong(3));
      }
      assertFalse(result.next());
    }
  }

  /**
   * Runs the reported physical-table query, including repeated prepared
   * execution.
   *
   * @throws Exception
   *           if JDBC execution fails
   */
  @Test
  void countsDistinctPhysicalColumn() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl);
        var statement = connection.prepareStatement("SELECT COUNT(DISTINCT cyl) FROM mtcars WHERE hp > ?")) {
      for (int threshold : new int[]{
          0, 1000, 0
      }) {
        statement.setInt(1, threshold);
        try (var result = statement.executeQuery()) {
          assertTrue(result.next());
          assertEquals(threshold == 0 ? 3 : 0, result.getLong(1));
          assertFalse(result.next());
        }
      }
    }
  }
}
