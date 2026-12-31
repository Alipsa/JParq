package jparq.cte;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Guards recursive CTE alignment to anchor schemas, declared types, and values.
 */
class RecursiveCteConversionTest {
  @TempDir
  Path directory;

  /**
   * Supplies table-free and FROM-backed anchors for both recursive UNION modes.
   *
   * @return anchors, recursive increments, and expected conversion errors
   */
  static Stream<Arguments> lossyRecursions() {
    List<Arguments> cases = new ArrayList<>();
    for (String union : List.of("UNION", "UNION ALL")) {
      for (String source : List.of("", " FROM (VALUES (1)) e(id) WHERE id = 1")) {
        for (String anchor : List.of("1", "CAST(1 AS INTEGER)")) {
          cases.add(Arguments.of(anchor + source, union, "0.5", "3", "without loss"));
        }
        cases.add(Arguments.of("0.5" + source, union, "1", "30", "exceeds decimal precision"));
        cases.add(Arguments.of("1.5" + source, union, "0.25", "2.5", "without rounding"));
        cases.add(Arguments.of("CAST(2147483647 AS INTEGER)" + source, union, "1", "2147483648", "without loss"));
        cases.add(Arguments.of("9223372036854775807" + source, union, "1", "9223372036854775808", "without loss"));
      }
    }
    return cases.stream();
  }

  /**
   * Fails promptly if a recursive value cannot fit its anchor's numeric type.
   *
   * @param anchor
   *          the anchor SELECT projection and optional FROM clause
   * @param union
   *          the recursive set operator
   * @param increment
   *          the recursive numeric increment
   * @param bound
   *          the exclusive recursion bound
   * @param message
   *          the expected reason for rejecting the conversion
   * @throws SQLException
   *           if the connection or statement cannot be opened
   */
  @ParameterizedTest
  @MethodSource("lossyRecursions")
  void lossyRecursionFailsInsteadOfHangingOrChangingValues(String anchor, String union, String increment, String bound,
      String message) throws SQLException {
    String sql = "WITH RECURSIVE r(n) AS (SELECT " + anchor + " " + union + " SELECT n + " + increment
        + " FROM r WHERE n < " + bound + ") SELECT n FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      try {
        SQLException failure = assertTimeoutPreemptively(Duration.ofSeconds(5),
            () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
        Throwable cause = failure;
        while (cause != null) {
          if (cause instanceof SQLException sqlException && "22003".equals(sqlException.getSQLState())) {
            assertTrue(cause.getMessage().contains(message) || anchor.startsWith("9223372036854775807")
                && cause.getMessage().contains("BIGINT arithmetic overflow"), cause.getMessage());
            return;
          }
          cause = cause.getCause();
        }
        fail("Expected numeric conversion failure with SQLState 22003: " + failure);
      } finally {
        statement.cancel();
      }
    }
  }

  /**
   * Keeps representable decimal steps exact even when their trailing scale
   * differs.
   *
   * @param union
   *          the recursive set operator
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNION", "UNION ALL"
  })
  void exactDecimalStepsRemainSupported(String union) throws SQLException {
    String sql = "WITH RECURSIVE r(n) AS (SELECT 1.5 " + union
        + " SELECT n + 0.50 FROM r WHERE n < 2.5) SELECT n FROM r ORDER BY n";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      List<Double> values = new ArrayList<>();
      while (result.next()) {
        values.add(result.getDouble(1));
      }
      assertEquals(List.of(1.5, 2.0, 2.5), values);
    }
  }

  /**
   * A recursive CTE without a column list aligns branches by position rather than
   * by the expression labels of the recursive term (#391).
   *
   * @param union
   *          the recursive set operator
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNION", "UNION ALL"
  })
  void withoutColumnListReturnsSeries(String union) throws SQLException {
    String sql = "WITH RECURSIVE r AS (SELECT 1 AS x " + union + " SELECT x + 1 FROM r WHERE x < 3) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertEquals(Types.INTEGER, result.getMetaData().getColumnType(1));
      assertEquals("x", result.getMetaData().getColumnLabel(1));
      assertEquals(List.of(1, 2, 3), integers(result));

      try (var named = statement.executeQuery("WITH RECURSIVE r AS (SELECT 1 AS x " + union
          + " SELECT x + 1 FROM r WHERE x < 3) SELECT x FROM r WHERE x >= 2 ORDER BY x")) {
        assertEquals(List.of(2, 3), integers(named));
      }
    }
  }

  /**
   * A recursive term cast to BIGINT still produces the anchor's INTEGER declared
   * type when no column list is given: the column is recursively referred to, so
   * the GR 3 b cast target is the anchor type (ISO/IEC 9075-2 7.13 SR 21 b iv 3
   * B).
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void withoutColumnListKeepsAnchorTypeOverWiderRecursiveType() throws SQLException {
    String sql = "WITH RECURSIVE r AS (SELECT 1 AS x UNION ALL SELECT CAST(x + 1 AS BIGINT) FROM r WHERE x < 3)"
        + " SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertEquals(Types.INTEGER, result.getMetaData().getColumnType(1));
      assertEquals(List.of(1, 2, 3), integers(result));
    }
  }

  /**
   * Multiple columns with unrelated labels in the anchor and recursive term align
   * by ordinal position and keep the anchor labels.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void withoutColumnListAlignsMultipleColumnsByPosition() throws SQLException {
    String sql = "WITH RECURSIVE r AS (SELECT 1 AS a, 'x' AS b UNION ALL SELECT a + 1, 'y' FROM r WHERE a < 3)"
        + " SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertEquals("a", result.getMetaData().getColumnLabel(1));
      assertEquals("b", result.getMetaData().getColumnLabel(2));
      List<String> rows = new ArrayList<>();
      while (result.next()) {
        rows.add(result.getInt(1) + ":" + result.getString(2));
      }
      assertEquals(List.of("1:x", "2:y", "3:y"), rows);
    }
  }

  /**
   * A recursive CTE without a column list evaluates inside predicate subqueries
   * instead of failing while reading the first row (#391).
   *
   * @param union
   *          the recursive set operator
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNION", "UNION ALL"
  })
  void withoutColumnListWorksInPredicateSubqueries(String union) throws SQLException {
    String cte = "WITH RECURSIVE r AS (SELECT 1 AS x " + union + " SELECT x + 1 FROM r WHERE x < 3) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
        try (var result = statement.executeQuery("SELECT 1 WHERE EXISTS (" + cte + ")")) {
          assertTrue(result.next());
          assertFalse(result.next());
        }
        try (var result = statement.executeQuery("SELECT 1 WHERE 2 IN (" + cte + ")")) {
          assertTrue(result.next());
          assertFalse(result.next());
        }
      });
    }
  }

  /**
   * A recursively referred recursive value that is not a valid number for the
   * anchor column reports the data exception 22018, both at top level and inside
   * a predicate subquery, never a null SQLState: the GR 3 b alignment casts the
   * value to the anchor type (ISO/IEC 9075-2 7.13 SR 21 b iv 3 B), and character
   * text that is not a signed numeric literal is 22018 (6.13 GR 8 b i).
   *
   * @param union
   *          the recursive set operator
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNION", "UNION ALL"
  })
  void recursivelyReferredValueReports22018(String union) throws SQLException {
    String cte = "WITH RECURSIVE r AS (SELECT 1 AS x " + union + " SELECT CAST(x AS VARCHAR(5)) || 'a'"
        + " FROM r WHERE x < 2) SELECT * FROM r";
    List<String> queries = List.of(cte, "SELECT 1 WHERE EXISTS (" + cte + ")");
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String query : queries) {
        try (var statement = connection.createStatement()) {
          SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
              () -> assertThrows(SQLException.class, () -> statement.executeQuery(query)));
          assertEquals("22018", error.getSQLState(), error.getMessage());
        }
      }
    }
  }

  /**
   * A recursive value whose type is incompatible with the anchor reports 22018
   * when a recursive row is converted. The incompatibility itself is only noticed
   * per row today: 9.5 SR 3 a i makes INTEGER combined with CHARACTER a syntax
   * error whatever the data, and the prepare-time rejection of the pair,
   * including the {@code WHERE x < 0} case without recursive rows, is tracked by
   * #796.
   *
   * @param union
   *          the recursive set operator
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNION", "UNION ALL"
  })
  void incompatibleRecursiveValueReports22018(String union) throws SQLException {
    String cte = "WITH RECURSIVE r AS (SELECT 1 AS x " + union + " SELECT 'abc' FROM r WHERE x < 2) SELECT * FROM r";
    List<String> queries = List.of(cte, "SELECT 1 WHERE EXISTS (" + cte + ")");
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String query : queries) {
        try (var statement = connection.createStatement()) {
          SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
              () -> assertThrows(SQLException.class, () -> statement.executeQuery(query)));
          assertEquals("22018", error.getSQLState(), error.getMessage());
        }
      }
    }
  }

  /**
   * Supplies anchors and column names for the invalid temporal text cases.
   *
   * @return the anchor projection and its column name
   */
  static Stream<Arguments> invalidTemporalText() {
    return Stream.of(Arguments.of("CAST('2020-01-01' AS DATE)", "d"), Arguments.of("CAST('03:04:05' AS TIME)", "t"),
        Arguments.of("CAST('2020-01-01 00:00:00' AS TIMESTAMP)", "ts"));
  }

  /**
   * Character text that is not a valid date or time for a recursively referred
   * column reports the invalid-datetime-format SQLState 22007 (6.13 GR 13 a ii,
   * 15 a iii and 17 a iii) instead of a syntax error.
   *
   * @param anchor
   *          the anchor DATE, TIME or TIMESTAMP projection
   * @param column
   *          the anchor column name
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @ParameterizedTest
  @MethodSource("invalidTemporalText")
  void invalidTemporalTextReports22007(String anchor, String column) throws SQLException {
    String sql = "WITH RECURSIVE r AS (SELECT " + anchor + " AS " + column + " UNION ALL SELECT 'abc' FROM r WHERE r."
        + column + " IS NOT NULL) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("22007", error.getSQLState(), error.getMessage());
    }
  }

  /**
   * Integer overflow in a recursive term without a column list still reports
   * store-assignment SQLState 22003 rather than a schema or conversion error.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void withoutColumnListOverflowReports22003() throws SQLException {
    String sql = "WITH RECURSIVE r AS (SELECT CAST(2147483647 AS INTEGER) AS x "
        + "UNION ALL SELECT x + 1 FROM r WHERE x < 2147483648) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("22003", error.getSQLState(), error.getMessage());
    }
  }

  /**
   * Reads the single integer column of an open result into a list.
   *
   * @param result
   *          result set positioned before the first row
   * @return the integer values in row order
   * @throws SQLException
   *           if reading fails
   */
  private static List<Integer> integers(ResultSet result) throws SQLException {
    List<Integer> values = new ArrayList<>();
    while (result.next()) {
      values.add(result.getInt(1));
    }
    return values;
  }
}
