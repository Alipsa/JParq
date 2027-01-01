package jparq.cte;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.Period;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.helper.TemporalInterval;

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
   * Supplies anchors, column names and recursively referred values for the
   * invalid temporal text cases.
   *
   * @return the anchor projection, its column name and the recursive term value
   */
  static Stream<Arguments> invalidTemporalText() {
    return Stream.of(Arguments.of("CAST('2020-01-01' AS DATE)", "d", "CAST(d AS VARCHAR(10)) || 'x'"),
        Arguments.of("CAST('03:04:05' AS TIME)", "t", "CAST(t AS VARCHAR(8)) || 'x'"),
        Arguments.of("CAST('2020-01-01 00:00:00' AS TIMESTAMP)", "ts", "CAST(ts AS VARCHAR(30)) || 'x'"));
  }

  /**
   * Character text that is not a valid date or time for a recursively referred
   * column reports the invalid-datetime-format SQLState 22007 (6.13 GR 13 a ii,
   * 15 a iii and 17 a iii). The value derives from a column of r, so it is
   * recursively referred and the GR 3 b cast targets the anchor's datetime type
   * (ISO/IEC 9075-2 7.13 SR 21 b iv 3 B). A bare literal such as 'abc' takes
   * nothing from r and would instead face the 9.5 SR 3 e syntax error of a
   * datetime combined with CHARACTER, which #796 tracks rejecting at prepare
   * time.
   *
   * @param anchor
   *          the anchor DATE, TIME or TIMESTAMP projection
   * @param column
   *          the anchor column name
   * @param recursive
   *          the recursive term value producing invalid temporal text from the
   *          anchor column
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @ParameterizedTest
  @MethodSource("invalidTemporalText")
  void invalidTemporalTextReports22007(String anchor, String column, String recursive) throws SQLException {
    String sql = "WITH RECURSIVE r AS (SELECT " + anchor + " AS " + column + " UNION ALL SELECT " + recursive
        + " FROM r WHERE " + column + " IS NOT NULL) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("22007", error.getSQLState(), error.getMessage());
    }
  }

  /**
   * Supplies the recursive CTEs whose recursive term projects an SQL type the
   * 6.13 SR 6 combination table marks not valid for the anchor column; for a
   * collection the M condition of the CT row and 6.13 SR 13 classify the declared
   * element type against the anchor's element type at every nesting level. The
   * scalar values derive from a column of r, so the GR 3 b cast applies to each
   * of them (ISO/IEC 9075-2 7.13 SR 21 b iv 3 B). The interval literals take
   * nothing from r and are cast by the alignment's cast of every column to the
   * anchor type (#796), so the family condition of the YM and DT rows, the SR 7
   * single-field condition of the EN row and SR 8 for interval sources still
   * decide their outcome.
   *
   * @return the query and the forbidden combination it exercises
   */
  static Stream<Arguments> forbiddenCasts() {
    return Stream.of(
        Arguments.of("WITH RECURSIVE r AS (SELECT 1 AS x UNION ALL SELECT x > 0 FROM r WHERE x < 2) SELECT * FROM r",
            "BOOLEAN to INTEGER"),
        Arguments.of("WITH RECURSIVE r AS (SELECT 1 AS x UNION ALL SELECT CAST(x AS VARCHAR(5)) = '1' FROM r"
            + " WHERE x < 2) SELECT * FROM r", "BOOLEAN to INTEGER"),
        Arguments.of("WITH RECURSIVE r AS (SELECT 1 AS x, DATE '2020-01-01' AS d, 1 AS n UNION ALL SELECT d, d,"
            + " n + 1 FROM r WHERE n < 2) SELECT * FROM r", "DATE to INTEGER"),
        Arguments.of("WITH RECURSIVE r AS (SELECT DATE '2020-01-01' AS d, 1 AS n UNION ALL SELECT n, n + 1 FROM r"
            + " WHERE n < 2) SELECT * FROM r", "INTEGER to DATE"),
        Arguments.of("WITH RECURSIVE r AS (SELECT CAST('2020-01-01 00:00:00' AS TIMESTAMP) AS ts, 1 AS n"
            + " UNION ALL SELECT 7, n + 1 FROM r WHERE n < 2) SELECT * FROM r", "INTEGER to TIMESTAMP"),
        Arguments.of("WITH RECURSIVE r AS (SELECT CAST('03:04:05' AS TIME) AS t, 1 AS n UNION ALL SELECT n + 6,"
            + " n + 1 FROM r WHERE n < 2) SELECT * FROM r", "INTEGER to TIME"),
        Arguments.of("WITH RECURSIVE r AS (SELECT TRUE AS b, 1 AS n UNION ALL SELECT n, n + 1 FROM r WHERE n < 2)"
            + " SELECT * FROM r", "INTEGER to BOOLEAN"),
        Arguments.of("WITH RECURSIVE r(s, n) AS (SELECT CAST('a' AS VARCHAR(20)), 1 UNION ALL SELECT ARRAY[n],"
            + " n + 1 FROM r WHERE n < 2) SELECT * FROM r", "ARRAY to CHARACTER"),
        Arguments.of("WITH RECURSIVE r(b, h, n) AS (SELECT TRUE, CAST(X'01' AS VARBINARY(4)), 1 UNION ALL"
            + " SELECT h, h, n + 1 FROM r WHERE n < 2) SELECT b, n FROM r", "BINARY to BOOLEAN"),
        Arguments.of("WITH RECURSIVE r AS (SELECT ARRAY[1] AS a, 1 AS n UNION ALL SELECT n, n + 1 FROM r"
            + " WHERE n < 2) SELECT * FROM r", "INTEGER to ARRAY"),
        Arguments.of("WITH RECURSIVE r(a, n) AS (SELECT ARRAY[TRUE], 1 UNION ALL SELECT ARRAY[n], n + 1 FROM r"
            + " WHERE n < 2) SELECT n, a FROM r", "INTEGER to BOOLEAN array element"),
        Arguments.of("WITH RECURSIVE r(a, n) AS (SELECT ARRAY[DATE '2020-01-01'], 1 UNION ALL SELECT ARRAY[n],"
            + " n + 1 FROM r WHERE n < 2) SELECT n, a FROM r", "INTEGER to DATE array element"),
        Arguments.of("WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' DAY UNION ALL SELECT x + 1,"
            + " INTERVAL '3' YEAR FROM r WHERE x < 2) SELECT * FROM r", "YEAR-MONTH INTERVAL to DAY-TIME INTERVAL"),
        Arguments.of("WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' YEAR UNION ALL SELECT x + 1,"
            + " INTERVAL '3' DAY FROM r WHERE x < 2) SELECT * FROM r", "DAY-TIME INTERVAL to YEAR-MONTH INTERVAL"),
        Arguments.of("WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1 02' DAY TO HOUR UNION ALL SELECT x + 1,"
            + " x + 1 FROM r WHERE x < 2) SELECT * FROM r", "INTEGER to DAY TO HOUR INTERVAL"),
        Arguments.of("WITH RECURSIVE t(v, w, n) AS (SELECT TRUE, INTERVAL '3' DAY, 1 UNION ALL SELECT w, w, n + 1"
            + " FROM t WHERE n < 2) SELECT v, n FROM t", "DAY-TIME INTERVAL to BOOLEAN"),
        Arguments.of("WITH RECURSIVE t(v, w, n) AS (SELECT CAST(1.5 AS DOUBLE), INTERVAL '3' DAY, 1 UNION ALL"
            + " SELECT w, w, n + 1 FROM t WHERE n < 2) SELECT v, n FROM t", "DAY-TIME INTERVAL to DOUBLE"),
        Arguments.of("WITH RECURSIVE t(v, w, n) AS (SELECT X'01', INTERVAL '3' DAY, 1 UNION ALL SELECT w, w, n + 1"
            + " FROM t WHERE n < 2) SELECT v, n FROM t", "DAY-TIME INTERVAL to BINARY"),
        Arguments.of("WITH RECURSIVE t(v, w, n) AS (SELECT DATE '2020-01-01', INTERVAL '3' DAY, 1 UNION ALL"
            + " SELECT w, w, n + 1 FROM t WHERE n < 2) SELECT v, n FROM t", "DAY-TIME INTERVAL to DATE"),
        Arguments.of("WITH RECURSIVE t(v, w, n) AS (SELECT ARRAY[1], INTERVAL '3' DAY, 1 UNION ALL SELECT w, w,"
            + " n + 1 FROM t WHERE n < 2) SELECT v, n FROM t", "DAY-TIME INTERVAL to ARRAY"),
        Arguments.of(
            "WITH RECURSIVE t(v, w, n) AS (SELECT 1, INTERVAL '3 04' DAY TO HOUR, 1 UNION ALL SELECT w,"
                + " w, n + 1 FROM t WHERE n < 2) SELECT v, n FROM t",
            "multi-field DAY-TIME INTERVAL to INTEGER (SR 8)"),
        Arguments.of(
            "WITH RECURSIVE t(v, w, n) AS (SELECT ARRAY[ARRAY[TRUE]], ARRAY[ARRAY[CAST(NULL AS INTEGER)],"
                + " ARRAY[5]], 1 UNION ALL SELECT w, w, n + 1 FROM t WHERE n < 2) SELECT v, n FROM t",
            "nested INTEGER array into nested BOOLEAN array across a NULL-only inner array"),
        Arguments.of("WITH RECURSIVE t(d, n) AS (SELECT DATE '2020-01-01', 1 UNION ALL SELECT CAST(NULL AS INTEGER),"
            + " n + 1 FROM t WHERE n < 2) SELECT d, n FROM t", "NULL of INTEGER type to DATE"));
  }

  /**
   * A recursive term column whose declared SQL type the 6.13 SR 6 combination
   * table marks not valid for the anchor column reports the syntax error 42000
   * both at top level and inside a predicate subquery: the combination is
   * rejected from the branch's schemas before any cast or row conversion is
   * attempted, so it neither converts to wrong data, nor skips NULL values, nor
   * becomes a data exception (6.13 SR 6; ISO/IEC 9075-2 7.13 SR 21 b iv 3 B makes
   * the GR 3 b cast the alignment rule). The scalar values derive from a column
   * of r, so those cases exercise the GR 3 b cast; the interval literals take
   * nothing from r and are aligned to the anchor type (#796), so the family
   * condition of the YM and DT rows, the SR 7 single-field condition of the EN
   * row and SR 8 decide their outcome.
   *
   * @param query
   *          the recursive CTE query
   * @param combination
   *          the forbidden source and target combination
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @ParameterizedTest
  @MethodSource("forbiddenCasts")
  void forbiddenCastCombinationReports42000(String query, String combination) throws SQLException {
    List<String> queries = List.of(query, "SELECT 1 WHERE EXISTS (" + query + ")");
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String sql : queries) {
        try (var statement = connection.createStatement()) {
          SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
              () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
          assertEquals("42000", error.getSQLState(), combination + ": " + error.getMessage());
        }
      }
    }
  }

  /**
   * The BINARY to BOOLEAN failure reports the boolean anchor column b, not the
   * binary column h into which the same VARBINARY value is validly aligned.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void binaryToBooleanNamesBooleanTargetColumn() throws SQLException {
    String sql = "WITH RECURSIVE r(b, h, n) AS (SELECT TRUE, CAST(X'01' AS VARBINARY(4)), 1 UNION ALL"
        + " SELECT h, h, n + 1 FROM r WHERE n < 2) SELECT b, n FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("42000", error.getSQLState(), error.getMessage());
      assertTrue(error.getMessage().contains("column 'b'"), error.getMessage());
    }
  }

  /**
   * A forbidden cast message names both the source type and the anchor type in
   * readable SQL form (spaced interval qualifiers and element-typed arrays) so
   * the rejected combination is identifiable from the message.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void forbiddenCastMessageNamesSourceAndAnchorTypes() throws SQLException {
    String intervalSql = "WITH RECURSIVE t(v, w, n) AS (SELECT 1, INTERVAL '3 04' DAY TO HOUR, 1 UNION ALL"
        + " SELECT w, w, n + 1 FROM t WHERE n < 2) SELECT v, n FROM t";
    String nestedArraySql = "WITH RECURSIVE t(v, w, n) AS (SELECT ARRAY[ARRAY[TRUE]], ARRAY[5], 1 UNION ALL"
        + " SELECT w, w, n + 1 FROM t WHERE n < 2) SELECT v, n FROM t";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException intervalError = assertThrows(SQLException.class, () -> statement.executeQuery(intervalSql));
      assertEquals("42000", intervalError.getSQLState(), intervalError.getMessage());
      assertTrue(intervalError.getMessage().contains("value of type INTERVAL DAY TO HOUR"), intervalError.getMessage());
      assertTrue(intervalError.getMessage().contains("anchor column type INTEGER"), intervalError.getMessage());

      SQLException arrayError = assertThrows(SQLException.class, () -> statement.executeQuery(nestedArraySql));
      assertEquals("42000", arrayError.getSQLState(), arrayError.getMessage());
      assertTrue(arrayError.getMessage().contains("value of type INTEGER ARRAY"), arrayError.getMessage());
      assertTrue(arrayError.getMessage().contains("anchor column type BOOLEAN ARRAY ARRAY"), arrayError.getMessage());
    }
  }

  /**
   * A CTE materializes an X'..' literal with a binary-preferred BINARY schema so
   * its values stay byte arrays when read back into COALESCE, CASE or plain
   * column references. Aligning binary to binary is valid (6.13 SR 6 B row: B =
   * Y) and returns the original bytes.
   *
   * @throws SQLException
   *           if the query fails or returns wrong rows
   */
  @Test
  void binaryLiteralAnchorRecursionReturnsRows() throws SQLException {
    List<String> recursiveTerms = List.of("b", "X'02'", "COALESCE(b, X'00')", "CASE WHEN n > 0 THEN b END");
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String term : recursiveTerms) {
        String sql = "WITH RECURSIVE t(b, n) AS (SELECT X'01', 1 UNION ALL SELECT " + term
            + ", n + 1 FROM t WHERE n < 3) SELECT b, n FROM t";
        List<Integer> expectedFirstBytes = "X'02'".equals(term) ? List.of(1, 2, 2) : List.of(1, 1, 1);
        try (var result = statement.executeQuery(sql)) {
          List<Integer> counters = new ArrayList<>();
          List<Integer> firstBytes = new ArrayList<>();
          while (result.next()) {
            byte[] value = result.getBytes(1);
            assertEquals(1, value.length, term);
            firstBytes.add((int) value[0]);
            counters.add(result.getInt(2));
          }
          assertEquals(expectedFirstBytes, firstBytes, term);
          assertEquals(List.of(1, 2, 3), counters, term);
        }
      }
    }
  }

  /**
   * A recursively referred collection whose character element is not a valid
   * number for the anchor's element type reports the invalid-character-value data
   * exception 22018: the GR 3 b cast targets the anchor type (ISO/IEC 9075-2 7.13
   * SR 21 b iv 3 B), 6.13 GR 5 b casts each element, and character text that is
   * not a signed numeric literal is 22018 (6.13 GR 8 b i). The value takes its
   * content from n, so the column is recursively referred. An ARRAY['q'] literal
   * takes nothing from r and would instead face the 9.5 SR 3 i element
   * combination and the 9.5 SR 3 a i syntax error of INTEGER with CHARACTER,
   * which #796 tracks. The diagnostic renders the array instead of a Java
   * identity string.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void recursivelyReferredArrayElementReports22018() throws SQLException {
    String sql = "WITH RECURSIVE r(a, n) AS (SELECT ARRAY[1], 1 UNION ALL"
        + " SELECT ARRAY[CAST(n AS VARCHAR(3)) || 'q'], n + 1 FROM r WHERE n < 2) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("22018", error.getSQLState(), error.getMessage());
      assertTrue(error.getMessage().contains("[1q]"), error.getMessage());
    }
  }

  /**
   * A recursively referred TIMESTAMP value cast to a DATE column is a combination
   * the 6.13 SR 6 table marks valid (TS row: D = Y), and 6.13 GR 13 c truncates
   * it to the date component, but the alignment cannot perform the cast yet, so
   * the failure reports the feature not supported 0A000 rather than an
   * unclassified null state; #797 tracks performing the full 6.13 cast rules. A
   * literal TIMESTAMP that takes nothing from r is not recursively referred and
   * would instead face the 9.5 SR 3 e syntax error of combining datetimes with
   * different datetime fields, which #796 tracks.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void validTimestampToDateCastReports0A000() throws SQLException {
    String sql = "WITH RECURSIVE r(d, n) AS (SELECT DATE '2020-01-01', 1 UNION ALL SELECT CAST(d AS TIMESTAMP),"
        + " n + 1 FROM r WHERE n < 2) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("0A000", error.getSQLState(), error.getMessage());
    }
  }

  /**
   * A recursively referred INTEGER value cast to a day-time interval anchor is a
   * combination the 6.13 SR 6 table marks M (EN row: DT = M), and 6.13 SR 7
   * satisfies the M condition because the target holds a single primary datetime
   * field, so the cast is valid: 6.13 GR 19 a iii forms the interval from the
   * numeric representation. The alignment cannot form it yet, so the failure
   * reports the feature not supported 0A000 rather than an unclassified null
   * state; #797 tracks performing the full 6.13 cast rules.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void integerToIntervalAnchorReports0A000() throws SQLException {
    String sql = "WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' DAY UNION ALL SELECT x + 1, x FROM r"
        + " WHERE x < 2) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("0A000", error.getSQLState(), error.getMessage());
    }
  }

  /**
   * A recursively referred character value cast to a day-time interval anchor is
   * valid (6.13 SR 6 C row: DT = Y), and 6.13 GR 19 b applies the rules for
   * literals to the trimmed text: '1z' cannot form an interval, so the failure is
   * the data exception invalid interval format 22006 (6.13 GR 19 b ii). The
   * alignment parses the text with the same literal rules a top-level CAST uses,
   * so valid text is stored instead of raising the exception.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void invalidIntervalTextReports22006() throws SQLException {
    String sql = "WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' DAY UNION ALL SELECT x + 1,"
        + " CAST(x AS VARCHAR(3)) || 'z' FROM r WHERE x < 2) SELECT * FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("22006", error.getSQLState(), error.getMessage());
    }
  }

  /**
   * A recursively referred character value cast to a day-time interval anchor is
   * valid (6.13 SR 6 C row: DT = Y), and 6.13 GR 19 b applies the rules for
   * literals to the trimmed text: '2' is an unquoted interval string for the
   * single DAY field, so the alignment parses it with the GR 19 b literal rules
   * and stores the interval the text denotes; surrounding spaces are trimmed per
   * GR 19 b.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void validIntervalTextStoresParsedValues() throws SQLException {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      assertIntervalRows(connection,
          "WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' DAY UNION ALL SELECT x + 1,"
              + " CAST(x + 1 AS VARCHAR(3)) FROM r WHERE x < 2) SELECT * FROM r",
          TemporalInterval.of(Period.ofDays(1), Duration.ZERO), TemporalInterval.of(Period.ofDays(2), Duration.ZERO));
      assertIntervalRows(connection,
          "WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' DAY UNION ALL SELECT x + 1,"
              + " ' ' || CAST(x + 1 AS VARCHAR(3)) || ' ' FROM r WHERE x < 2) SELECT * FROM r",
          TemporalInterval.of(Period.ofDays(1), Duration.ZERO), TemporalInterval.of(Period.ofDays(2), Duration.ZERO));
    }
  }

  /**
   * A recursively referred interval of the same family as its day-time or
   * year-month anchor is valid (6.13 SR 6 DT row: DT = Y; YM row: YM = Y), so the
   * alignment stores the interval the recursive term produces; only the
   * year-month and day-time families are not valid for each other.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void sameFamilyIntervalValuesAreStored() throws SQLException {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      assertIntervalRows(connection,
          "WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' DAY UNION ALL SELECT x + 1,"
              + " INTERVAL '3' DAY FROM r WHERE x < 2) SELECT * FROM r",
          TemporalInterval.of(Period.ofDays(1), Duration.ZERO), TemporalInterval.of(Period.ofDays(3), Duration.ZERO));
      assertIntervalRows(connection,
          "WITH RECURSIVE r(x, i) AS (SELECT 1, INTERVAL '1' YEAR UNION ALL SELECT x + 1,"
              + " INTERVAL '3' YEAR FROM r WHERE x < 2) SELECT * FROM r",
          TemporalInterval.of(Period.ofYears(1), Duration.ZERO), TemporalInterval.of(Period.ofYears(3), Duration.ZERO));
    }
  }

  /**
   * A recursively referred collection whose character element is not a valid
   * interval for the anchor's element type reports the invalid interval format
   * data exception 22006: the GR 3 b cast targets the anchor type (ISO/IEC 9075-2
   * 7.13 SR 21 b iv 3 B), 6.13 GR 5 b casts each element to the element type, and
   * 6.13 GR 19 b applies the rules for literals to the element text, which '1z'
   * cannot satisfy (6.13 GR 19 b ii), at the flat and the nested level. The
   * element takes its content from n, so the column is recursively referred. The
   * diagnostic renders the array instead of a Java identity string.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void arrayElementIntervalTextReports22006() throws SQLException {
    List<String[]> queries = List.of(new String[]{
        "WITH RECURSIVE r(a, n) AS (SELECT ARRAY[INTERVAL '1' DAY], 1 UNION ALL"
            + " SELECT ARRAY[CAST(n AS VARCHAR(3)) || 'z'], n + 1 FROM r WHERE n < 2) SELECT n, a FROM r",
        "[1z]"
    }, new String[]{
        "WITH RECURSIVE r(a, n) AS (SELECT ARRAY[ARRAY[INTERVAL '1' DAY]], 1 UNION ALL"
            + " SELECT ARRAY[ARRAY[CAST(n AS VARCHAR(3)) || 'z']], n + 1 FROM r WHERE n < 2) SELECT n, a FROM r",
        "[[1z]]"
    });
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      for (String[] query : queries) {
        SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
            () -> assertThrows(SQLException.class, () -> statement.executeQuery(query[0])));
        assertEquals("22006", error.getSQLState(), error.getMessage());
        assertTrue(error.getMessage().contains(query[1]), error.getMessage());
      }
    }
  }

  /**
   * A recursively referred collection whose character element is a valid unquoted
   * interval string for the anchor's element type stores the parsed intervals:
   * 6.13 GR 5 b casts each element with the GR 19 b rules, so '1' forms the
   * one-day interval the anchor declares. The element takes its content from n,
   * so the column is recursively referred.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void arrayElementIntervalTextStoresValues() throws SQLException {
    String sql = "WITH RECURSIVE r(a, n) AS (SELECT ARRAY[INTERVAL '1' DAY], 1 UNION ALL"
        + " SELECT ARRAY[CAST(n AS VARCHAR(3))], n + 1 FROM r WHERE n < 2) SELECT n, a FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(1, result.getInt(1));
      assertIntervalElement(result.getObject(2), TemporalInterval.of(Period.ofDays(1), Duration.ZERO));
      assertTrue(result.next());
      assertEquals(2, result.getInt(1));
      assertIntervalElement(result.getObject(2), TemporalInterval.of(Period.ofDays(1), Duration.ZERO));
      assertFalse(result.next());
    }
  }

  /**
   * A recursively referred nested collection whose character element is a valid
   * unquoted interval string stores the parsed intervals at the innermost level:
   * 6.13 GR 5 b casts each element with the GR 19 b rules at every level, so '1'
   * forms the one-day interval the anchor declares. The element takes its content
   * from n, so the column is recursively referred.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void nestedArrayElementIntervalTextStoresValues() throws SQLException {
    String sql = "WITH RECURSIVE r(a, n) AS (SELECT ARRAY[ARRAY[INTERVAL '1' DAY]], 1 UNION ALL"
        + " SELECT ARRAY[ARRAY[CAST(n AS VARCHAR(3))]], n + 1 FROM r WHERE n < 2) SELECT n, a FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(1, result.getInt(1));
      assertNestedIntervalElement(result.getObject(2), TemporalInterval.of(Period.ofDays(1), Duration.ZERO));
      assertTrue(result.next());
      assertEquals(2, result.getInt(1));
      assertNestedIntervalElement(result.getObject(2), TemporalInterval.of(Period.ofDays(1), Duration.ZERO));
      assertFalse(result.next());
    }
  }

  /**
   * Reads the rows of a recursive interval query and checks the counter column
   * and the interval column of every row.
   *
   * @param connection
   *          the open connection
   * @param sql
   *          the recursive CTE query
   * @param expected
   *          the interval each row must carry, in row order
   * @throws SQLException
   *           if the query cannot be executed or the values differ
   */
  private void assertIntervalRows(Connection connection, String sql, TemporalInterval... expected) throws SQLException {
    try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
      int row = 0;
      while (result.next()) {
        assertEquals(row + 1, result.getInt(1));
        Object interval = result.getObject(2);
        assertInstanceOf(TemporalInterval.class, interval);
        assertEquals(expected[row], interval, "row " + (row + 1));
        row++;
      }
      assertEquals(expected.length, row);
    }
  }

  /**
   * Checks that a collection value carries exactly the expected interval element.
   *
   * @param value
   *          the collection value the result set returned
   * @param expected
   *          the interval the single element must carry
   * @throws SQLException
   *           if the value is not a collection or the element differs
   */
  private void assertIntervalElement(Object value, TemporalInterval expected) throws SQLException {
    List<?> elements = asElements(value);
    assertEquals(1, elements.size());
    assertInstanceOf(TemporalInterval.class, elements.get(0));
    assertEquals(expected, elements.get(0));
  }

  /**
   * Checks that a nested collection value carries exactly the expected interval
   * element at the innermost level.
   *
   * @param value
   *          the nested collection value the result set returned
   * @param expected
   *          the interval the innermost element must carry
   * @throws SQLException
   *           if the value is not a collection or the element differs
   */
  private void assertNestedIntervalElement(Object value, TemporalInterval expected) throws SQLException {
    List<?> outer = asElements(value);
    assertEquals(1, outer.size());
    List<?> elements = asElements(outer.get(0));
    assertEquals(1, elements.size());
    assertInstanceOf(TemporalInterval.class, elements.get(0));
    assertEquals(expected, elements.get(0));
  }

  /**
   * Returns the elements of a collection value; the driver exposes a collection
   * value as an array or a list.
   *
   * @param value
   *          the collection value
   * @return the elements of the collection
   */
  private static List<?> asElements(Object value) {
    return value instanceof Object[] array ? Arrays.asList(array) : (List<?>) value;
  }

  /**
   * A nested collection whose character element is not a valid number for the
   * innermost element type reports the invalid-character-value data exception
   * 22018: 6.13 GR 5 b casts each element at every level, and character text that
   * is not a signed numeric literal is 22018 (6.13 GR 8 b i). The value takes its
   * content from n, so the column is recursively referred.
   *
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @Test
  void nestedArrayCharacterElementReports22018() throws SQLException {
    String sql = "WITH RECURSIVE r(a, n) AS (SELECT ARRAY[ARRAY[1]], 1 UNION ALL"
        + " SELECT ARRAY[ARRAY[CAST(n AS VARCHAR(3)) || 'q']], n + 1 FROM r WHERE n < 2) SELECT n, a FROM r";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      SQLException error = assertTimeoutPreemptively(Duration.ofSeconds(5),
          () -> assertThrows(SQLException.class, () -> statement.executeQuery(sql)));
      assertEquals("22018", error.getSQLState(), error.getMessage());
      assertTrue(error.getMessage().contains("[[1q]]"), error.getMessage());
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
