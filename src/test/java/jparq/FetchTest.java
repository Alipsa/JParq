package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.math.BigDecimal;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.JParqSql;

/**
 * Tests for the SQL standard FETCH clause, including the WITH TIES and PERCENT
 * options of 7.13 GR 7 (#378).
 */
public class FetchTest {

  static JParqSql jparqSql;

  static Path fixtureDir;

  /**
   * Resolves the shared Parquet fixture directory from the test classpath.
   *
   * @throws URISyntaxException
   *           if the fixture URL is not a valid file URI
   */
  @BeforeAll
  static void setup() throws URISyntaxException {
    URL mtcarsUrl = FetchTest.class.getResource("/mtcars.parquet");
    assertNotNull(mtcarsUrl, "mtcars.parquet must be on the test classpath (src/test/resources)");

    Path mtcarsPath = Paths.get(mtcarsUrl.toURI());
    Path dir = mtcarsPath.getParent();
    fixtureDir = dir;

    jparqSql = new JParqSql("jdbc:jparq:" + dir.toAbsolutePath());
  }

  @Test
  void fetchFirstRowsOnlyLimitsResultSet() {
    jparqSql.query("SELECT model FROM mtcars FETCH FIRST 5 ROWS ONLY", rs -> {
      int rows = 0;
      try {
        while (rs.next()) {
          rows++;
        }
        assertEquals(5, rows, "FETCH FIRST should limit the number of rows returned");
      } catch (SQLException e) {
        fail(e);
      }
    });
  }

  @Test
  void fetchFirstRowOnlyDefaultsToOne() {
    jparqSql.query("SELECT model FROM mtcars FETCH FIRST ROW ONLY", rs -> {
      int rows = 0;
      try {
        while (rs.next()) {
          rows++;
        }
        assertEquals(1, rows, "FETCH FIRST ROW ONLY should default to a single row");
      } catch (SQLException e) {
        fail(e);
      }
    });
  }

  @Test
  void fetchFirstRowsOnlyMatchesLimitOrdering() {
    List<String> expected = new ArrayList<>();
    jparqSql.query("SELECT model, mpg FROM mtcars ORDER BY mpg DESC LIMIT 2", rs -> {
      try {
        while (rs.next()) {
          expected.add(rs.getString("model") + "|" + rs.getDouble("mpg"));
        }
      } catch (SQLException e) {
        fail(e);
      }
    });

    List<String> actual = new ArrayList<>();
    jparqSql.query("""
        SELECT model, mpg
        FROM mtcars
        ORDER BY mpg DESC
        FETCH FIRST 2 ROWS ONLY
        """, rs -> {
      try {
        while (rs.next()) {
          actual.add(rs.getString("model") + "|" + rs.getDouble("mpg"));
        }
      } catch (SQLException e) {
        fail(e);
      }
    });

    assertEquals(expected, actual, "FETCH FIRST should return the same leading rows as LIMIT");
  }

  @Test
  void fetchNextRowsOnlyRespectsOffset() {
    List<String> expected = new ArrayList<>();
    jparqSql.query("""
        SELECT model, mpg
        FROM mtcars
        ORDER BY mpg DESC
        OFFSET 2 ROWS
        LIMIT 3
        """, rs -> {
      try {
        while (rs.next()) {
          expected.add(rs.getString("model") + "|" + rs.getDouble("mpg"));
        }
      } catch (SQLException e) {
        fail(e);
      }
    });

    List<String> actual = new ArrayList<>();
    jparqSql.query("""
        SELECT model, mpg
        FROM mtcars
        ORDER BY mpg DESC
        OFFSET 2 ROWS
        FETCH NEXT 3 ROWS ONLY
        """, rs -> {
      try {
        while (rs.next()) {
          actual.add(rs.getString("model") + "|" + rs.getDouble("mpg"));
        }
      } catch (SQLException e) {
        fail(e);
      }
    });

    assertEquals(expected, actual, "FETCH NEXT should honor OFFSET semantics");
  }

  /**
   * Verifies WITH TIES retains every peer of the last retained row in the
   * FIRST/NEXT, defaulted-count, singular, lower-case, derived-table, and window
   * shapes; the leading carb=1 group of the fixture holds seven rows (7.13 GR 7 d
   * i; #378).
   *
   * @param sql
   *          the query to execute
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars ORDER BY carb FETCH NEXT 1 ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROW WITH TIES",
      "select carb from mtcars order by carb fetch first 1 rows with ties",
      "SELECT * FROM (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) t",
      "SELECT carb, ROW_NUMBER() OVER (ORDER BY carb) FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES"
  })
  void fetchWithTiesRetainsPeersOfLastRetainedRow(String sql) throws SQLException {
    assertEquals(7, countRows(sql), sql);
  }

  /**
   * Verifies WITH TIES keeps a single row when the last retained row has no peers
   * (the issue's first reproduction, in both spellings).
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void fetchWithTiesOnUniqueLastRowReturnsSingleRow() throws SQLException {
    assertEquals(List.of("8"), collectRows("SELECT carb FROM mtcars ORDER BY carb DESC FETCH FIRST 1 ROWS WITH TIES"));
    assertEquals(List.of("8"), collectRows("select carb from mtcars order by carb desc fetch first 1 rows with ties"));
  }

  /**
   * Verifies WITH TIES with a zero count yields no rows, matching the engine
   * convention for a zero row count. The 7.13 GR 7 c data exception for a
   * computed count below one is tracked engine-wide in
   * [#757](https://github.com/Alipsa/JParq/issues/757).
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void fetchTiesWithZeroCountReturnsNoRows() throws SQLException {
    assertEquals(0, countRows("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 0 ROWS WITH TIES"));
  }

  /**
   * Verifies the PERCENT option bounds the window by the cardinality in the
   * FIRST/NEXT and lower-case spellings; 10 percent of the 32-row fixture is four
   * rows (7.13 GR 7 b ii; #378).
   *
   * @param sql
   *          the query to execute
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROWS ONLY",
      "SELECT carb FROM mtcars ORDER BY carb FETCH NEXT 10 PERCENT ROWS ONLY",
      "select carb from mtcars order by carb fetch first 10 percent rows only"
  })
  void fetchPercentBoundsWindowByCardinality(String sql) throws SQLException {
    assertEquals(4, countRows(sql), sql);
  }

  /**
   * Verifies the PERCENT value scales the cardinality with ceiling rounding and
   * that counts above the cardinality clamp to the full result.
   *
   * @param sql
   *          the query to execute
   * @param expectedRows
   *          the expected row count
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 PERCENT ROWS ONLY | 1",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 100 PERCENT ROWS ONLY | 32",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 200 PERCENT ROWS ONLY | 32",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 0 PERCENT ROWS ONLY | 0"
  })
  void fetchPercentCardinalityBoundaries(String sql, int expectedRows) throws SQLException {
    assertEquals(expectedRows, countRows(sql), sql);
  }

  /**
   * Verifies each PERCENT literal form takes its standard value: an approximate
   * numeric literal (text with an exponent) takes its approximate value, so a
   * magnitude that underflows DOUBLE is the rounded zero of 5.3 GR 5 and gives
   * FFRC = CEILING(0 * 32 / 100) = 0 (7.13 GR 7 b ii) exactly like a zero of any
   * scale, while an exact decimal without an exponent with more than 324 leading
   * fractional zeros keeps its exact nonzero value and retains a single row. The
   * zero row count yields an empty result per the engine convention; the 7.13 GR
   * 7 c data exception for a computed count below one is tracked engine-wide in
   * [#757](https://github.com/Alipsa/JParq/issues/757), so flip these zero-count
   * assertions to 2201W when it is fixed. A magnitude that overflows DOUBLE never
   * reaches this path: the approximate numeric literal is rejected as a syntax
   * error at prepare time (5.3 SR 23, NOTE 111), covered by
   * {@link #fetchPercentOverflowingLiteralRejected()}.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void fetchPercentLiteralTakesItsStandardValue() throws SQLException {
    assertEquals(0, countRows("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1e-400 PERCENT ROWS ONLY"));
    String tinyDecimal = "0." + "0".repeat(330) + "1";
    assertEquals(1,
        countRows("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST " + tinyDecimal + " PERCENT ROWS ONLY"));
    assertEquals(0, countRows("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 0E-99999999 PERCENT ROWS ONLY"));
  }

  /**
   * Verifies an overflowing approximate numeric literal in PERCENT position is
   * rejected as a syntax error at prepare time: the 5.3 SR 23 Syntax Rule
   * constrains the value of the literal wherever it appears, and NOTE 111 makes
   * the overflow its only syntax error, so the exact-parse path never sees it and
   * the clamp-to-full-result behavior does not apply (#607).
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void fetchPercentOverflowingLiteralRejected() throws SQLException {
    for (String sql : new String[]{
        "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1e400 PERCENT ROWS ONLY",
        "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1e99999999 PERCENT ROWS ONLY",
    }) {
      try (Connection connection = connect()) {
        assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
      }
    }
  }

  /**
   * Verifies the classification of negative PERCENT literals: -1e-400 has the
   * rounded zero value of 5.3 GR 5, the engine's non-negative check does not see
   * a negative value, and the zero row count yields an empty result just as for
   * -0e0 (the 7.13 GR 7 c data exception for a computed count below one is
   * tracked engine-wide in [#757](https://github.com/Alipsa/JParq/issues/757)),
   * while a negative approximate value with a representable magnitude and a
   * negative integer literal are classified as 2201W; the standard reaches the
   * same state for those because the CEILING of a negative percentage is below
   * one (7.13 GR 7 b ii, GR 7 c).
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void fetchPercentNegativeLiteralClassification() throws SQLException {
    assertEquals(0, countRows("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST -1e-400 PERCENT ROWS ONLY"));
    for (String percentage : new String[]{
        "-0.5e0", "-1.5e0", "-1"
    }) {
      String sql = "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST " + percentage + " PERCENT ROWS ONLY";
      try (Connection connection = connect()) {
        SQLException failure = assertThrows(SQLException.class, () -> {
          try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.executeQuery();
          }
        }, sql);
        assertEquals("2201W", failure.getSQLState(), sql);
      }
    }
  }

  /**
   * Verifies a PERCENT FETCH without ORDER BY is valid and bounded by the
   * cardinality.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void fetchPercentWithoutOrderByExecutes() throws SQLException {
    assertEquals(8, countRows("SELECT carb FROM mtcars FETCH FIRST 25 PERCENT ROWS ONLY"));
  }

  /**
   * Verifies the PERCENT count scales the cardinality before the OFFSET removal
   * (NOTE 251): 50 percent of the 32-row fixture is 16 rows, and the OFFSET
   * removal then starts the window at row 2.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void fetchPercentScalesPreOffsetCardinality() throws SQLException {
    assertEquals(16, countRows("SELECT carb FROM mtcars ORDER BY carb OFFSET 2 ROWS FETCH FIRST 50 PERCENT ROWS ONLY"));
  }

  /**
   * Verifies PERCENT combined with WITH TIES retains the peers of the last
   * retained row: 10 percent yields the four leading carb=1 rows, which extend to
   * the whole seven-row group.
   *
   * @param sql
   *          the query to execute
   * @param expectedRows
   *          the expected row count
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROWS WITH TIES | 7",
      "SELECT carb FROM mtcars ORDER BY carb FETCH NEXT 1 PERCENT ROWS WITH TIES | 7",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 50 PERCENT ROW WITH TIES | 17"
  })
  void fetchPercentWithTiesRetainsPeers(String sql, int expectedRows) throws SQLException {
    assertEquals(expectedRows, countRows(sql), sql);
  }

  /**
   * Verifies the issue's second reproduction: grouped output with WITH TIES
   * retains every group tied with the last retained row.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void aggregateFetchWithTiesRetainsPeerGroups() throws SQLException {
    List<String> rows = collectRows(
        "SELECT carb, COUNT(*) FROM mtcars GROUP BY carb " + "ORDER BY COUNT(*) DESC FETCH FIRST 1 ROWS WITH TIES");
    Collections.sort(rows);
    assertEquals(List.of("2|10", "4|10"), rows);
  }

  /**
   * Verifies the issue's fourth reproduction: a PERCENT FETCH bounds the grouped
   * output by the group cardinality.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void aggregateFetchPercentBoundsGroupCount() throws SQLException {
    assertEquals(List.of("1|7", "2|10", "3|3"), collectRows(
        "SELECT carb, COUNT(*) FROM mtcars GROUP BY carb ORDER BY carb " + "FETCH FIRST 50 PERCENT ROWS ONLY"));
  }

  /**
   * Verifies a set-level WITH TIES retains the peers of the last retained row
   * across the branches.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void setOperationFetchWithTiesRetainsPeers() throws SQLException {
    assertEquals(14, countRows(
        "SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars " + "ORDER BY carb FETCH FIRST 2 ROWS WITH TIES"));
  }

  /**
   * Verifies a set-level PERCENT FETCH bounds the combined result.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void setOperationFetchPercentBoundsCardinality() throws SQLException {
    assertEquals(32, countRows("SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars "
        + "ORDER BY carb FETCH FIRST 50 PERCENT ROWS ONLY"));
  }

  /**
   * Verifies a FETCH on a parenthesized branch applies to that branch, not to the
   * set operation.
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void parenthesizedBranchFetchWithTiesAppliesToBranch() throws SQLException {
    assertEquals(39, countRows(
        "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) " + "UNION ALL SELECT carb FROM mtcars"));
  }

  /**
   * Verifies set operations over a VALUES branch: the trailing FETCH belongs to
   * the set operation once planning normalizes it, so WITH TIES and PERCENT apply
   * at set level rather than being rejected as VALUES options.
   *
   * @param sql
   *          the query to execute
   * @param expectedRows
   *          the expected row count
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT 1 UNION ALL VALUES (2),(3) FETCH FIRST 50 PERCENT ROWS ONLY | 2",
      "SELECT 1 UNION ALL VALUES (2),(3) ORDER BY 1 FETCH FIRST 1 ROWS WITH TIES | 1",
      "SELECT 1 UNION ALL VALUES (2),(3) ORDER BY 1 OFFSET 1 FETCH FIRST 1 ROWS WITH TIES | 1"
  })
  void setOperationFetchOverValuesBranch(String sql, int expectedRows) throws SQLException {
    assertEquals(expectedRows, countRows(sql), sql);
  }

  /**
   * Verifies a LIMIT written after the set-level FETCH is applied as a hard cap
   * on the final result: the Manticore parser keeps the trailing clause that
   * JSqlParser 5.4 dropped (#758, JSQLParser/JSqlParser#3037).
   *
   * @throws SQLException
   *           if the query fails
   */
  @Test
  void trailingLimitAfterSetFetchCapsTheResult() throws SQLException {
    assertEquals(3, countRows("SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars "
        + "ORDER BY carb FETCH FIRST 5 ROWS ONLY LIMIT 3"));
  }

  /**
   * Verifies Syntax Rule 32: WITH TIES requires an ORDER BY clause in the same
   * query expression, rejected with SQLState 42000 at preparation.
   *
   * @param sql
   *          the query to prepare
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars FETCH FIRST 1 ROWS WITH TIES",
      "SELECT 1 UNION ALL SELECT 2 FETCH FIRST 1 ROWS WITH TIES",
      "SELECT * FROM (SELECT carb FROM mtcars FETCH FIRST 1 ROWS WITH TIES) t",
      "SELECT 1 UNION ALL VALUES (2),(3) FETCH FIRST 1 ROWS WITH TIES",
      "SELECT carb FROM mtcars GROUP BY carb HAVING COUNT(*) > "
          + "(SELECT COUNT(*) FROM mtcars FETCH FIRST 1 ROWS WITH TIES)"
  })
  void fetchWithTiesWithoutOrderByIsRejected(String sql) throws SQLException {
    try (Connection connection = connect()) {
      SQLException failure = assertThrows(SQLException.class, () -> connection.prepareStatement(sql), sql);
      assertEquals("42000", failure.getSQLState(), sql);
    }
  }

  /**
   * Verifies the options execute in nested shapes whose row limits are planned
   * with the enclosing query: derived tables, CTEs, LATERAL subqueries, and
   * recursive CTEs.
   *
   * @param sql
   *          the query to execute
   * @param expectedRows
   *          the expected row count
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT * FROM (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) t | 7",
      "WITH c AS (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROWS ONLY) SELECT * FROM c | 4",
      "SELECT m.carb FROM mtcars m, LATERAL (SELECT carb AS c FROM mtcars x "
          + "WHERE x.carb = m.carb ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) l | 260",
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) "
          + "SELECT n FROM r ORDER BY n FETCH FIRST 1 ROWS WITH TIES | 1"
  })
  void nestedFetchOptionsExecute(String sql, int expectedRows) throws SQLException {
    assertEquals(expectedRows, countRows(sql), sql);
  }

  /**
   * Verifies the options execute inside subqueries: IN, EXISTS, ALL, guarded
   * predicates, CASE expressions, and nested HAVING subqueries (#378, #641).
   *
   * @param sql
   *          the query to execute
   * @param expectedRows
   *          the expected row count
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT carb FROM mtcars WHERE carb IN "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES) | 7",
      "SELECT carb FROM mtcars WHERE carb IN "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 50 PERCENT ROWS ONLY) | 17",
      "SELECT carb FROM mtcars WHERE EXISTS "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES) | 32",
      "SELECT carb FROM mtcars WHERE carb > ALL "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES) | 25",
      "SELECT carb FROM mtcars WHERE carb > 100 AND carb IN "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) | 0",
      "SELECT carb FROM mtcars WHERE carb > 100 AND EXISTS "
          + "(SELECT 1 FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROWS ONLY) | 0",
      "SELECT CASE WHEN carb > 100 THEN "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) END FROM mtcars | 32",
      "SELECT carb FROM mtcars GROUP BY carb HAVING COUNT(*) > (SELECT COUNT(*) FROM mtcars "
          + "WHERE carb IN (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES)) | 2"
  })
  void subqueryFetchOptionsExecute(String sql, int expectedRows) throws SQLException {
    assertEquals(expectedRows, countRows(sql), sql);
  }

  /**
   * Verifies a scalar subquery whose WITH TIES retains more than one row is a
   * cardinality violation (SQLState 21000) rather than a silent single value.
   *
   * @param sql
   *          the query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars WHERE carb > " + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES)",
      "SELECT (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES) AS x FROM mtcars LIMIT 1"
  })
  void scalarSubqueryWithPeerRowsIsCardinalityViolation(String sql) throws SQLException {
    try (Connection connection = connect(); Statement statement = connection.createStatement()) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (ResultSet rows = statement.executeQuery(sql)) {
          while (rows.next()) {
            // Reading the column evaluates the scalar projection.
            rows.getString(1);
          }
        }
      }, sql);
      assertEquals("21000", failure.getSQLState(), sql);
    }
  }

  /**
   * Verifies WITH TIES inside a scalar subquery of HAVING is applied before the
   * scalar cardinality check: the seven retained peers make the scalar fail.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void havingScalarSubqueryWithPeersIsCardinalityViolation() throws SQLException {
    String sql = "SELECT carb FROM mtcars GROUP BY carb HAVING COUNT(*) > "
        + "(SELECT carb FROM mtcars WHERE carb = 1 ORDER BY carb FETCH FIRST 1 ROWS WITH TIES)";
    try (Connection connection = connect(); Statement statement = connection.createStatement()) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (ResultSet rows = statement.executeQuery(sql)) {
          while (rows.next()) {
            // Reading the column evaluates the aggregate query.
            rows.getString(1);
          }
        }
      }, sql);
      assertEquals("21000", failure.getSQLState(), sql);
    }
  }

  /**
   * Opens a connection to the shared Parquet fixtures.
   *
   * @return the fixture connection
   * @throws SQLException
   *           if connection setup fails
   */
  private static Connection connect() throws SQLException {
    return DriverManager.getConnection("jdbc:jparq:" + fixtureDir.toAbsolutePath());
  }

  /**
   * Asserts that WITH TIES or PERCENT on a VALUES query is rejected with SQLState
   * 0A000 at preparation and at execution; row limiting on VALUES remains tracked
   * in #754.
   *
   * @param sql
   *          the query to check
   * @throws SQLException
   *           if connection setup fails
   */
  private void assertRejectedWithZeroA000(String sql) throws SQLException {
    try (Connection connection = connect()) {
      SQLFeatureNotSupportedException prepared = assertThrows(SQLFeatureNotSupportedException.class,
          () -> connection.prepareStatement(sql), sql);
      assertEquals("0A000", prepared.getSQLState(), sql);
      try (Statement statement = connection.createStatement()) {
        SQLFeatureNotSupportedException executed = assertThrows(SQLFeatureNotSupportedException.class,
            () -> statement.executeQuery(sql), sql);
        assertEquals("0A000", executed.getSQLState(), sql);
      }
    }
  }

  /**
   * Verifies both options are rejected on standalone VALUES queries, top-level
   * and nested in an IN subquery or a CTE (#378; the ROWS ONLY gap for top-level
   * VALUES remains tracked in #754).
   *
   * @param sql
   *          the VALUES query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "VALUES (1),(1),(2) ORDER BY 1 FETCH FIRST 1 ROWS WITH TIES",
      "VALUES (1),(1),(2) ORDER BY 1 FETCH FIRST 10 PERCENT ROWS ONLY",
      "SELECT carb FROM mtcars WHERE carb IN (VALUES (1),(2) FETCH FIRST 1 ROWS WITH TIES) ORDER BY carb",
      "WITH v(x) AS (VALUES (1),(2),(3) FETCH FIRST 1 ROWS WITH TIES) SELECT x FROM v"
  })
  void valuesFetchOptionsAreRejected(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies that FETCH row-count parameters on VALUES queries are registered
   * during preparation and classified when the bound value is rendered, like the
   * row-count parameters of every other query scope: an invalid count is rejected
   * instead of silently returning all rows (7.13 GR 7 c). The literal form
   * remains ignored on top-level VALUES until #754 teaches planning about its row
   * limits.
   *
   * @param sql
   *          the parameterized VALUES query
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "VALUES (1),(2) FETCH FIRST ? ROWS ONLY",
      "SELECT carb FROM mtcars WHERE carb IN (VALUES (1),(2) FETCH FIRST ? ROWS ONLY)"
  })
  void valuesFetchRowCountParameterIsRejectedWhenNegative(String sql) throws SQLException {
    try (Connection connection = connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setInt(1, -1);
      SQLDataException failure = assertThrows(SQLDataException.class, statement::executeQuery, sql);
      assertEquals("2201W", failure.getSQLState(), sql);
    }
  }

  /**
   * Verifies that non-numeric FETCH row-count text on a VALUES query is
   * classified as a data error, matching the treatment of row-count parameters
   * everywhere else.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void valuesFetchRowCountParameterRejectsNonNumericText() throws SQLException {
    String sql = "VALUES (1),(2) FETCH FIRST ? ROWS ONLY";
    try (Connection connection = connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setString(1, "abc");
      SQLDataException failure = assertThrows(SQLDataException.class, statement::executeQuery, sql);
      assertEquals("22018", failure.getSQLState(), sql);
    }
  }

  /**
   * Verifies both options prepare with a bound FETCH parameter, so the clause is
   * recognized statically instead of being rejected or deferred to execution
   * (#378).
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void fetchOptionsWithBoundParametersPrepare() throws SQLException {
    try (Connection connection = connect()) {
      assertNotNull(connection.prepareStatement("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ? ROWS WITH TIES"));
      assertNotNull(
          connection.prepareStatement("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ? PERCENT ROWS ONLY"));
    }
  }

  /**
   * Verifies the PERCENT parameter accepts numeric text, a negative decimal, and
   * classifies invalid text and negative or NULL values (7.13 GR 7 c).
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void fetchPercentParameterVariants() throws SQLException {
    String sql = "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ? PERCENT ROWS ONLY";
    assertEquals(4, executeWithParameter(sql, "12.5"), sql);
    assertEquals(8, executeWithParameter(sql, "25"), sql);
    assertEquals(0, executeWithParameter(sql, "0"), sql);
    assertEquals("22018", executeWithParameterError(sql, "abc"), sql);
    assertEquals("2201W", executeWithParameterError(sql, "-1"), sql);
    assertEquals("2201W", executeWithParameterError(sql, new BigDecimal("-1")), sql);
    assertEquals("2201W", executeWithParameterError(sql, null), sql);
  }

  /**
   * Verifies extreme FETCH PERCENT parameters clamp to the engine bounds before
   * rendering instead of expanding the exponent into a huge literal: values above
   * 100 retain the full result, tiny positive values retain a single row, and
   * zeros of any scale retain no rows, because clamping does not change the
   * computed window and rendering a zero with an extreme exponent would expand it
   * into a huge digit string.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void fetchPercentParameterClampsExtremeExponents() throws SQLException {
    String sql = "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ? PERCENT ROWS ONLY";
    assertEquals(32, executeWithParameter(sql, "1e99999999"), sql);
    assertEquals(32, executeWithParameter(sql, new BigDecimal("1E+99999999")), sql);
    assertEquals(1, executeWithParameter(sql, "1e-99999999"), sql);
    assertEquals(1, executeWithParameter(sql, new BigDecimal("1E-99999999")), sql);
    assertEquals(0, executeWithParameter(sql, "0E-99999999"), sql);
    assertEquals(0, executeWithParameter(sql, new BigDecimal("0E-99999999")), sql);
  }

  /**
   * Verifies a bound FETCH row count with WITH TIES executes when the bound value
   * is valid and is classified when it is negative.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void fetchRowCountParameterWithTiesExecutesWhenBound() throws SQLException {
    String sql = "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ? ROWS WITH TIES";
    assertEquals(7, executeWithParameter(sql, 1), sql);
    assertEquals("2201W", executeWithParameterError(sql, -1), sql);
  }

  /**
   * Verifies the options execute in query shapes that change how the row limit
   * interacts with the result: LIMIT combined with FETCH acts as a hard cap on
   * the final window, and OFFSET combines with FETCH NEXT.
   *
   * @param sql
   *          the query to execute
   * @param expectedRows
   *          the expected row count
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT carb FROM mtcars ORDER BY carb LIMIT 2 FETCH FIRST 50 PERCENT ROWS ONLY | 2",
      "SELECT carb FROM mtcars ORDER BY carb LIMIT 10 FETCH FIRST 10 PERCENT ROWS ONLY | 4",
      "SELECT carb FROM mtcars ORDER BY carb LIMIT 5 FETCH FIRST 1 ROWS WITH TIES | 5",
      "SELECT carb FROM mtcars ORDER BY carb LIMIT 10 FETCH FIRST 1 ROWS WITH TIES | 7",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES LIMIT 3 | 3",
      "SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars"
          + " ORDER BY carb LIMIT 3 FETCH FIRST 1 ROWS WITH TIES | 3",
      "SELECT carb, COUNT(*) AS c FROM mtcars GROUP BY carb ORDER BY c DESC"
          + " FETCH FIRST 1 ROWS WITH TIES LIMIT 1 | 1",
      "SELECT carb FROM mtcars ORDER BY carb OFFSET 1 ROWS FETCH NEXT 1 ROWS WITH TIES | 6"
  })
  void limitCombinedWithFetchWindow(String sql, int expectedRows) throws SQLException {
    assertEquals(expectedRows, countRows(sql), sql);
  }

  /**
   * Verifies the options execute on DISTINCT output, where GR 7 operates on the
   * table DISTINCT produces.
   *
   * @param sql
   *          the query to execute
   * @param expectedRows
   *          the expected row count
   * @throws SQLException
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "SELECT DISTINCT carb FROM mtcars ORDER BY carb FETCH FIRST 50 PERCENT ROWS ONLY | 3",
      "SELECT DISTINCT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES | 1"
  })
  void distinctCombinedWithFetchWindow(String sql, int expectedRows) throws SQLException {
    assertEquals(expectedRows, countRows(sql), sql);
  }

  /**
   * Verifies the options execute inside subqueries under both predicate pushdown
   * settings, so the result does not depend on whether a guard would keep the
   * subquery from executing (#378, #641).
   *
   * @param predicate
   *          the predicatePushdown connection property value
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void fetchOptionsDoNotDependOnPredicatePushdown(boolean predicate) throws SQLException {
    String sql = "SELECT carb FROM mtcars WHERE carb IN "
        + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES)";
    String url = "jdbc:jparq:" + fixtureDir.toAbsolutePath() + "?predicatePushdown=" + predicate;
    assertEquals(7, countRows(url, sql), sql);
  }

  /**
   * Counts the rows a query returns.
   *
   * @param sql
   *          the query to execute
   * @return the row count
   * @throws SQLException
   *           if the query fails
   */
  private static int countRows(String sql) throws SQLException {
    return countRows("jdbc:jparq:" + fixtureDir.toAbsolutePath(), sql);
  }

  /**
   * Counts the rows a query returns on the given connection URL.
   *
   * @param url
   *          the JDBC URL
   * @param sql
   *          the query to execute
   * @return the row count
   * @throws SQLException
   *           if the query fails
   */
  private static int countRows(String url, String sql) throws SQLException {
    try (Connection connection = DriverManager.getConnection(url);
        Statement statement = connection.createStatement();
        ResultSet rows = statement.executeQuery(sql)) {
      int count = 0;
      while (rows.next()) {
        count++;
      }
      return count;
    }
  }

  /**
   * Collects each row of a query as its column values joined with a vertical bar.
   *
   * @param sql
   *          the query to execute
   * @return the collected rows in result order
   * @throws SQLException
   *           if the query fails
   */
  private static List<String> collectRows(String sql) throws SQLException {
    try (Connection connection = connect();
        Statement statement = connection.createStatement();
        ResultSet rows = statement.executeQuery(sql)) {
      List<String> output = new ArrayList<>();
      int columns = rows.getMetaData().getColumnCount();
      while (rows.next()) {
        StringBuilder line = new StringBuilder();
        for (int index = 1; index <= columns; index++) {
          if (index > 1) {
            line.append('|');
          }
          line.append(rows.getString(index));
        }
        output.add(line.toString());
      }
      return output;
    }
  }

  /**
   * Executes a parameterized FETCH query and returns its row count.
   *
   * @param sql
   *          the query to execute
   * @param value
   *          the parameter value, or {@code null} for SQL NULL
   * @return the row count
   * @throws SQLException
   *           if the query fails
   */
  private static int executeWithParameter(String sql, Object value) throws SQLException {
    try (Connection connection = connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
      bindParameter(statement, value);
      try (ResultSet rows = statement.executeQuery()) {
        int count = 0;
        while (rows.next()) {
          count++;
        }
        return count;
      }
    }
  }

  /**
   * Executes a parameterized FETCH query expected to fail and returns the
   * SQLState, or {@code null} when the query succeeded.
   *
   * @param sql
   *          the query to execute
   * @param value
   *          the parameter value, or {@code null} for SQL NULL
   * @return the SQLState of the failure, or {@code null}
   * @throws SQLException
   *           if connection setup fails
   */
  private static String executeWithParameterError(String sql, Object value) throws SQLException {
    try (Connection connection = connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
      bindParameter(statement, value);
      statement.executeQuery();
    } catch (SQLException failure) {
      return failure.getSQLState();
    }
    return null;
  }

  /**
   * Binds a FETCH row-count or PERCENT parameter by its Java type.
   *
   * @param statement
   *          the prepared statement
   * @param value
   *          the parameter value, or {@code null} for SQL NULL
   * @throws SQLException
   *           if binding fails
   */
  private static void bindParameter(PreparedStatement statement, Object value) throws SQLException {
    if (value == null) {
      statement.setNull(1, Types.DECIMAL);
    } else if (value instanceof String text) {
      statement.setString(1, text);
    } else if (value instanceof BigDecimal decimal) {
      statement.setBigDecimal(1, decimal);
    } else {
      statement.setInt(1, (Integer) value);
    }
  }
}