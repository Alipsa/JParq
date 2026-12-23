package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.JParqSql;

/** Tests for the SQL standard FETCH clause. */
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
   * Opens a connection to the shared Parquet fixtures.
   *
   * @return the fixture connection
   * @throws SQLException
   *           if connection setup fails
   */
  private Connection connect() throws SQLException {
    return DriverManager.getConnection("jdbc:jparq:" + fixtureDir.toAbsolutePath());
  }

  /**
   * Asserts that a FETCH option the engine does not implement is rejected with
   * SQLState 0A000 at preparation and at execution instead of being silently
   * ignored (#378).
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
   * Verifies the WITH TIES option is rejected in its FIRST/NEXT, singular/
   * plural, defaulted-count, and lower-case spellings (#378).
   *
   * @param sql
   *          the query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars ORDER BY carb DESC FETCH FIRST 1 ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb FETCH NEXT 1 ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROW WITH TIES",
      "select carb from mtcars order by carb desc fetch first 1 rows with ties"
  })
  void fetchWithTiesIsRejected(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies the PERCENT option is rejected with and without a preceding OFFSET,
   * combined with WITH TIES, and in lower-case spelling (#378).
   *
   * @param sql
   *          the query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROWS ONLY",
      "SELECT carb FROM mtcars ORDER BY carb OFFSET 2 ROWS FETCH FIRST 50 PERCENT ROWS ONLY",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROW WITH TIES",
      "select carb from mtcars order by carb fetch first 10 percent rows only"
  })
  void fetchPercentIsRejected(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies both options are rejected on grouped queries, which the issue
   * reported as returning wrong rows (#378).
   *
   * @param sql
   *          the aggregate query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb, COUNT(*) FROM mtcars GROUP BY carb ORDER BY COUNT(*) DESC FETCH FIRST 1 ROWS WITH TIES",
      "SELECT carb, COUNT(*) FROM mtcars GROUP BY carb ORDER BY carb FETCH FIRST 50 PERCENT ROWS ONLY"
  })
  void aggregateFetchOptionsAreRejected(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies both options are rejected on the trailing FETCH of a set operation,
   * on a parenthesized branch, and on a set with a VALUES branch (#378).
   *
   * @param sql
   *          the set-operation query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES",
      "SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 50 PERCENT ROWS ONLY",
      "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) UNION ALL SELECT carb FROM mtcars",
      "SELECT 1 UNION ALL VALUES (2),(3) FETCH FIRST 1 ROWS WITH TIES"
  })
  void setOperationFetchOptionsAreRejected(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies both options are rejected in derived tables, CTEs (including
   * recursive CTEs) and LATERAL subqueries, whose FETCH clauses are parsed during
   * preparation and reach the same extraction (#378).
   *
   * @param sql
   *          the nested query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT * FROM (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) t",
      "WITH c AS (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROWS ONLY) SELECT * FROM c",
      "SELECT m.carb FROM mtcars m, LATERAL (SELECT carb AS c FROM mtcars x "
          + "WHERE x.carb = m.carb ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) l",
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) "
          + "SELECT n FROM r ORDER BY n FETCH FIRST 1 ROWS WITH TIES"
  })
  void nestedFetchOptionsAreRejected(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies the options are rejected at preparation inside subqueries, even when
   * a data-dependent guard or the pushdown setting would keep the subquery from
   * ever executing (#378, #641).
   *
   * @param sql
   *          a query whose subquery carries an unsupported FETCH option
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars WHERE carb IN (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES)",
      "SELECT carb FROM mtcars WHERE carb IN "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 50 PERCENT ROWS ONLY)",
      "SELECT carb FROM mtcars WHERE EXISTS (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES)",
      "SELECT carb FROM mtcars WHERE carb > (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES)",
      "SELECT carb FROM mtcars WHERE carb > ALL "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES)",
      "SELECT carb FROM mtcars WHERE carb > 100 AND carb IN "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES)",
      "SELECT carb FROM mtcars WHERE carb > 100 AND EXISTS "
          + "(SELECT 1 FROM mtcars ORDER BY carb FETCH FIRST 10 PERCENT ROWS ONLY)",
      "SELECT CASE WHEN carb > 100 THEN "
          + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES) END FROM mtcars",
      "SELECT (SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 2 ROWS WITH TIES) AS x FROM mtcars LIMIT 1",
      "SELECT carb FROM mtcars GROUP BY carb "
          + "HAVING COUNT(*) > (SELECT COUNT(*) FROM mtcars FETCH FIRST 1 ROWS WITH TIES)"
  })
  void subqueryFetchOptionsAreRejectedAtPreparation(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies both options are rejected in query shapes that change how the row
   * limit interacts with the result: DISTINCT, window functions, LIMIT combined
   * with FETCH, and OFFSET with FETCH NEXT (#378).
   *
   * @param sql
   *          the query to execute
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT DISTINCT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES",
      "SELECT carb, ROW_NUMBER() OVER (ORDER BY carb) FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb LIMIT 5 FETCH FIRST 1 ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb OFFSET 1 ROWS FETCH NEXT 1 ROWS WITH TIES"
  })
  void fetchOptionsAcrossQueryShapesAreRejected(String sql) throws SQLException {
    assertRejectedWithZeroA000(sql);
  }

  /**
   * Verifies both options are rejected on VALUES queries, top-level and nested in
   * an IN subquery or a CTE, whose row-limit clauses the expression validation
   * now inspects like every other query scope (#378; the ROWS ONLY gap for
   * top-level VALUES remains tracked in #754).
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
   * Verifies the rejection does not depend on predicate pushdown: with the guard
   * false the subquery would never execute, yet preparation rejects it under both
   * settings (#378, #641).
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
  void subqueryRejectionDoesNotDependOnPushdown(boolean predicate) throws SQLException {
    String sql = "SELECT carb FROM mtcars WHERE carb > 100 AND carb IN "
        + "(SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 1 ROWS WITH TIES)";
    String url = "jdbc:jparq:" + fixtureDir.toAbsolutePath() + "?predicatePushdown=" + predicate;
    try (Connection connection = DriverManager.getConnection(url)) {
      SQLFeatureNotSupportedException failure = assertThrows(SQLFeatureNotSupportedException.class,
          () -> connection.prepareStatement(sql));
      assertEquals("0A000", failure.getSQLState());
    }
  }

  /**
   * Verifies the options are rejected statically, so a FETCH count supplied as a
   * bound parameter does not defer the failure to execution (#378).
   *
   * @param sql
   *          the parameterized query to prepare
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ? ROWS WITH TIES",
      "SELECT carb FROM mtcars ORDER BY carb FETCH FIRST ? PERCENT ROWS ONLY"
  })
  void fetchOptionsWithBoundParametersAreRejected(String sql) throws SQLException {
    try (Connection connection = connect()) {
      SQLFeatureNotSupportedException failure = assertThrows(SQLFeatureNotSupportedException.class,
          () -> connection.prepareStatement(sql), sql);
      assertEquals("0A000", failure.getSQLState(), sql);
    }
  }
}
