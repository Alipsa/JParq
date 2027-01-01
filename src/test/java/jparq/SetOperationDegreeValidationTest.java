package jparq;

import static jparq.support.QueryTestSupport.rows;
import static jparq.support.QueryTestSupport.writeIntegerFixture;
import static jparq.support.QueryTestSupport.writePairFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLSyntaxErrorException;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Verifies that set operation operand degree mismatches fail with SQLState
 * 42000 (ISO/IEC 9075-2 7.13 &lt;query expression&gt; SR 17 b) at preparation
 * time, including inside subqueries that execution never evaluates (issue 392).
 */
class SetOperationDegreeValidationTest {
  @TempDir
  Path directory;

  /**
   * Rejects mismatched top-level UNION, INTERSECT, and EXCEPT branches at prepare
   * time in every pushdown mode and for both Statement and PreparedStatement.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsTopLevelDegreeMismatch(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String operator : List.of("UNION", "UNION ALL", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL")) {
        for (String sql : List.of("SELECT n FROM o " + operator + " SELECT n, n FROM o",
            "SELECT n, n FROM o " + operator + " SELECT n FROM o")) {
          assertPrepareFailure(connection, sql);
          var direct = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, false), sql);
          assertEquals("42000", direct.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Rejects set operation degree mismatches inside predicate subqueries that a
   * false filter, pushdown, or short-circuit OR never evaluates.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsUnevaluatedPredicateSubqueries(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    writePairFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    List<String> subqueries = List.of("SELECT n FROM o UNION SELECT n, n FROM o",
        "SELECT n FROM o UNION ALL SELECT n, n FROM o", "SELECT n FROM o INTERSECT SELECT n, n FROM o",
        "SELECT n FROM o EXCEPT SELECT n, n FROM o",
        "(SELECT n FROM o UNION SELECT n FROM o) UNION (SELECT n FROM o UNION SELECT n, n FROM o)",
        "SELECT n FROM o UNION (SELECT n FROM o EXCEPT SELECT n, n FROM o)", "SELECT n FROM o UNION VALUES (1, 2)",
        "SELECT * FROM t UNION SELECT a FROM t", "SELECT a FROM t UNION SELECT * FROM t");
    try (var connection = DriverManager.getConnection(url)) {
      for (String subquery : subqueries) {
        for (String sql : List.of("SELECT n FROM o WHERE n = 99 AND n IN (" + subquery + ")",
            "SELECT n FROM o WHERE n = 99 AND EXISTS (" + subquery + ")",
            "SELECT n FROM o WHERE FALSE AND n NOT IN (" + subquery + ")",
            "SELECT n FROM o WHERE TRUE OR n IN (" + subquery + ")")) {
          assertPrepareFailure(connection, sql);
        }
      }
    }
  }

  /**
   * Rejects mismatches in derived tables, CTEs, set branch predicates, and
   * parameterized statements before execution starts.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void rejectsMismatchesAcrossNestedAndParameterizedScopes() throws Exception {
    writeIntegerFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String sql : List.of("SELECT * FROM (SELECT n FROM o UNION SELECT n, n FROM o) d",
          "WITH d AS (SELECT n FROM o UNION SELECT n, n FROM o) SELECT n FROM d",
          "SELECT n FROM o UNION SELECT n FROM o WHERE n IN (SELECT n FROM o UNION SELECT n, n FROM o)",
          "SELECT n FROM o WHERE ? = n AND n IN (SELECT n FROM o UNION SELECT n, n FROM o)",
          "SELECT n FROM o WHERE n = 99 AND EXISTS"
              + " (SELECT * FROM missing m UNION SELECT n FROM o UNION SELECT n, n FROM o)")) {
        assertPrepareFailure(connection, sql);
      }
    }
  }

  /**
   * Leaves unresolved wildcard operands alone when all known branch degrees
   * match.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void acceptsUnresolvedAndMatchingSetDegrees() throws Exception {
    writeIntegerFixture(directory);
    writePairFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      assertFalse(rows(connection, "SELECT n FROM o UNION SELECT n FROM o", true).isEmpty());
      assertEquals(3, rows(connection, "SELECT * FROM t UNION SELECT a, b FROM t", true).size());
      assertEquals(List.of(), rows(connection,
          "SELECT n FROM o WHERE n = 99 AND EXISTS (SELECT n, n FROM o UNION SELECT a, b FROM t)", true));
      assertFalse(
          rows(connection, "SELECT n FROM o WHERE n IN (SELECT n FROM o UNION SELECT n FROM o)", false).isEmpty());
      assertFalse(
          rows(connection, "SELECT n FROM o UNION (SELECT n FROM o INTERSECT SELECT n FROM o)", false).isEmpty());
    }
  }

  /**
   * In a non-recursive WITH, a CTE body does not see its own or later query names
   * (7.13 SR 3e), so a later CTE whose name matches a physical table must not
   * change the wildcard width inside an earlier CTE.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void respectsNonRecursiveCteScopesWithShadowedTableNames() throws Exception {
    writeIntegerFixture(directory);
    writePairFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      String topLevel = "WITH a AS (SELECT * FROM o UNION SELECT 9), o AS (SELECT 1 AS x, 2 AS y) SELECT * FROM a";
      for (boolean prepared : new boolean[]{
          true, false
      }) {
        List<List<Object>> result = rows(connection, topLevel, prepared);
        assertEquals(5, result.size(), topLevel);
        Set<Object> nonNull = new HashSet<>();
        for (List<Object> row : result) {
          if (row.get(0) != null) {
            nonNull.add(row.get(0));
          }
        }
        assertEquals(Set.of(1, 2, 3, 9), nonNull, topLevel);
        assertFalse(rows(connection, "SELECT n FROM o WHERE EXISTS (WITH a AS (SELECT * FROM o UNION SELECT 9),"
            + " o AS (SELECT 1 AS x, 2 AS y) SELECT * FROM a)", prepared).isEmpty());
      }
      try (var statement = connection.prepareStatement(
          "WITH a AS (SELECT * FROM t UNION SELECT 9, 9), t AS (SELECT 1 AS x) SELECT * FROM a WHERE ? = 1")) {
        statement.setInt(1, 1);
        try (var result = statement.executeQuery()) {
          int count = 0;
          while (result.next()) {
            count++;
          }
          assertEquals(4, count);
        }
      }
      assertPrepareFailure(connection,
          "WITH a AS (SELECT * FROM o UNION SELECT 1, 2), o AS (SELECT 1 AS x, 2 AS y) SELECT * FROM a");
    }
  }

  /**
   * In a potentially recursive WITH, the query name is in scope inside its own
   * body (7.13 SR 3f), so SELECT * on the recursive CTE must not resolve to a
   * same-named physical table of a different width.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void allowsRecursiveCteSelfWildcardWithParametersAndExists() throws Exception {
    writeIntegerFixture(directory);
    writePairFixture(directory);
    for (boolean pushdown : new boolean[]{
        true, false
    }) {
      String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + pushdown;
      try (var connection = DriverManager.getConnection(url)) {
        try (var statement = connection.prepareStatement("WITH RECURSIVE t AS (SELECT n AS a FROM o WHERE n = 1"
            + " UNION ALL SELECT * FROM t WHERE a < 0) SELECT * FROM t WHERE a = ?")) {
          statement.setInt(1, 1);
          try (var result = statement.executeQuery()) {
            int count = 0;
            while (result.next()) {
              assertEquals(1, result.getInt(1));
              count++;
            }
            assertEquals(2, count);
          }
        }
        String exists = "SELECT * FROM o WHERE EXISTS (WITH RECURSIVE t AS (SELECT n AS a FROM o WHERE n = 1"
            + " UNION ALL SELECT * FROM t WHERE a < 0) SELECT * FROM t)";
        assertEquals(5, rows(connection, exists, true).size());
        assertEquals(5, rows(connection, exists, false).size());
      }
    }
  }

  /**
   * A recursive branch referencing its own CTE has the CTE's common degree, so a
   * mismatch between the recursive CTE's result and another set branch fails with
   * SQLState 42000 at prepare time even inside predicates that never run (7.13 SR
   * 17 b). Matching outer branches remain accepted.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void rejectsMismatchNextToRecursiveCteInSkippedPredicates() throws Exception {
    writeIntegerFixture(directory);
    String cte = "WITH RECURSIVE r AS (SELECT n FROM o WHERE n = 1 UNION ALL SELECT * FROM r WHERE n < 0) ";
    String badSubquery = cte + "SELECT * FROM r UNION SELECT 1, 2";
    String goodSubquery = cte + "SELECT * FROM r UNION SELECT 9";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String sql : List.of("SELECT n FROM o WHERE n = 99 AND n IN (" + badSubquery + ")",
          "SELECT n FROM o WHERE FALSE AND EXISTS (" + badSubquery + ")",
          "SELECT n FROM o WHERE FALSE AND EXISTS (" + badSubquery + ") AND ? = 1")) {
        assertPrepareFailure(connection, sql);
        var direct = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, false), sql);
        assertEquals("42000", direct.getSQLState(), sql);
      }
      assertPrepareFailure(connection, "SELECT n FROM o WHERE n = ? AND n IN (" + badSubquery + ")");
      assertEquals(List.of(), rows(connection, "SELECT n FROM o WHERE n = 99 AND n IN (" + goodSubquery + ")", false));
      assertEquals(List.of(), rows(connection, "SELECT n FROM o WHERE FALSE AND EXISTS (" + goodSubquery + ")", true));
    }
  }

  /**
   * Resolves a wildcard set operand over a CTE in a parameterized statement and
   * still rejects a genuinely mismatched branch before parameters are bound.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void validatesWildcardCteSetBranchesWithParameters() throws Exception {
    writePairFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      try (var statement = connection
          .prepareStatement("WITH c AS (SELECT * FROM t) SELECT * FROM c WHERE a = ? UNION SELECT a, b FROM t")) {
        statement.setInt(1, 2);
        try (var result = statement.executeQuery()) {
          int count = 0;
          while (result.next()) {
            count++;
          }
          assertEquals(3, count);
        }
      }
      assertPrepareFailure(connection, "WITH c AS (SELECT * FROM t) SELECT * FROM c WHERE a = ? UNION SELECT a FROM t");
    }
  }

  /**
   * Verifies that a bare VALUES branch has degree 1 in set operations (7.3 GR 2,
   * 7.13 SR 17 b, issue #393), and that multi-column VALUES branches still fail
   * prepare-time degree validation with SQLState 42000.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void bareValuesSetOperationBranchesHaveUnitDegree() throws Exception {
    writeIntegerFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String sql : List.of("SELECT n FROM o UNION VALUES 1, 2", "VALUES 1, 2 UNION SELECT n FROM o")) {
        for (boolean prepared : List.of(true, false)) {
          Set<Object> actual = new HashSet<>();
          for (List<Object> row : rows(connection, sql, prepared)) {
            assertEquals(1, row.size(), sql);
            actual.add(row.get(0));
          }
          Set<Object> expected = new HashSet<>(List.of(1, 2, 3));
          expected.add(null);
          assertEquals(expected, actual, sql);
        }
      }
      for (String sql : List.of("SELECT n FROM o UNION VALUES (1, 2)", "VALUES (1, 2) UNION SELECT n FROM o")) {
        assertPrepareFailure(connection, sql);
        var error = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, false), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Keeps degree validation linear in chained CTE counts: each CTE body and set
   * operation node is resolved once per validation pass instead of re-expanding
   * exponentially for each reference.
   *
   * @throws Exception
   *           if connection creation fails
   */
  @Test
  void validatesDeepCteChainsWithinTimeLimit() throws Exception {
    writePairFixture(directory);
    StringBuilder sql = new StringBuilder("WITH c0 AS (SELECT * FROM t)");
    for (int i = 1; i <= 24; i++) {
      sql.append(", c").append(i).append(" AS (SELECT * FROM c").append(i - 1).append(" UNION SELECT * FROM c")
          .append(i - 1).append(')');
    }
    sql.append(" SELECT * FROM c24");
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
        try (var ignored = connection.prepareStatement(sql.toString())) {
          // Preparation alone exercises both degree validation passes.
        }
      });
    }
  }

  /**
   * Asserts that preparing the SQL fails with SQLSyntaxErrorException and
   * SQLState 42000, without executing the statement.
   *
   * @param connection
   *          open JDBC connection
   * @param sql
   *          SQL text expected to fail preparation
   */
  private static void assertPrepareFailure(Connection connection, String sql) {
    var error = assertThrows(SQLSyntaxErrorException.class, () -> {
      try (var ignored = connection.prepareStatement(sql)) {
        // Set operation degree mismatches must fail before execution.
      }
    }, sql);
    assertEquals("42000", error.getSQLState(), sql);
  }
}
