package jparq;

import static jparq.support.QueryTestSupport.rows;
import static jparq.support.QueryTestSupport.writeIntegerFixture;
import static jparq.support.QueryTestSupport.writePairFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLSyntaxErrorException;
import java.util.List;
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
