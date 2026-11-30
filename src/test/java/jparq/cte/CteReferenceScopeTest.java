package jparq.cte;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLNonTransientException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.JParqConnection;
import se.alipsa.jparq.JParqStatement;
import se.alipsa.jparq.engine.JSqlParserSupport;

/**
 * Verifies lexical scope and complete traversal when identifying CTE recursion.
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CteReferenceScopeTest {
  @TempDir
  Path directory;

  /**
   * Executes a query and collects its integer output.
   *
   * @param sql
   *          the query to execute
   * @return the first column's values
   * @throws SQLException
   *           if execution fails
   */
  private List<Integer> query(String sql) throws SQLException {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      List<Integer> values = new ArrayList<>();
      while (result.next()) {
        values.add(result.getInt(1));
      }
      return values;
    }
  }

  /**
   * Verifies that a body's own WITH shadows the outer declaration in all sources.
   *
   * @param body
   *          the body declaring its own c
   * @throws SQLException
   *           if execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "WITH c AS (SELECT 5 AS x) SELECT x FROM c", "SELECT x FROM (WITH c AS (SELECT 5 AS x) SELECT x FROM c) t",
      "SELECT x FROM (WITH c AS (SELECT 5 AS x) SELECT x FROM c) t UNION ALL SELECT 9 WHERE false"
  })
  void localDeclarationShadowsOuterCte(String body) throws SQLException {
    assertEquals(List.of(5), query("WITH c AS (" + body + ") SELECT x FROM c"));
    assertEquals(List.of(5), query("WITH RECURSIVE c AS (" + body + ") SELECT x FROM c"));
  }

  /**
   * Verifies that a shadowed UNION branch runs once, preventing endless
   * iteration.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void shadowedUnionBranchDoesNotIterate() throws SQLException {
    String body = "c AS (SELECT 1 AS x UNION ALL (WITH c AS (SELECT 5 AS x) SELECT x FROM c)) SELECT x FROM c";
    assertEquals(List.of(1, 5), query("WITH " + body));
    assertEquals(List.of(1, 5), query("WITH RECURSIVE " + body));
  }

  /**
   * Verifies that every expression and source location reports plain WITH
   * self-reference.
   *
   * @param body
   *          a body referencing c
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT 1 AS x WHERE 1 = ANY (SELECT 1 FROM c)", "SELECT 1 AS x WHERE 1 = ALL (SELECT 1 FROM c)",
      "SELECT 1 AS x FROM ((SELECT 1 AS k) a JOIN c b ON true)",
      "SELECT 1 AS x WHERE EXISTS (SELECT 1 FROM ((SELECT 1 AS k) a JOIN (SELECT 1 AS k) b"
          + " ON a.k IN (SELECT 1 FROM c)))",
      "SELECT 1 AS x WHERE EXISTS (SELECT 1 UNION SELECT 2 ORDER BY (SELECT 1 FROM c))",
      "SELECT 1 AS x WHERE EXISTS (SELECT 1 UNION SELECT 2 OFFSET (SELECT 1 FROM c) ROWS)",
      "SELECT 1 AS x WHERE EXISTS (SELECT 1 UNION SELECT 2 FETCH FIRST (SELECT 1 FROM c) ROWS ONLY)",
      "SELECT 1 AS x WHERE EXISTS (VALUES ((SELECT 1 FROM c)))"
  })
  void plainWithDetectsReferencesThroughoutBody(String body) {
    SQLException failure = assertThrows(SQLException.class, () -> query("WITH c AS (" + body + ") SELECT x FROM c"));
    assertTrue(failure.getMessage().contains("WITH RECURSIVE"), failure::getMessage);
  }

  /**
   * Preserves the self-reference diagnostic through expression subquery wrapping.
   *
   * @param sql
   *          a query containing a non-recursive self-referencing CTE
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT (WITH c AS (SELECT 1 AS x FROM c) SELECT x FROM c)",
      "SELECT 1 WHERE EXISTS (WITH c AS (SELECT 1 AS x FROM c) SELECT x FROM c)",
      "SELECT 1 WHERE 1 IN (WITH c AS (SELECT 1 AS x FROM c) SELECT x FROM c)",
      "SELECT (WITH c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 3) SELECT MAX(x) FROM c)"
  })
  void plainWithSubqueryRetainsSelfReferenceDiagnostic(String sql) {
    SQLException failure = assertThrows(SQLException.class, () -> query(sql));
    assertEquals("42000", failure.getSQLState());
    assertTrue(failure.getMessage().contains("CTE 'c' references itself"), failure::getMessage);
    assertTrue(failure.getMessage().contains("WITH RECURSIVE"), failure::getMessage);
  }

  /**
   * Verifies valid recursion with a source in a parenthesized join group.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void recursiveReferenceInsideJoinGroupIterates() throws SQLException {
    assertEquals(List.of(1, 2, 3), query("""
        WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL
          SELECT r.n + 1 FROM ((SELECT 1 AS k) a JOIN r ON true) WHERE r.n < 3)
        SELECT n FROM r
        """));
  }

  /**
   * Verifies that expression subqueries cannot supply recursive references.
   *
   * @param predicate
   *          the recursive term's predicate
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "(SELECT COUNT(*) FROM c) = 0", "EXISTS (SELECT 1 FROM c)", "1 IN (SELECT x FROM c)", "1 = ANY (SELECT x FROM c)",
      "1 = ALL (SELECT x FROM c)", "EXISTS (SELECT 1 FROM c UNION SELECT 2 ORDER BY 1)"
  })
  void recursiveExpressionSubqueryIsRejected(String predicate) {
    SQLException failure = assertThrows(SQLException.class,
        () -> query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT 2 WHERE " + predicate + ") SELECT x FROM c"));
    assertTrue(failure.getMessage().contains("expression subquery"), failure::getMessage);
    assertEquals("42000", failure.getSQLState());
  }

  /**
   * Verifies that ambiguity and catalog I/O failures retain their diagnostics.
   *
   * @param state
   *          the original failure classification
   * @throws SQLException
   *           if the connection cannot be opened
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "42702", "HY000"
  })
  void unrelatedLookupFailureIsNotReportedAsSelfReference(String state) throws SQLException {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      JParqConnection faulty = spy((JParqConnection) connection);
      doThrow(new SQLNonTransientException("Catalog lookup failed", state)).when(faulty).resolveTable(null, "c");
      try (var statement = new JParqStatement(faulty)) {
        SQLException failure = assertThrows(SQLException.class,
            () -> statement.executeQuery("WITH c AS (SELECT x FROM c) SELECT x FROM c"));
        assertTrue(failure.getMessage().contains("Catalog lookup failed"), failure::getMessage);
        assertFalse(failure.getMessage().contains("references itself"), failure::getMessage);
        assertEquals(state, failure.getSQLState());
      }
    }
  }

  /**
   * Ensures correlated CTE evaluation reuses parsing after the first outer row.
   * Counts parser calls so the regression check does not depend on timing.
   *
   * @throws Exception
   *           if fixture lookup or execution fails
   */
  @Test
  void correlatedCteDoesNotReparseForEveryOuterRow() throws Exception {
    Path fixtures = Path.of(getClass().getResource("/mtcars.parquet").toURI()).getParent();
    AtomicInteger parses = new AtomicInteger();
    try (var parser = mockStatic(JSqlParserSupport.class, CALLS_REAL_METHODS)) {
      parser.when(() -> JSqlParserSupport.parseStatement(anyString())).thenAnswer(invocation -> {
        parses.incrementAndGet();
        return invocation.callRealMethod();
      });
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + fixtures);
          var statement = connection.prepareStatement("""
              SELECT (WITH c AS (SELECT 1 AS x), d AS (SELECT x FROM c)
                SELECT x + m.cyl FROM d), m.cyl FROM mtcars m
              """);
          var result = statement.executeQuery()) {
        assertTrue(result.next());
        assertEquals(result.getInt(2) + 1, result.getInt(1));
        int firstRowParses = parses.get();
        assertTrue(firstRowParses > 0, "The parser counter must include initial preparation");
        int rows = 1;
        while (result.next()) {
          assertEquals(result.getInt(2) + 1, result.getInt(1));
          rows++;
        }
        assertEquals(32, rows);
        assertEquals(firstRowParses, parses.get(), "Later outer rows must reuse the parsed CTE plans");
      }
    }
  }
}
