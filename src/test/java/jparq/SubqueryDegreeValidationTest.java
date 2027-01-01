package jparq;

import static jparq.support.QueryTestSupport.rows;
import static jparq.support.QueryTestSupport.writeEmptyIntegerFixture;
import static jparq.support.QueryTestSupport.writeIntegerFixture;
import static jparq.support.QueryTestSupport.writeNestedArrayFixture;
import static jparq.support.QueryTestSupport.writePairFixture;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.SqlParser;
import se.alipsa.jparq.engine.SubqueryDegreeValidation;

/**
 * Verifies single-column cardinality for scalar subqueries (issues 259, 386,
 * and 387).
 */
class SubqueryDegreeValidationTest {
  @TempDir
  Path directory;

  /**
   * Rejects extra columns before interpreting empty, NULL, or matching results.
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
  void rejectsMultipleColumns(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String subquery : List.of("SELECT i.n, i.n FROM o i", "SELECT i.n, i.n FROM o i WHERE i.n > 10",
          "SELECT i.n, i.n FROM o i WHERE i.n IS NULL", "SELECT i.n, i.n FROM o i WHERE i.n = o.n",
          "SELECT i.n, i.n FROM o i WHERE i.n = o.n AND i.n > 10", "SELECT * FROM (SELECT 1 AS a, 2 AS b) t")) {
        for (String operator : List.of("IN", "NOT IN", "= ANY", "= SOME", "= ALL")) {
          String condition = "n " + operator + " (" + subquery + ")";
          for (String clause : List.of(" WHERE ", " GROUP BY n HAVING ")) {
            String sql = "SELECT n FROM o" + clause + condition;
            for (boolean prepared : List.of(true, false)) {
              var error = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, prepared), sql);
              assertEquals("42000", error.getSQLState(), sql);
              assertTrue(error.getMessage().contains("exactly one column"), error.getMessage());
            }
          }
        }
      }
    }
  }

  /**
   * Rejects invalid degrees during preparation even if no predicate is evaluated.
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
  void rejectsUnevaluatedSubqueries(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String subquery : List.of("SELECT n, n FROM o", "SELECT i.n, o.n FROM o i WHERE i.n = o.n",
          "SELECT * FROM (SELECT n, n FROM o) t", "SELECT t.* FROM (SELECT n, n FROM o) t",
          "WITH t AS (SELECT n, n FROM o) SELECT * FROM t", "SELECT * FROM o a CROSS JOIN o b",
          "SELECT n, n FROM o UNION ALL SELECT n, n FROM o", "SELECT n FROM o WHERE n IN (SELECT n, n FROM o)",
          "SELECT n FROM (SELECT n FROM o WHERE n IN (SELECT n, n FROM o)) t", "VALUES (1, 2), (3, 4)",
          "SELECT * FROM (VALUES (1, 2), (3, 4)) t", "SELECT a.*, b.* FROM (o a JOIN o b ON a.n = b.n)")) {
        for (String operator : List.of("IN", "NOT IN", "= ANY", "= SOME", "= ALL")) {
          String condition = "n " + operator + " (" + subquery + ")";
          for (String sql : List.of("SELECT n FROM o WHERE n = 99 AND " + condition,
              "SELECT n FROM o WHERE FALSE AND " + condition, "SELECT n FROM o WHERE TRUE OR " + condition,
              "SELECT n FROM o WHERE n > 10 GROUP BY n HAVING " + condition,
              "SELECT n FROM o GROUP BY n HAVING TRUE OR " + condition)) {
            var error = assertThrows(SQLSyntaxErrorException.class, () -> {
              try (var ignored = connection.prepareStatement(sql)) {
                // Degree validation must fail before any statement is executed.
              }
            }, sql);
            assertEquals("42000", error.getSQLState(), sql);
            assertTrue(error.getMessage().contains("exactly one column"), error.getMessage());
          }
        }
      }
      assertEquals(List.of(), rows(connection, "SELECT n FROM o WHERE n = 99 AND n IN (SELECT 1 / 0)", false));
      for (String subquery : List.of("SELECT a.* FROM o a CROSS JOIN o b", "SELECT * FROM o a JOIN o b USING(n)",
          "WITH t(x) AS (SELECT n FROM o) SELECT * FROM t", "VALUES (1), (2)",
          "SELECT a.* FROM (o a JOIN o b ON a.n = b.n)")) {
        assertEquals(List.of(), rows(connection, "SELECT n FROM o WHERE n = 99 AND n IN (" + subquery + ")", false));
      }
    }
  }

  /**
   * Rejects invalid scalar subquery degrees in comparison operands and other
   * scalar positions before data or pushdown can skip their evaluation (issue
   * 387).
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
  void rejectsUnevaluatedScalarSubqueries(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String subquery : List.of("SELECT n, n FROM o", "SELECT i.n, o.n FROM o i WHERE i.n = o.n",
          "SELECT * FROM (SELECT n, n FROM o) t", "VALUES (1, 2), (3, 4)")) {
        for (String operator : List.of("=", "<>", ">")) {
          for (String sql : List.of("SELECT n FROM o WHERE n = 99 AND n " + operator + " (" + subquery + ")",
              "SELECT n FROM o WHERE FALSE AND n " + operator + " (" + subquery + ")",
              "SELECT n FROM o WHERE TRUE OR n " + operator + " (" + subquery + ")",
              "SELECT n FROM o WHERE n = 99 AND (" + subquery + ") " + operator + " n",
              "SELECT n FROM o WHERE n > 10 GROUP BY n HAVING n " + operator + " (" + subquery + ")",
              "SELECT n FROM o GROUP BY n HAVING TRUE OR n " + operator + " (" + subquery + ")")) {
            assertPrepareRejectsDegree(connection, sql);
          }
        }
        for (String sql : List.of("SELECT (" + subquery + ") FROM o WHERE FALSE",
            "SELECT CASE WHEN n = 99 THEN (" + subquery + ") ELSE 0 END FROM o",
            "SELECT n + (" + subquery + ") FROM o WHERE n = 99", "SELECT ABS((" + subquery + ")) FROM o WHERE n = 99",
            "SELECT n FROM o WHERE n = 99 AND n BETWEEN (" + subquery + ") AND 2",
            "SELECT n FROM o WHERE n = 99 ORDER BY (" + subquery + ")",
            "SELECT n FROM o WHERE n = 99 AND n IN ((" + subquery + "))",
            "SELECT n FROM o WHERE n = 99 AND n NOT IN ((" + subquery + "))")) {
          assertPrepareRejectsDegree(connection, sql);
        }
      }
    }
  }

  /**
   * Rejects invalid scalar subquery degrees in join ON conditions, including
   * outer joins and nested join groups whose conditions the parser keeps out of
   * the WHERE clause (issue 387 review).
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
  void rejectsUnevaluatedJoinConditions(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String sql : List.of(
          "SELECT a.n FROM o a LEFT JOIN o b ON a.n = b.n AND a.n = (SELECT n, n FROM o) WHERE a.n = 99",
          "SELECT a.n FROM (SELECT n FROM o WHERE FALSE) a LEFT JOIN o b ON a.n = (SELECT n, n FROM o)",
          "SELECT a.n FROM o a JOIN o b ON a.n = b.n AND a.n = (SELECT n, n FROM o) WHERE a.n = 99",
          "SELECT a.n FROM o a RIGHT JOIN o b ON a.n = b.n AND a.n = (SELECT n, n FROM o) WHERE a.n = 99",
          "SELECT a.n FROM o a FULL JOIN o b ON a.n = b.n AND a.n = (SELECT n, n FROM o) WHERE a.n = 99",
          "SELECT x.n FROM (o a JOIN o b ON a.n = b.n AND a.n = (SELECT n, n FROM o)) x WHERE x.n = 99")) {
        assertPrepareRejectsDegree(connection, sql);
      }
      // Degree-one ON subqueries keep outer joins working.
      assertEquals(List.of(List.of(3)),
          rows(connection,
              "SELECT a.n FROM o a LEFT JOIN o b ON a.n = b.n AND a.n = (SELECT n FROM o WHERE n = 3) WHERE a.n = 3",
              false));
    }
  }

  /**
   * Keeps degree-one scalar subqueries working in every scalar position and
   * leaves the row-cardinality check at runtime.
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
  void preservesScalarSubqueryPositions(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      assertEquals(List.of(List.of(3), List.of(3)),
          rows(connection, "SELECT (SELECT n FROM o WHERE n = 3) FROM o WHERE n = 1", false));
      assertEquals(List.of(List.of(0)), rows(connection,
          "SELECT CASE WHEN n = 99 THEN (SELECT n FROM o WHERE n = 3) ELSE 0 END FROM o WHERE n = 2", false));
      assertEquals(List.of(List.of(3)),
          rows(connection, "SELECT n FROM o GROUP BY n HAVING n = (SELECT n FROM o WHERE n = 3)", false));
      assertEquals(List.of(List.of(3)),
          rows(connection, "SELECT n FROM o WHERE n = 3 ORDER BY (SELECT n FROM o WHERE n = 3)", false));
      assertEquals(List.of(List.of(4L), List.of(4L)),
          rows(connection, "SELECT n + (SELECT n FROM o WHERE n = 3) FROM o WHERE n = 1", false));
      assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)),
          rows(connection, "SELECT n FROM o WHERE n BETWEEN (SELECT 1) AND (SELECT 3) ORDER BY n", false));
      // Table subqueries in FROM positions keep their own degree rules.
      assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)),
          rows(connection, "SELECT t.x FROM (SELECT n AS x, n AS y FROM o) t WHERE t.x > 0 ORDER BY t.x", false));
      // Row cardinality remains a runtime check, independent of the degree rule.
      var cardinality = assertThrows(SQLException.class,
          () -> rows(connection, "SELECT n FROM o WHERE n = (SELECT n FROM o)", false));
      assertEquals("21000", cardinality.getSQLState());
    }
  }

  /**
   * Keeps valid row subquery degrees legal during preparation (7.15 SR 3, 8.2 SR
   * 1). Explicit ROW(...) constructors (7.1 Format) and parenthesized query
   * primaries (7.13 Format) count as row values and row subqueries.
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
  void preservesRowSubqueryDegrees(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String sql : List.of("SELECT n FROM o WHERE (n, n) = (SELECT n, n FROM o)",
          "SELECT n FROM o WHERE (n, n) <> (SELECT n, n FROM o)",
          "SELECT n FROM o WHERE (n, n) BETWEEN (SELECT 1, 1) AND (SELECT 3, 3)",
          "SELECT n FROM o WHERE (n, n) IN ((SELECT n, n FROM o), (4, 4))",
          "SELECT n FROM o WHERE (n, n) IN (SELECT n, n FROM o)",
          "SELECT n FROM o WHERE (n, n) IS DISTINCT FROM (SELECT n, n FROM o)",
          "SELECT n FROM o WHERE ROW(n, n) = (SELECT n, n FROM o)",
          "SELECT n FROM o WHERE row(n, n) = (SELECT n, n FROM o)",
          "SELECT n FROM o WHERE (SELECT n, n FROM o) = ROW(1, 2)",
          "SELECT n FROM o WHERE (n, n) = ((SELECT n, n FROM o))",
          "SELECT n FROM o WHERE ((SELECT n, n FROM o)) = (n, n)",
          "SELECT n FROM o WHERE (n, n) BETWEEN ((SELECT 1, 1)) AND ((SELECT 3, 3))",
          "SELECT n FROM o WHERE (n, n) IN (((SELECT n, n FROM o)))",
          "SELECT n FROM o WHERE (n, n) IN (((SELECT n, n FROM o)), (4, 4))")) {
        assertDoesNotThrow(() -> {
          try (var ignored = connection.prepareStatement(sql)) {
            // Valid row degrees must be accepted before runtime cardinality checks.
          }
        }, sql);
      }
      // Row subqueries now enforce cardinality independently of their degree.
      var error = assertThrows(SQLException.class,
          () -> rows(connection, "SELECT n FROM o WHERE (n, n) = (SELECT n, n FROM o)", false));
      assertEquals("21000", error.getSQLState());
      var wrapped = assertThrows(SQLException.class,
          () -> rows(connection, "SELECT n FROM o WHERE (n, n) = ((SELECT n, n FROM o))", false));
      assertEquals("21000", wrapped.getSQLState());
    }
  }

  /**
   * Checks guarded row subqueries with and without predicate pushdown. When the
   * row comparison executes its multirow subquery raises 21000; predicate
   * pushdown can discard all input before the comparison is evaluated.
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
  void resolvesGuardedRowSubqueriesPerPredicatePushdown(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String row : List.of("ROW(n, n)", "(n, n)")) {
        String comparison = row + " = ((SELECT n, n FROM o))";
        for (String sql : List.of("SELECT n FROM o WHERE n = 99 AND " + comparison,
            "SELECT n FROM o WHERE " + comparison + " AND n = 99")) {
          if (predicate) {
            assertEquals(List.of(), rows(connection, sql, false), sql);
          } else {
            var error = assertThrows(SQLException.class, () -> rows(connection, sql, false), sql);
            assertEquals("21000", error.getSQLState(), sql);
          }
        }
      }
    }
  }

  /**
   * Validates scalar subquery degrees before any row is read for statements whose
   * planning is deferred to execution: bound parameters, set-operation branches,
   * and correlated LATERAL bodies with an empty outer input.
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
  void validatesDeferredStatementsBeforeReadingRows(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      // Bound parameters re-plan at execution; validation still precedes rows.
      try (var statement = connection.prepareStatement("SELECT n FROM o WHERE n = ? AND n = (SELECT n, n FROM o)")) {
        statement.setInt(1, 99);
        var error = assertThrows(SQLException.class, statement::executeQuery);
        assertEquals("42000", error.getSQLState());
        assertTrue(error.getMessage().contains("exactly one column"), error.getMessage());
      }
      // Set-operation branches validate when their components prepare.
      try (var statement = connection
          .prepareStatement("SELECT (SELECT n, n FROM o) FROM o WHERE FALSE UNION ALL SELECT 1")) {
        var error = assertThrows(SQLException.class, statement::executeQuery);
        assertEquals("42000", error.getSQLState());
        assertTrue(error.getMessage().contains("exactly one column"), error.getMessage());
      }
      // A LATERAL body validates even when the outer input is empty.
      try (var statement = connection.prepareStatement("SELECT l.x FROM (SELECT n FROM o WHERE FALSE) s"
          + " CROSS JOIN LATERAL (SELECT (SELECT n, n FROM o) AS x, 1 AS y FROM o WHERE s.n > 10) l")) {
        var error = assertThrows(SQLException.class, statement::executeQuery);
        assertEquals("42000", error.getSQLState());
        assertTrue(error.getMessage().contains("exactly one column"), error.getMessage());
      }
    }
  }

  /**
   * Rejects multi-column ARRAY subqueries at prepare time: 6.38 SR 3a requires
   * degree one inside an ARRAY table subquery, and the diagnostic keeps the
   * runtime ARRAY wording. Unresolvable degrees stay deferred to runtime.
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
  void rejectsArraySubqueryDegreesAtPrepareTime(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String sql : List.of("SELECT ARRAY(SELECT n, n FROM o) FROM o",
          "SELECT n FROM o WHERE n = ANY(ARRAY(SELECT n, n FROM o))")) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> {
          try (var ignored = connection.prepareStatement(sql)) {
            // The ARRAY subquery degree is a syntax rule, checked before rows.
          }
        }, sql);
        assertEquals("42000", error.getSQLState(), sql);
        assertTrue(error.getMessage().contains("ARRAY subquery must return exactly one column"), error.getMessage());
      }
      // Degree-one ARRAY subqueries keep working in both positions.
      assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)),
          rows(connection, "SELECT n FROM o WHERE n = ANY(ARRAY(SELECT n FROM o)) ORDER BY n", false));
      // Column-based UNNEST widths are not resolved at prepare time today (issue
      // #783), so the degree check of 6.38 SR 3a falls back to fromSubquery for
      // projection, WHERE, and grouped HAVING positions, with rows and empty.
      writeNestedArrayFixture(directory);
      for (String subquery : List.of("SELECT * FROM UNNEST(a.recs) AS u(x, y)",
          "SELECT * FROM UNNEST(a.recs) WITH ORDINALITY AS u(x, y, ord)",
          "SELECT * FROM UNNEST(a.recs) AS u(x, y) WHERE x > 100")) {
        for (String sql : List.of("SELECT ARRAY(" + subquery + ") FROM a",
            "SELECT id FROM a WHERE id = ANY(ARRAY(" + subquery + "))",
            "SELECT id FROM a GROUP BY id, recs HAVING id = ANY(ARRAY(" + subquery + "))")) {
          var error = assertThrows(SQLSyntaxErrorException.class, () -> {
            try (var statement = connection.prepareStatement(sql); var result = statement.executeQuery()) {
              while (result.next()) {
                result.getObject(1);
              }
            }
          }, sql);
          assertEquals("42000", error.getSQLState(), sql);
          assertTrue(error.getMessage().contains("ARRAY subquery must return exactly one column"), error.getMessage());
        }
      }
    }
  }

  /**
   * Asserts that preparation rejects the query with a single-column degree
   * failure before any statement is executed.
   *
   * @param connection
   *          fixture connection, which remains open
   * @param sql
   *          query with an invalid scalar subquery degree
   * @throws SQLException
   *           if preparation unexpectedly succeeds or fails differently
   */
  private void assertPrepareRejectsDegree(Connection connection, String sql) throws SQLException {
    var error = assertThrows(SQLSyntaxErrorException.class, () -> {
      try (var ignored = connection.prepareStatement(sql)) {
        // Degree validation must fail before any statement is executed.
      }
    }, sql);
    assertEquals("42000", error.getSQLState(), sql);
    assertTrue(error.getMessage().contains("exactly one column"), error.getMessage());
  }

  /**
   * Resolves qualifiers inside unaliased join groups and preserves source error
   * diagnostics when predicates execute.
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
  void preservesParenthesizedJoinWildcards(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String subquery : List.of("SELECT a.* FROM (o a JOIN o b ON a.n = b.n)",
          "SELECT b.* FROM (o a JOIN o b ON a.n = b.n)", "SELECT a.* FROM ((o a JOIN o b ON a.n = b.n))")) {
        assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)),
            rows(connection, "SELECT n FROM o WHERE n IN (" + subquery + ") ORDER BY n", false));
      }
      assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)),
          rows(connection, "SELECT n FROM o WHERE n IN (SELECT * FROM o a NATURAL JOIN o b) ORDER BY n", false));
      var error = assertThrows(SQLException.class,
          () -> rows(connection, "SELECT n FROM o WHERE n IN (SELECT x.* FROM o)", false));
      assertFalse(error.getMessage().contains("Subquery must return exactly one column"), error.getMessage());
    }
  }

  /**
   * Resolves NATURAL JOIN wildcard degree from common columns and rejects a
   * multi-column result in a single-column quantified comparison.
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
  void rejectsMultiColumnNaturalJoinSubqueryDegree(boolean predicate, boolean projection) throws Exception {
    writePairFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      String sql = "SELECT a FROM t WHERE a IN (SELECT * FROM t a NATURAL JOIN t b)";
      for (boolean prepared : List.of(true, false)) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, prepared), sql);
        assertEquals("42000", error.getSQLState(), sql);
        assertTrue(error.getMessage().contains("exactly one column"), error.getMessage());
      }
    }
  }

  /**
   * NATURAL JOIN wildcard degrees over derived tables and CTEs are resolved at
   * prepare time even when the outer table is empty and no rows are pulled (#390
   * review, #713).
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
      "true,true", "false,false"
  })
  void naturalJoinDerivedAndCteDegreesCheckedOnEmptyInput(boolean predicate, boolean projection) throws Exception {
    writeEmptyIntegerFixture(directory);
    writePairFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    List<String> degreeTwo = List.of(
        "SELECT n FROM e WHERE n IN (SELECT * FROM (SELECT a, b FROM t) x NATURAL JOIN (SELECT a, b FROM t) y)",
        "SELECT n FROM e WHERE n IN (WITH c AS (SELECT a, b FROM t) SELECT * FROM c x NATURAL JOIN t y)");
    String degreeOne = "SELECT n FROM e WHERE n IN"
        + " (SELECT * FROM (SELECT a FROM t) x NATURAL JOIN (SELECT a FROM t) y)";
    try (var connection = DriverManager.getConnection(url)) {
      for (String sql : degreeTwo) {
        for (boolean prepared : List.of(true, false)) {
          var error = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
      for (boolean prepared : List.of(true, false)) {
        assertEquals(List.of(), rows(connection, degreeOne, prepared));
      }
    }
  }

  /**
   * Duplicate NATURAL common names (7.7 SR 9.a) are reported as 42702 at prepare
   * time even when an IN subquery reads zero rows from an empty outer table.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void duplicateNaturalCommonNamesFailPrepareTimeOnEmptyInput() throws Exception {
    writeEmptyIntegerFixture(directory);
    writePairFixture(directory);
    String outer = "SELECT n FROM e WHERE n IN (";
    List<String> subqueries = List.of("SELECT * FROM t x CROSS JOIN t y NATURAL JOIN t z",
        "SELECT * FROM t x JOIN t y USING (a) NATURAL JOIN t z",
        "SELECT * FROM t x NATURAL JOIN (SELECT a, b AS a FROM t) y");
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String subquery : subqueries) {
        String sql = outer + subquery + ")";
        for (boolean prepared : List.of(true, false)) {
          var error = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42702", error.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Generated names for unaliased VALUES columns ({@code column1..N}) and
   * unaliased expressions participate in NATURAL common-name resolution, so
   * multi-column results are rejected at prepare time on empty inputs.
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void naturalJoinGeneratedNamesResolveDegreesOnEmptyInput() throws Exception {
    writeEmptyIntegerFixture(directory);
    writePairFixture(directory);
    List<String> nonUnitDegree = List.of("SELECT n FROM e WHERE n IN (SELECT * FROM (VALUES (1, 2)) x NATURAL JOIN t)",
        "SELECT n FROM e WHERE n IN" + " (SELECT * FROM (SELECT a, a + 1 FROM t) x NATURAL JOIN (SELECT a FROM t) y)");
    String unitDegree = "SELECT n FROM e WHERE n IN"
        + " (SELECT * FROM (VALUES (1)) x NATURAL JOIN (SELECT 1 AS column1) y)";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (String sql : nonUnitDegree) {
        for (boolean prepared : List.of(true, false)) {
          var error = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
      for (boolean prepared : List.of(true, false)) {
        assertEquals(List.of(), rows(connection, unitDegree, prepared));
      }
    }
  }

  /**
   * Treats bare VALUES items as degree-1 rows in IN predicates and derived table
   * column names, while multi-column rows stay invalid (issue #393).
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void bareValuesInSubqueriesHaveUnitDegree() throws Exception {
    writeIntegerFixture(directory);
    writeEmptyIntegerFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      for (boolean prepared : List.of(true, false)) {
        for (String subquery : List.of("VALUES 1, 2", "SELECT * FROM (VALUES 1, 2) s")) {
          String sql = "SELECT n FROM o WHERE n IN (" + subquery + ") ORDER BY n";
          assertEquals(List.of(List.of(1), List.of(1), List.of(2)), rows(connection, sql, prepared), sql);
        }
        String badDegree = "SELECT n FROM o WHERE n IN (VALUES (1, 2))";
        var error = assertThrows(SQLSyntaxErrorException.class, () -> rows(connection, badDegree, prepared), badDegree);
        assertEquals("42000", error.getSQLState(), badDegree);
      }
      assertEquals(List.of(), rows(connection,
          "SELECT n FROM e WHERE n IN (SELECT * FROM (VALUES 1, 2) x NATURAL JOIN (SELECT 1 AS column1) y)", true));
    }
  }

  /**
   * Validates every VALUES row in a subquery during preparation even when the
   * outer input is empty or its filter is never true (7.3 SR 1 and nested-row
   * 0A000).
   *
   * @throws Exception
   *           if fixture setup or querying fails
   */
  @Test
  void invalidLaterValuesRowsFailAtPrepareOnEmptyInput() throws Exception {
    writeEmptyIntegerFixture(directory);
    Path nonEmpty = Files.createDirectories(directory.resolve("nonempty"));
    writeIntegerFixture(nonEmpty);
    try (var emptyConnection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var nonEmptyConnection = DriverManager.getConnection("jdbc:jparq:" + nonEmpty)) {
      for (boolean prepared : List.of(true, false)) {
        String degreeSql = "SELECT 1 FROM e WHERE n = 99 AND 1 IN (VALUES 1, (2, 3))";
        var degreeError = assertThrows(SQLSyntaxErrorException.class, () -> rows(emptyConnection, degreeSql, prepared),
            degreeSql);
        assertEquals("42000", degreeError.getSQLState(), degreeSql);
        assertTrue(degreeError.getMessage().contains("column count 1"), degreeError.getMessage());

        String nestedSql = "SELECT 1 FROM e WHERE n = 99 AND 1 IN (VALUES 1, ((1, 2)))";
        var nestedError = assertThrows(SQLException.class, () -> rows(emptyConnection, nestedSql, prepared), nestedSql);
        assertEquals("0A000", nestedError.getSQLState(), nestedSql);
        assertTrue(nestedError.getMessage().contains("Row-typed VALUES"), nestedError.getMessage());

        String nonEmptyDegreeSql = "SELECT 1 FROM o WHERE n = 99 AND 1 IN (VALUES 1, (2, 3))";
        var nonEmptyDegreeError = assertThrows(SQLException.class,
            () -> rows(nonEmptyConnection, nonEmptyDegreeSql, prepared), nonEmptyDegreeSql);
        assertEquals("42000", nonEmptyDegreeError.getSQLState(), nonEmptyDegreeSql);

        String nonEmptyNestedSql = "SELECT 1 FROM o WHERE n = 99 AND 1 IN (VALUES 1, ((1, 2)))";
        var nonEmptyNestedError = assertThrows(SQLException.class,
            () -> rows(nonEmptyConnection, nonEmptyNestedSql, prepared), nonEmptyNestedSql);
        assertEquals("0A000", nonEmptyNestedError.getSQLState(), nonEmptyNestedSql);
      }
    }
  }

  /**
   * Leaves unresolved wildcard shapes to source and runtime validation.
   *
   * @param subquery
   *          query with unknown source columns or an unresolvable NATURAL JOIN
   *          source
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT x.* FROM unresolved x", "SELECT * FROM o a NATURAL JOIN unresolved b"
  })
  void defersUnresolvedWildcardDegrees(String subquery) {
    var query = (SqlParser.Select) SqlParser.parseQuery("SELECT n FROM o WHERE n IN (" + subquery + ")");
    assertDoesNotThrow(() -> SubqueryDegreeValidation.validate(query,
        table -> "unresolved".equals(table.getName()) ? null : Set.of("n")));
  }

  /**
   * Keeps one-column multirow, NULL, and empty-input semantics intact.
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
  void preservesSingleColumnSemantics(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String clause : List.of(" WHERE ", " GROUP BY n HAVING ")) {
        var matches = clause.contains("HAVING")
            ? List.of(List.of(1), List.of(2))
            : List.of(List.of(1), List.of(1), List.of(2));
        for (String operator : List.of("IN", "= ANY", "= SOME")) {
          assertEquals(matches, rows(connection,
              "SELECT n FROM o" + clause + "n " + operator + " (SELECT n FROM o WHERE n <= 2) ORDER BY n", false));
        }
        for (String operator : List.of("IN", "NOT IN", "= ANY", "= SOME", "= ALL")) {
          boolean all = operator.equals("= ALL") || operator.equals("NOT IN");
          assertEquals(List.of(List.of(all ? 1 : 0)), rows(connection,
              "SELECT CASE WHEN NULL " + operator + " (SELECT n FROM o WHERE n > 10) THEN 1 ELSE 0 END", false));
          assertEquals(List.of(), rows(connection,
              "SELECT n FROM o" + clause + "n " + operator + " (SELECT n FROM o WHERE n IS NULL)", false));
        }
        // EXISTS accepts multiple columns because it tests only row existence.
        assertEquals(List.of(List.of(3)), rows(connection,
            "SELECT n FROM o" + clause + "EXISTS (SELECT i.n, i.n FROM o i WHERE i.n = o.n) AND n = 3", false));
      }
    }
  }
}
