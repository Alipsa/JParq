package jparq;

import static jparq.support.QueryTestSupport.rows;
import static jparq.support.QueryTestSupport.writeEmptyIntegerFixture;
import static jparq.support.QueryTestSupport.writeIntegerFixture;
import static jparq.support.QueryTestSupport.writeNestedArrayFixture;
import static jparq.support.QueryTestSupport.writePairFixture;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.statement.select.Select;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import se.alipsa.jparq.engine.JSqlParserSupport;
import se.alipsa.jparq.engine.RowPredicates;
import se.alipsa.jparq.engine.SqlComparisons;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.engine.SubqueryExecutor;
import se.alipsa.jparq.engine.TemporalOperands;

/**
 * Verifies row predicands in comparisons, membership, and quantification
 * (#388).
 */
class RowPredicateTest {
  @TempDir
  Path directory;

  /**
   * Compares every field through both JDBC APIs and every pushdown combination.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void comparesRows(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    writeEmptyIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String condition : List.of("(n, 99) IN ((1, 1), (2, 2))", "(n, 99) = (SELECT 1, 1)",
            "ROW(n, 99) = ROW(1, 1)", "(n, 99) = ANY (SELECT n, n FROM o)", "(n, 99) = SOME (SELECT n, n FROM o)")) {
          assertEquals(List.of(), rows(connection, "SELECT n FROM o WHERE " + condition, prepared), condition);
        }
        for (String condition : List.of("(n, n) IN (SELECT n, n FROM o)", "(n, n) = ANY (SELECT n, n FROM o)",
            "(n, n) IN ((1, 1), (2, 2), (3, 3))", "ROW(n, n) IN (SELECT n, n FROM o)",
            "(n, n) BETWEEN (SELECT 1, 1) AND (SELECT 3, 3)")) {
          assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)),
              rows(connection, "SELECT n FROM o WHERE " + condition + " ORDER BY n", prepared), condition);
        }
        for (String condition : List.of("(n, n) = ((SELECT 2, 2))", "(SELECT 2, 2) = ROW(n, n)",
            "(n, n) IN ((SELECT 2, 2), (4, 4))", "(SELECT n, n) = (SELECT 2, 2)", "(SELECT n, n) IN ((1, 2), (2, 2))",
            "(SELECT n, n) = ANY (SELECT 2, 2)")) {
          assertEquals(List.of(List.of(2)), rows(connection, "SELECT n FROM o WHERE " + condition, prepared),
              condition);
        }
        for (String condition : List.of("(n, n) IN (SELECT n, n FROM e)", "(n, n) = ANY (SELECT n, n FROM e)")) {
          assertEquals(List.of(), rows(connection, "SELECT n FROM o WHERE " + condition, prepared), condition);
        }
        assertEquals(5, rows(connection, "SELECT n FROM o WHERE (n, n) = ALL (SELECT n, n FROM e)", prepared).size());
      }
    }
  }

  /**
   * Preserves UNKNOWN without allowing NULL fields to mask decisive inequality.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void preservesThreeValuedLogic(boolean predicate, boolean projection) throws Exception {
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String expression : List.of("(1, NULL) = (2, NULL)", "(NULL, 1) = (NULL, 2)", "(NULL, 1) IN ((NULL, 2))",
            "(1, NULL) > (2, 0)", "(1, 2) = ANY (SELECT 1, 3)", "(1, 2) <> ALL (SELECT 1, 2)", "(1, 2) IS NULL",
            "(NULL, 1) IS NULL", "(1, NULL) IS NOT NULL")) {
          assertEquals(List.of(List.of(false)), rows(connection, "SELECT " + expression, prepared), expression);
        }
        for (String expression : List.of("(1, NULL) <> (2, NULL)", "(1, NULL) < (2, 0)", "(1, 3) > (1, 2)",
            "(1, 2) <= (1, 2)", "(1, 2) >= (1, 2)", "(1, 2) NOT IN ((1, 3), (2, NULL))", "ROW(1, 2) = ROW(1, 2)",
            "(1, NULL) IS NOT DISTINCT FROM (1, NULL)", "(SELECT TRUE) AND TRUE", "FALSE OR (SELECT TRUE)",
            "(SELECT 'abc') LIKE 'a%'", "'abc' LIKE (SELECT 'a%')", "(NULL, NULL) IS NULL", "(1, 2) IS NOT NULL",
            "(SELECT NULL, NULL) IS NULL", "(SELECT 1, 2 WHERE FALSE) IS NULL")) {
          assertEquals(List.of(List.of(true)), rows(connection, "SELECT " + expression, prepared), expression);
        }
        for (String expression : List.of("(1, NULL) = (1, 2)", "(NULL, 1) < (NULL, 2)", "(1, NULL) IN ((1, 2), (2, 3))",
            "(1, NULL) NOT IN ((1, 2))", "(1, NULL) = ANY (SELECT 1, 2)", "(1, NULL) = ALL (SELECT 1, 2)",
            "(1, 2) = (SELECT 1, 2 WHERE FALSE)")) {
          assertEquals(List.of(Arrays.asList((Object) null)), rows(connection, "SELECT " + expression, prepared),
              expression);
        }
      }
    }
  }

  /**
   * Checks degrees and IN right-operand shapes before filtering, and cardinality
   * when a row subquery executes.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void validatesDegreesAndCardinality(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    writeEmptyIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String condition : List.of("(n, 99) IN (SELECT n FROM o)", "(n, 99) IN (SELECT n FROM e)",
          "(n, 99) = ANY (SELECT n FROM o)", "(n, 99) <> ALL (SELECT n FROM e)", "(n, n) IN ((1, 1), (2, 2, 3))",
          "(n, n) = (SELECT 1)", "(SELECT 1) < (n, n)", "(n, n) >= (1, 2, 3)", "(n, n) = (SELECT * FROM o)",
          "(n, n) IN ((1, 1), (SELECT * FROM o))", "(n, n) BETWEEN (SELECT 1) AND (SELECT 2, 2)",
          "(1, 2) = ANY (ARRAY[1, 2])", "(1, 2) <> ALL (ARRAY[1, 2])")) {
        for (String source : List.of("o", "e")) {
          for (String guard : List.of("", "FALSE AND ", "TRUE OR ")) {
            String sql = "SELECT n FROM " + source + " WHERE " + guard + condition;
            var error = assertThrows(SQLSyntaxErrorException.class, () -> {
              try (var ignored = connection.prepareStatement(sql)) {
                // Syntax rules apply even when no predicate is evaluated.
              }
            }, sql);
            assertEquals("42000", error.getSQLState(), sql);
          }
        }
      }
      for (boolean prepared : List.of(false, true)) {
        for (String condition : List.of("(n, n) = (SELECT n, n FROM o)", "(n, n) IN ((SELECT n, n FROM o), (4, 4))")) {
          String sql = "SELECT n FROM o WHERE " + condition;
          var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("21000", error.getSQLState(), sql);
        }
      }
      for (boolean prepared : List.of(false, true)) {
        // The constant predicand makes the first candidate decide every row,
        // so the later multirow row subquery is skipped and its 21000
        // cardinality failure never executes - 6.3.3.3 allows that. The
        // normalization keeps a list member that contains a subquery, at any
        // depth, in Java instead of rewriting it into a per-row conjunct, so
        // the outcome is identical with and without pushdown (issue 713).
        for (String condition : List.of("(1, 1) NOT IN ((1, 1), (SELECT n, n FROM o))",
            "(1, 1) NOT IN ((1, 1), (1, (SELECT n FROM o)))", "1 NOT IN (1, (SELECT n FROM o) + 0)",
            "1 NOT IN (1, COALESCE((SELECT n FROM o), 0))", "(1, 1) NOT IN ((1, 1), ((SELECT n FROM o), 1))")) {
          assertEquals(List.of(), rows(connection, "SELECT n FROM o WHERE " + condition, prepared), condition);
        }
      }
      for (boolean prepared : List.of(false, true)) {
        for (String condition : List.of("(n, 1) NOT IN 8", "(n, n) IN 8")) {
          // 8.4 admits only a table subquery or a parenthesized value list
          // after IN; a bare operand is a syntax error (issue 769), not an
          // empty candidate set that silently matches or excludes every row.
          String sql = "SELECT n FROM o WHERE " + condition;
          var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Rejects a degree mismatch behind a decisive candidate in every evaluation
   * context: 8.4 SR 2 turns the in value list into a VALUES rows test and 7.3 SR
   * 1 requires equal degrees, so the evaluation-order freedom of 6.3.3.3 does not
   * excuse a mismatched candidate. The count carries through the select list -
   * mixed UNNEST wildcards and literals, derived tables, set operations, and
   * joins over UNNEST resolve statically at prepare time - and the runtime check
   * never runs a candidate, so the degree error (42000) wins over the row-count
   * error (21000) and over an execution failure: the cast member fails only when
   * a row is read, which the mismatched degree forbids. Both JDBC APIs are
   * covered.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsUnresolvableDegreeInEveryContext(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (String condition : List.of("(1, 1) IN ((1, 1), (SELECT * FROM UNNEST(ARRAY[1]) AS u))",
          "(1, 1) NOT IN ((1, 1), (SELECT * FROM UNNEST(ARRAY[1]) AS u))",
          "(1, 1) IN ((1, 1), (SELECT * FROM UNNEST(ARRAY[1, 2]) AS u))",
          "(1, 1) IN ((1, 1), (SELECT * FROM UNNEST(ARRAY[CAST('x' AS INTEGER)]) AS u))",
          "(1, 1) NOT IN ((1, 1), (SELECT * FROM UNNEST(ARRAY[CAST('x' AS INTEGER)]) AS u))",
          "(1, 2) IN ((1, 2), (SELECT * FROM UNNEST(ARRAY[o.n]) AS u))",
          "(1, 1, 9) IN ((1, 1, 9), (SELECT * FROM UNNEST(ARRAY[1]) WITH ORDINALITY AS u(v, n)))",
          "(1, 1, 1) IN ((1, 1, 1), (SELECT *, 1 FROM UNNEST(ARRAY[1]) AS u))",
          "(1, 1, 1) IN ((1, 1, 1), (SELECT 1, * FROM UNNEST(ARRAY[1]) AS u))",
          "(1, 1, 1) IN ((1, 1, 1), (SELECT u.*, u.* FROM UNNEST(ARRAY[1]) AS u))",
          "(1, 1) IN ((1, 1), (SELECT * FROM (SELECT * FROM UNNEST(ARRAY[1]) AS u) d))",
          "(1, 1) IN ((1, 1), (SELECT * FROM UNNEST(ARRAY[1]) AS u UNION SELECT * FROM UNNEST(ARRAY[2]) AS w))",
          "(1, 1, 1) IN ((1, 1, 1), (SELECT * FROM o x CROSS JOIN UNNEST(ARRAY[1]) AS u))")) {
        for (boolean prepared : List.of(false, true)) {
          String sql = "SELECT n FROM o WHERE " + condition;
          var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
      String grouped = "SELECT n FROM o GROUP BY n HAVING (1, 1) IN ((1, 1), (SELECT * FROM UNNEST(ARRAY[1]) AS u))";
      for (boolean prepared : List.of(false, true)) {
        var error = assertThrows(SQLException.class, () -> rows(connection, grouped, prepared), grouped);
        assertEquals("42000", error.getSQLState(), grouped);
      }
    }
  }

  /**
   * Accepts a value-list candidate whose degree matches once the count carries
   * through the UNNEST select list and source (8.4 SR 2): mixed wildcards and
   * literals, derived tables, joins, and set operations over UNNEST all count
   * their positions, so a matching candidate stays lazy behind a decisive first
   * candidate, and a matching UNNEST candidate that must run still decides the
   * row.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void acceptsMatchingDegreesBehindMixedUnnestCandidates(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        // Every candidate counts the UNNEST wildcard plus its extra positions,
        // so the degree matches and the decisive first candidate keeps the
        // later candidate unevaluated, as 6.3.3.3 allows for General Rules.
        for (String sql : List.of("SELECT n FROM o WHERE (1, 1) IN ((1, 1), (SELECT *, 1 FROM UNNEST(ARRAY[1]) AS u))",
            "SELECT n FROM o WHERE (1, 1) IN ((1, 1), (SELECT 1, * FROM UNNEST(ARRAY[1]) AS u))",
            "SELECT n FROM o WHERE (1, 1) IN ((1, 1), (SELECT u.*, u.* FROM UNNEST(ARRAY[1]) AS u))",
            "SELECT n FROM o WHERE (1, 1) IN ((1, 1)," + " (SELECT * FROM (SELECT *, 1 FROM UNNEST(ARRAY[1]) AS u) d))",
            "SELECT n FROM o WHERE (1, 1) IN ((1, 1)," + " (SELECT * FROM o x CROSS JOIN UNNEST(ARRAY[1]) AS u))")) {
          assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3), Arrays.asList((Object) null)),
              rows(connection, sql, prepared), sql);
        }
        // The first candidate never decides, so the matching UNNEST candidate
        // runs: n = 2 is the only row whose fields equal the UNNEST value
        // (8.2 GR 1b(i)).
        for (String sql : List.of("SELECT n FROM o WHERE (n, n) IN ((0, 0), (SELECT *, * FROM UNNEST(ARRAY[2]) AS u))",
            "SELECT n FROM o WHERE (n, 1) IN ((0, 0), (SELECT *, 1 FROM UNNEST(ARRAY[2]) AS u))",
            "SELECT n FROM o WHERE (n, 1) IN ((0, 0), (SELECT *, 1 FROM UNNEST(ARRAY[2]) AS u"
                + " UNION SELECT *, 1 FROM UNNEST(ARRAY[2]) AS w))")) {
          assertEquals(List.of(List.of(2)), rows(connection, sql, prepared), sql);
        }
      }
    }
  }

  /**
   * Accepts a row-predicate candidate whose UNNEST array argument binds to the
   * subquery's own sources even though an outer source declares the same column
   * name with a different width: the qualified and unqualified local bindings
   * resolve the inner column's declared schema (8.4 SR 2), so the degree matches,
   * the first candidate stays decisive, and the candidate that must run still
   * decides the row.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void acceptsUnnestArgumentsBoundToOwnSources(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String sql : List.of(
            "SELECT id FROM b x WHERE (1, 1) IN ((1, 1), (SELECT r.* FROM a x, UNNEST(x.recs) AS r))",
            "SELECT id FROM b WHERE (1, 1) IN ((1, 1), (SELECT r.* FROM a, UNNEST(recs) AS r))",
            "SELECT id FROM b x WHERE (1, 2) IN ((9, 9),"
                + " (SELECT r.* FROM a x, UNNEST(x.recs) AS r WHERE x.id = 1))")) {
          assertEquals(List.of(List.of(1), List.of(2)), rows(connection, sql, prepared), sql);
        }
      }
    }
  }

  /**
   * Rejects a row-predicate candidate whose UNNEST array argument binds to the
   * subquery's own sources when the inner column's declared width mismatches (8.4
   * SR 2, 7.3 SR 1): the local binding decides, so a same-named outer column with
   * a matching width can no longer hide the mismatch, in the qualified and the
   * unqualified form.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsUnnestArgumentsBoundToOwnSources(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String sql : List.of(
            "SELECT id FROM a x WHERE (1, 1) IN ((1, 1), (SELECT r.* FROM b x, UNNEST(x.recs) AS r))",
            "SELECT id FROM a WHERE (1, 1) IN ((1, 1), (SELECT r.* FROM b, UNNEST(recs) AS r))")) {
          var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Accepts a row-predicate candidate whose UNNEST array argument references a
   * column no level containing the UNNEST declares: the alias of a nested derived
   * table and the alias of a sibling set-operation branch are invisible there, so
   * the argument binds to the outer query exactly as the correlated binding frame
   * binds it at execution, the degree matches, and the first candidate stays
   * decisive (8.4 SR 2).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void acceptsUnnestArgumentsInvisibleToNestedScopes(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String sql : List.of(
            "SELECT id FROM a x WHERE (1, 1) IN ((1, 1),"
                + " (SELECT r.* FROM (SELECT id FROM b x) d, UNNEST(x.recs) AS r))",
            "SELECT id FROM a x WHERE (1, 1) IN ((1, 1),"
                + " (SELECT r.* FROM UNNEST(x.recs) AS r UNION ALL SELECT 1, 2 FROM b x))")) {
          assertEquals(List.of(List.of(1), List.of(2), List.of(3)), rows(connection, sql, prepared), sql);
        }
        // Binding proof: the argument resolves against the outer a x, a
        // two-field row array, so the candidate yields (1, 2) for id = 1 only.
        String proof = "SELECT id FROM a x WHERE (1, 2) IN"
            + " (SELECT r.* FROM (SELECT id FROM b x) d, UNNEST(x.recs) AS r)";
        assertEquals(List.of(List.of(1)), rows(connection, proof, prepared), proof);
      }
    }
  }

  /**
   * Rejects a row-predicate candidate whose UNNEST array argument references a
   * column no level containing the UNNEST declares when the outer column's width
   * mismatches (8.4 SR 2, 7.3 SR 1): an alias of a nested derived table or of a
   * sibling set-operation branch can no longer claim the reference and hide the
   * mismatch behind a matching width.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void rejectsUnnestArgumentsInvisibleToNestedScopes(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String sql : List.of(
            "SELECT id FROM b x WHERE (1, 1) IN ((1, 1),"
                + " (SELECT r.* FROM (SELECT id FROM a x) d, UNNEST(x.recs) AS r))",
            "SELECT id FROM b x WHERE (1, 1) IN ((1, 1),"
                + " (SELECT r.* FROM UNNEST(x.recs) AS r UNION ALL SELECT 1 FROM a x))")) {
          var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Keeps the degree check for an unqualified correlated UNNEST argument: the
   * candidate's own UNNEST source, whose output cannot feed its own argument, is
   * not an unknown source, so the reference falls back to the outer query and its
   * width-2 row array mismatches the degree-3 predicand (8.4 SR 2).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void checksUnqualifiedCorrelatedUnnestArguments(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    String sql = "SELECT id FROM a WHERE (1, 1, 1) IN ((1, 1, 1), (SELECT * FROM UNNEST(recs) AS r))";
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
        assertEquals("42000", error.getSQLState(), sql);
        assertTrue(error.getMessage().contains("Row predicate degree mismatch: 3 versus 2"), error.getMessage());
      }
    }
  }

  /**
   * Keeps candidates whose degree prepare-time validation resolved lazy, so a
   * wildcard over a CTE or a physical table is neither re-executed per row nor
   * turned into the 21000 cardinality failure its multirow result would raise:
   * the runtime resolver must agree with the prepare-time one.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void keepsPrepareTimeResolvableCandidatesLazy(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    writePairFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        // Both wildcard candidates carry the predicand's degree from their
        // prepared schemas, and both sources hold several rows, so executing
        // them would fail with 21000: the asserted rows prove they stayed lazy
        // behind the decisive first candidate.
        for (String sql : List.of(
            "WITH c AS (SELECT n, n AS m FROM o) SELECT n FROM o WHERE (1, 1) IN ((1, 1), (SELECT * FROM c))",
            "SELECT n FROM o WHERE (1, 1) IN ((1, 1), (SELECT * FROM t))")) {
          assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3), Arrays.asList((Object) null)),
              rows(connection, sql, prepared), sql);
        }
        String grouped = "WITH c AS (SELECT n, n AS m FROM o WHERE n IS NOT NULL) SELECT n FROM o"
            + " WHERE n IS NOT NULL GROUP BY n HAVING (1, 1) IN ((1, 1), (SELECT * FROM c)) ORDER BY n";
        assertEquals(List.of(List.of(1), List.of(2), List.of(3)), rows(connection, grouped, prepared), grouped);
      }
    }
  }

  /**
   * Keeps a negated row IS test in Java: 8.8 NOTE 267 makes NOT R IS NULL
   * equivalent to R IS NOT NULL only at degree 1, so the pushdown normalizer must
   * not rewrite a row operand's negation, while a scalar operand still flips to
   * the inverted test.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void keepsNegatedRowNullTestsInJava(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        // R IS NULL holds only when every field is null (8.8 GR 2), so the
        // negation admits every row but the all-null one, in each row form.
        for (String operand : List.of("(n, NULL)", "ROW(n, NULL)", "(SELECT n, NULL)")) {
          String sql = "SELECT n FROM o WHERE NOT (" + operand + " IS NULL) ORDER BY n";
          assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)), rows(connection, sql, prepared), sql);
        }
        // R IS NOT NULL holds only when no field is null, so its negation
        // admits exactly the row whose only null field is n.
        for (String operand : List.of("(n, 1)", "ROW(n, 1)", "(SELECT n, 1)")) {
          String sql = "SELECT n FROM o WHERE NOT (" + operand + " IS NOT NULL) ORDER BY n";
          assertEquals(List.of(Arrays.asList((Object) null)), rows(connection, sql, prepared), sql);
        }
        // A scalar operand still flips: 8.8 NOTE 267 grants the equivalence at
        // degree 1, so NOT n IS NULL keeps its inverted-test rewrite.
        String scalar = "SELECT n FROM o WHERE NOT (n IS NULL) ORDER BY n";
        assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)), rows(connection, scalar, prepared),
            scalar);
      }
    }
  }

  /**
   * Resolves a row-predicate candidate's UNNEST argument against the CTE its
   * qualifier binds to, so a visible CTE shadowing a same-named physical table
   * declares the candidate's degree: the outer statement's materialized CTEs come
   * from the source resolver, and a CTE the candidate declares itself resolves
   * its projected column declarations without executing the candidate.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void resolvesCteSchemasForRowPredicateDegrees(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        // CTE b copies a's two-field row array, so the candidate declares
        // degree 2 and matches the predicand (8.4 SR 2).
        String outerCte = "WITH b AS (SELECT id, recs FROM a) SELECT id FROM a"
            + " WHERE (id, 1) IN ((1, 1), (SELECT r.* FROM b x, UNNEST(x.recs) AS r WHERE x.id = 2))";
        assertEquals(List.of(List.of(1)), rows(connection, outerCte, prepared), outerCte);
        // CTE a copies b's integer array, so the candidate declares degree 1.
        String shadowCte = "WITH a AS (SELECT id, recs FROM b) SELECT id FROM b"
            + " WHERE ROW(id) IN (1, (SELECT r.* FROM a x, UNNEST(x.recs) AS r WHERE x.id = 2))";
        assertEquals(List.of(List.of(1), List.of(2)), rows(connection, shadowCte, prepared), shadowCte);
        // The candidate declares its own CTE a copying b's integer array, so the
        // candidate declares degree 1 and matches ROW(id) by execution.
        String innerCte = "SELECT id FROM b WHERE ROW(id) IN (1,"
            + " (WITH a AS (SELECT id, recs FROM b) SELECT d.* FROM (SELECT r.* FROM a x, UNNEST(x.recs) AS r"
            + " WHERE x.id = 2) d))";
        assertEquals(List.of(List.of(1), List.of(2)), rows(connection, innerCte, prepared), innerCte);
      }
      // The visible CTE a declares an integer array, so the candidate declares
      // degree 1 against the degree-2 predicand: the mismatch surfaces eagerly
      // in every pushdown setting (8.4 SR 2, 7.3 SR 1).
      String mismatch = "WITH a AS (SELECT id, recs FROM b) SELECT id FROM b WHERE id = 1 AND (id, 1)"
          + " IN ((1, 1), (SELECT r.* FROM a x, UNNEST(x.recs) AS r WHERE x.id = 2))";
      for (boolean prepared : List.of(false, true)) {
        var error = assertThrows(SQLException.class, () -> rows(connection, mismatch, prepared), mismatch);
        assertEquals("42000", error.getSQLState(), mismatch);
        assertTrue(error.getMessage().contains("Row predicate degree mismatch: 2 versus 1"), error.getMessage());
      }
    }
  }

  /**
   * Resolves UNNEST argument columns projected by a candidate's derived tables or
   * by a CTE the candidate declares itself, so a degree mismatch against a value
   * list is rejected with SQLState 42000 before any candidate runs in every
   * pushdown setting (8.4 SR 2, 7.3 SR 1). Matching derived-table and aliased-CTE
   * candidates still decide rows normally.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void resolvesDerivedAndInnerCteUnnestSchemas(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    List<String> mismatches = List.of(
        "SELECT id FROM b WHERE id = 1 AND (id, 1) IN ((1, 1),"
            + " (SELECT r.* FROM (SELECT id, recs FROM b) x, UNNEST(x.recs) AS r WHERE x.id = 2))",
        "SELECT id FROM b WHERE id = 1 AND (id, 1) IN ((1, 1),"
            + " (WITH c AS (SELECT id, recs FROM b) SELECT r.* FROM c x, UNNEST(x.recs) AS r WHERE x.id = 2))");
    List<String> controls = List.of(
        "SELECT id FROM b WHERE (id, 1) IN ((1, 1),"
            + " (SELECT r.* FROM (SELECT id, recs FROM a) x, UNNEST(x.recs) AS r WHERE x.id = 1))",
        "SELECT id FROM b WHERE (id, 1) IN ((1, 1)," + " (WITH c(cid, vals) AS (SELECT id, recs FROM a)"
            + " SELECT r.* FROM c x, UNNEST(x.vals) AS r WHERE x.cid = 1))");
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String sql : mismatches) {
          var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
          assertTrue(error.getMessage().contains("Row predicate degree mismatch: 2 versus 1"), error.getMessage());
        }
        for (String sql : controls) {
          assertEquals(List.of(List.of(1)), rows(connection, sql, prepared), sql);
        }
      }
    }
  }

  /**
   * Resolves UNNEST arguments inside a candidate's CTE body against the WITH
   * declarations visible there (7.13 SR 3e-f): preceding siblings in a
   * non-recursive WITH, the whole WITH list in a WITH RECURSIVE clause (whose
   * UNION column types come from the anchor branch), and never the declaring
   * SELECT's FROM inputs or same-named physical tables. Degree mismatches are
   * rejected with SQLState 42000 in every pushdown setting (8.4 SR 2, 7.3 SR 1).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void resolvesSiblingAndRecursiveCteUnnestSchemas(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    String siblingMismatch = "SELECT id FROM b WHERE id = 1 AND (id, 1) IN ((1, 1),"
        + " (WITH k AS (SELECT id, recs FROM b),"
        + " c AS (SELECT r.* FROM k x, UNNEST(x.recs) AS r WHERE x.id = 2) SELECT * FROM c))";
    String recursiveMismatch = "SELECT id FROM b WHERE id = 1 AND (id, 1) IN ((1, 1),"
        + " (WITH RECURSIVE q(k, v) AS (SELECT 1, recs FROM b WHERE id = 2"
        + " UNION ALL SELECT k + 1, v FROM q WHERE k < 1)" + " SELECT r.* FROM q x, UNNEST(x.v) AS r))";
    String shadowedSiblingValid = "SELECT id FROM b WHERE ROW(id) IN (1," + " (WITH a AS (SELECT id, recs FROM b),"
        + " c AS (SELECT r.* FROM a x, UNNEST(x.recs) AS r WHERE x.id = 2) SELECT * FROM c)) ORDER BY id";
    String recursiveValid = "SELECT id FROM b WHERE ROW(id) IN (1,"
        + " (WITH RECURSIVE q(k, v) AS (SELECT 1, recs FROM b WHERE id = 2"
        + " UNION ALL SELECT k + 1, v FROM q WHERE k < 1)" + " SELECT r.* FROM q x, UNNEST(x.v) AS r)) ORDER BY id";
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String sql : List.of(siblingMismatch, recursiveMismatch)) {
          var error = assertThrows(SQLException.class, () -> rows(connection, sql, prepared), sql);
          assertEquals("42000", error.getSQLState(), sql);
          assertTrue(error.getMessage().contains("Row predicate degree mismatch: 2 versus 1"), error.getMessage());
        }
        assertEquals(List.of(List.of(1), List.of(2)), rows(connection, shadowedSiblingValid, prepared),
            shadowedSiblingValid);
        assertEquals(List.of(List.of(1), List.of(2)), rows(connection, recursiveValid, prepared), recursiveValid);
      }
    }
  }

  /**
   * Resolves row-predicate CTE schemas inside a literal UNNEST array argument,
   * which is evaluated by its own executor at prepare time: a visible CTE
   * shadowing a physical table must supply the candidate's degree there too (8.4
   * SR 2, 7.3 SR 1).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void resolvesCteSchemasInLiteralUnnestArguments(boolean predicate, boolean projection) throws Exception {
    writeNestedArrayFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      String valid = "WITH b AS (SELECT id, recs FROM a)" + " SELECT * FROM UNNEST(ARRAY[(1, 1) IN ((1, 1),"
          + " (SELECT r.* FROM b x, UNNEST(x.recs) AS r WHERE x.id = 2))]) AS u";
      String control = "WITH c AS (SELECT id, recs FROM a)" + " SELECT * FROM UNNEST(ARRAY[(1, 1) IN ((1, 1),"
          + " (SELECT r.* FROM c x, UNNEST(x.recs) AS r WHERE x.id = 2))]) AS u";
      String mismatch = "WITH a AS (SELECT id, recs FROM b)" + " SELECT * FROM UNNEST(ARRAY[(1, 1) IN ((1, 1),"
          + " (SELECT r.* FROM a x, UNNEST(x.recs) AS r WHERE x.id = 2))]) AS u";
      for (boolean prepared : List.of(false, true)) {
        assertEquals(List.of(List.of(true)), rows(connection, valid, prepared), valid);
        assertEquals(List.of(List.of(true)), rows(connection, control, prepared), control);
        var error = assertThrows(SQLException.class, () -> rows(connection, mismatch, prepared), mismatch);
        assertEquals("42000", error.getSQLState(), mismatch);
        assertTrue(error.getMessage().contains("Row predicate degree mismatch: 2 versus 1"), error.getMessage());
      }
    }
  }

  /**
   * Names a row-versus-scalar degree mismatch with the row degree wording; the
   * scalar one-column wording stays with subqueries that return extra columns. A
   * mixed UNNEST select list counts its wildcard plus literal positions, so the
   * wording names the candidate's true degree, and both mismatches surface at
   * prepare time, so no input can hide them.
   *
   * @throws Exception
   *           if fixture creation or preparing fails
   */
  @Test
  void reportsUniformDegreeMismatchMessage() throws Exception {
    writeIntegerFixture(directory);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory)) {
      var error = assertThrows(SQLSyntaxErrorException.class,
          () -> connection.prepareStatement("SELECT n FROM o WHERE (n, 99) IN (SELECT n FROM o)"));
      assertEquals("42000", error.getSQLState());
      assertTrue(error.getMessage().contains("Row predicate degree mismatch: 2 versus 1"), error.getMessage());
      var mixed = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(
          "SELECT n FROM o WHERE (1, 1, 1) IN ((1, 1, 1), (SELECT *, 1 FROM UNNEST(ARRAY[1]) AS u))"));
      assertEquals("42000", mixed.getSQLState());
      assertTrue(mixed.getMessage().contains("Row predicate degree mismatch: 3 versus 2"), mixed.getMessage());
      // A lone UNNEST wildcard is a prepare-time syntax rule too, so an empty
      // or fully filtered input cannot hide the mismatch (issue 783's shape).
      var lone = assertThrows(SQLSyntaxErrorException.class,
          () -> connection.prepareStatement("SELECT n FROM o WHERE (n, n) IN (SELECT * FROM UNNEST(ARRAY[1]) AS u)"));
      assertEquals("42000", lone.getSQLState());
      assertTrue(lone.getMessage().contains("Row predicate degree mismatch: 2 versus 1"), lone.getMessage());
    }
  }

  /**
   * Uses the same row semantics in grouped and correlated query contexts.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void supportsGroupedAndCorrelatedPredicates(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        assertEquals(List.of(),
            rows(connection, "SELECT n FROM o GROUP BY n HAVING (n, 99) IN (SELECT n, n FROM o)", prepared));
        assertEquals(List.of(List.of(2)),
            rows(connection, "SELECT n FROM o GROUP BY n HAVING (n, COUNT(*)) = (SELECT 2, 1)", prepared));
        assertEquals(List.of(List.of(5L)),
            rows(connection, "SELECT COUNT(*) FROM o HAVING (COUNT(*), 1) = ANY (SELECT 5, 1)", prepared));
        assertEquals(List.of(List.of(5L)),
            rows(connection, "SELECT COUNT(*) FROM o HAVING ROW(COUNT(*)) = ANY (ARRAY[5])", prepared));
        assertEquals(List.of(List.of(0L)),
            rows(connection, "SELECT COUNT(*) FROM o WHERE FALSE HAVING (COUNT(*), 1) IN ((0, 1))", prepared));
        assertEquals(List.of(List.of(1), List.of(1), List.of(2), List.of(3)),
            rows(connection,
                "SELECT a.n FROM o a WHERE (a.n, a.n) IN (SELECT b.n, a.n FROM o b WHERE b.n = a.n) ORDER BY a.n",
                prepared));
        assertEquals(List.of(), rows(connection,
            "SELECT a.n FROM o a, LATERAL (SELECT b.n FROM o b WHERE (b.n, 99) = (SELECT a.n, 1)) t", prepared));
      }
    }
  }
  /**
   * Preserves BOOLEAN values and metadata across query materialization contexts.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void preservesValuesAcrossContexts(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    String expression = "(1, 2) = (SELECT 1, 2)";
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String sql : List.of("SELECT " + expression + " AS v", "SELECT MAX(" + expression + ") AS v FROM o",
            "SELECT MAX(" + expression + ") AS v FROM o GROUP BY n",
            "SELECT MAX(" + expression + ") OVER () AS v FROM o", "SELECT (SELECT " + expression + ") AS v",
            "SELECT v FROM (SELECT " + expression + " AS v) t",
            "WITH t AS (SELECT " + expression + " AS v) SELECT v FROM t",
            "WITH RECURSIVE t(v, n) AS (SELECT " + expression
                + ", 1 UNION ALL SELECT v, n + 1 FROM t WHERE n < 2) SELECT v FROM t",
            "SELECT t.v FROM (VALUES (1)) s(n), LATERAL (SELECT " + expression + " AS v) t",
            "SELECT " + expression + " AS v UNION SELECT TRUE AS v",
            "SELECT " + expression + " AS v INTERSECT SELECT TRUE AS v",
            "SELECT " + expression + " AS v EXCEPT SELECT FALSE AS v", "VALUES ((1, 2) = (1, 2))",
            "SELECT DISTINCT " + expression + " AS v FROM o")) {
          var result = rows(connection, sql, prepared);
          assertFalse(result.isEmpty(), sql);
          result.forEach(row -> assertEquals(List.of(true), row, sql));
          try (var statement = prepared ? connection.prepareStatement(sql) : connection.createStatement();
              var resultSet = prepared ? ((PreparedStatement) statement).executeQuery() : statement.executeQuery(sql)) {
            assertEquals(Types.BOOLEAN, resultSet.getMetaData().getColumnType(1), sql);
            assertEquals(Boolean.class.getName(), resultSet.getMetaData().getColumnClassName(1), sql);
          }
        }
        // Column-based row predicates resolve outer columns and keep their
        // values through materialized contexts too. The bare projection is
        // false for every row, including NULL: one unequal field decides the
        // row comparison (8.2 GR 1b(i)). The fixture's duplicate 1s make n = 3
        // the unique single-row filter for the materialized contexts.
        assertEquals(List.of(List.of(false), List.of(false), List.of(false), List.of(false), List.of(false)),
            rows(connection, "SELECT (n, 99) IN ((1, 1)) FROM o ORDER BY n", prepared));
        for (String sql : List.of("SELECT v FROM (SELECT (n, 3) IN ((3, 3)) AS v FROM o WHERE n = 3) t",
            "WITH t AS (SELECT (n, 3) IN ((3, 3)) AS v FROM o WHERE n = 3) SELECT v FROM t",
            "SELECT t.v FROM (VALUES (3)) s(n),"
                + " LATERAL (SELECT (s.n, 3) IN ((3, 3)) AS v FROM (VALUES (1)) z(one)) t")) {
          assertEquals(List.of(List.of(true)), rows(connection, sql, prepared), sql);
        }
        assertEquals(List.of(Arrays.asList((Object) null)),
            rows(connection, "SELECT MAX(" + expression + ") FROM o WHERE FALSE", prepared));
        try (var statement = connection.createStatement();
            var resultSet = statement
                .executeQuery("SELECT ARRAY[" + expression + "], JSON_ARRAY(" + expression + ")")) {
          assertTrue(resultSet.next());
          assertArrayEquals(new Object[]{
              true
          }, (Object[]) resultSet.getArray(1).getArray());
          assertEquals("[true]", resultSet.getString(2));
        }
      }
    }
  }

  /**
   * Compares temporal and interval values in later row positions and subqueries.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void preservesFieldDeclarations(boolean predicate, boolean projection) throws Exception {
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String value : List.of("DATE '2020-01-02'", "TIME '03:04:05.123'",
            "TIMESTAMP '2020-01-02 03:04:05.123456'", "CAST(TIME '03:04:05' AS TIME WITH TIME ZONE)",
            "CAST(TIMESTAMP '2020-01-02 03:04:05' AS TIMESTAMP WITH TIME ZONE)", "INTERVAL '1-2' YEAR TO MONTH",
            "INTERVAL '2 03:04:05' DAY TO SECOND")) {
          for (String operator : List.of("=", "= ANY", "= ALL", "IN")) {
            String expression = "(1, " + value + ") " + operator + " (SELECT 1, " + value + ")";
            assertEquals(List.of(List.of(true)), rows(connection, "SELECT " + expression, prepared), expression);
          }
        }
      }
    }
  }

  /**
   * Quantifies degree-one rows over array operands like scalar quantification
   * (8.9).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture creation or querying fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void quantifiesRowsOverArrays(boolean predicate, boolean projection) throws Exception {
    writeIntegerFixture(directory);
    String url = "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection;
    try (var connection = DriverManager.getConnection(url)) {
      for (boolean prepared : List.of(false, true)) {
        for (String expression : List.of("ROW(1) = ANY (ARRAY[1, 2])", "ROW(1) = SOME (ARRAY[1, 2])",
            "(SELECT 1) = ANY (ARRAY[1, 2])", "ROW(1) <> ANY (ARRAY[2, 3])", "ROW(1) = ALL (ARRAY[1, 1])",
            "ROW(2) < ALL (ARRAY[3, 4])", "ANY (ARRAY[1, 2]) = ROW(1)", "ROW(1) = ALL (ARRAY[])")) {
          assertEquals(List.of(List.of(true)), rows(connection, "SELECT " + expression, prepared), expression);
        }
        for (String expression : List.of("ROW(1) = ANY (ARRAY[2, 3])", "ROW(1) = ALL (ARRAY[1, 2])",
            "ROW(1) <> ALL (ARRAY[1, 2])", "ROW(1) = ANY (ARRAY[])")) {
          assertEquals(List.of(List.of(false)), rows(connection, "SELECT " + expression, prepared), expression);
        }
        assertEquals(List.of(List.of(1), List.of(1), List.of(3)),
            rows(connection, "SELECT n FROM o WHERE ROW(n) = ANY (ARRAY[1, 3]) ORDER BY n", prepared));
      }
    }
  }

  /**
   * Reports UNKNOWN for a null array quantifier, matching scalar quantification.
   *
   * @throws Exception
   *           if the test predicate cannot be parsed
   */
  @Test
  void quantifiesNullArrayAsUnknown() throws Exception {
    var predicate = JSqlParserSupport.parseExpression("ROW(1) = ANY (ARRAY[1, 2])");
    Boolean result = RowPredicates.evaluate(predicate,
        field -> field instanceof net.sf.jsqlparser.expression.ArrayConstructor
            ? new TemporalOperands.Operand(null, null)
            : new TemporalOperands.Operand(1, null),
        select -> {
          throw new AssertionError("unexpected subquery: " + select);
        }, SqlComparisons::compareOrUnknown, select -> null, select -> null);
    assertNull(result);
  }

  /**
   * Enforces runtime degrees for unresolved subqueries before their cardinality.
   *
   * @throws Exception
   *           if a test predicate cannot be parsed
   */
  @Test
  void validatesRuntimeDegreeBeforeCardinality() throws Exception {
    for (String operator : List.of("=", "<", "IN", "= ANY", "<> ALL")) {
      var predicate = JSqlParserSupport.parseExpression("(1, 2) " + operator + " (SELECT 1, 2)");
      for (List<List<Object>> values : List.<List<List<Object>>>of(List.of(), List.of(List.of(1), List.of(2)))) {
        var result = new SubqueryExecutor.SubqueryResult(List.of("n"), values);
        var error = assertThrows(IllegalArgumentException.class,
            () -> RowPredicates.evaluate(predicate, field -> new TemporalOperands.Operand(1, null), select -> result,
                SqlComparisons::compareOrUnknown, select -> null, select -> null));
        assertEquals("42000", SqlExceptions.findSqlStateFailure(error).getSQLState());
      }
    }
  }

  /**
   * Pulls candidates only until the comparison is decisive, so a later list
   * candidate whose degree preparation resolved is never evaluated, while a
   * non-decisive membership still examines every candidate.
   *
   * @throws Exception
   *           if a test predicate cannot be parsed
   */
  @Test
  void skipsCandidatesAfterDecisiveResult() throws Exception {
    // The first candidate decides both polarities, so the later row subquery
    // - whose degree is statically resolvable and was validated during
    // preparation - is never evaluated.
    assertEquals(Boolean.TRUE,
        evaluateLiterals(JSqlParserSupport.parseExpression("(1, 2) IN ((1, 2), (SELECT 3, 4))")));
    assertEquals(Boolean.FALSE,
        evaluateLiterals(JSqlParserSupport.parseExpression("(1, 2) NOT IN ((1, 2), (SELECT 3, 4))")));
    assertEquals(Boolean.FALSE, evaluateLiterals(JSqlParserSupport.parseExpression("(1, 2) IN ((3, 4), (5, 6))")));
    var comparisons = new AtomicInteger();
    BiFunction<TemporalOperands.Operand, TemporalOperands.Operand, Integer> counting = (left, right) -> {
      comparisons.incrementAndGet();
      return SqlComparisons.compareOrUnknown(left, right);
    };
    Function<Select, SubqueryExecutor.SubqueryResult> failing = select -> {
      throw new AssertionError("unexpected subquery: " + select);
    };
    // ANY stops at the first equal element, ALL at the first unequal one.
    assertEquals(Boolean.TRUE, RowPredicates.evaluate(JSqlParserSupport.parseExpression("ROW(2) = ANY (ARRAY[2, 3])"),
        arrayFields(List.of(2, 3)), failing, counting, select -> 1, select -> null));
    assertEquals(1, comparisons.get());
    comparisons.set(0);
    assertEquals(Boolean.FALSE, RowPredicates.evaluate(JSqlParserSupport.parseExpression("ROW(2) = ALL (ARRAY[1, 2])"),
        arrayFields(List.of(1, 2)), failing, counting, select -> 1, select -> null));
    assertEquals(1, comparisons.get());
    comparisons.set(0);
    // A non-decisive ANY examines every element.
    assertEquals(Boolean.FALSE, RowPredicates.evaluate(JSqlParserSupport.parseExpression("ROW(2) = ANY (ARRAY[3, 4])"),
        arrayFields(List.of(3, 4)), failing, counting, select -> 1, select -> null));
    assertEquals(2, comparisons.get());
  }

  /**
   * Checks a candidate whose degree preparation cannot resolve from its declared
   * column count, without running it: an earlier candidate decides the
   * comparison, yet the degree mismatch still breaks 8.4 SR 2 with 7.3 SR 1, and
   * the degree error (42000) precedes the row-count error (21000) and any
   * execution failure an execution-based check would surface instead.
   *
   * @throws Exception
   *           if a test predicate cannot be parsed
   */
  @Test
  void checksDegreeOfCandidatePreparationCannotResolve() throws Exception {
    // One declared column versus a degree-two predicand: the degree error
    // (42000) wins, and the candidate never executes.
    var predicate = JSqlParserSupport.parseExpression("(1, 2) IN ((1, 2), (SELECT * FROM UNNEST(ARRAY[1, 2]) AS u))");
    var error = assertThrows(IllegalArgumentException.class, () -> RowPredicates.evaluate(predicate,
        field -> new TemporalOperands.Operand(Integer.parseInt(field.toString()), null), select -> {
          throw new AssertionError("unexpected subquery: " + select);
        }, SqlComparisons::compareOrUnknown, select -> null, select -> 1));
    assertEquals("42000", SqlExceptions.findSqlStateFailure(error).getSQLState());
  }

  /**
   * Builds a scalar callback that answers literal fields with 2 and an array
   * operand with the supplied elements.
   *
   * @param elements
   *          array elements to materialize
   * @return the scalar callback for one quantifier test
   */
  private Function<Expression, TemporalOperands.Operand> arrayFields(List<?> elements) {
    return field -> field instanceof net.sf.jsqlparser.expression.ArrayConstructor
        ? new TemporalOperands.Operand(elements, null)
        : new TemporalOperands.Operand(2, null);
  }

  /**
   * Evaluates a test predicate whose fields are its own integer literals and
   * whose subqueries are preparation-resolved, so they stay lazy and must never
   * execute.
   *
   * @param expression
   *          parsed predicate
   * @return the SQL truth value
   */
  private Boolean evaluateLiterals(Expression expression) {
    return RowPredicates.evaluate(expression,
        field -> new TemporalOperands.Operand(Integer.parseInt(field.toString()), null), select -> {
          throw new AssertionError("unexpected subquery: " + select);
        }, SqlComparisons::compareOrUnknown, select -> 1, select -> null);
  }

}
