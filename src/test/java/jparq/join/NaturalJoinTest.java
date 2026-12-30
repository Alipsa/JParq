package jparq.join;

import static java.util.Arrays.asList;
import static jparq.support.QueryTestSupport.rows;
import static jparq.support.QueryTestSupport.writeEmptyIntegerFixture;
import static jparq.support.QueryTestSupport.writeIntegerFixture;
import static jparq.support.QueryTestSupport.writePairFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Integration tests for {@code NATURAL JOIN} semantics (7.7 SR 9, GR 1) and its
 * column-count validation in subqueries (issue #390).
 */
class NaturalJoinTest {

  @TempDir
  Path directory;

  /**
   * Reproduces the fixture and result from issue #390 on a physical Parquet
   * table, and checks that the merged column is the only wildcard column.
   *
   * @param pushdown
   *          whether predicate pushdown is enabled
   * @throws Exception
   *           if setup or querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void innerNaturalJoinMergesCommonColumn(boolean pushdown) throws Exception {
    writeIntegerFixture(directory);
    try (var connection = open(pushdown)) {
      String sql = "SELECT * FROM o a NATURAL JOIN o b ORDER BY n";
      assertEquals(List.of(List.of(1), List.of(1), List.of(1), List.of(1), List.of(2), List.of(3)),
          rows(connection, sql, false), sql);
      assertEquals(List.of(List.of(1), List.of(1), List.of(1), List.of(1), List.of(2), List.of(3)),
          rows(connection, sql, true), sql);
      try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
        ResultSetMetaData meta = result.getMetaData();
        assertEquals(1, meta.getColumnCount());
        assertEquals("n", meta.getColumnLabel(1));
      }
      assertEquals(List.of(List.of(2), List.of(3)),
          rows(connection, "SELECT n FROM o a NATURAL JOIN o b WHERE n > 1 ORDER BY n", true));
      assertEquals(List.of(List.of(2, 2)),
          rows(connection, "SELECT a.n, b.n FROM o a NATURAL JOIN o b WHERE n = 2", true));
      assertEquals(List.of(List.of(1)),
          rows(connection, "SELECT n FROM o a NATURAL JOIN o b GROUP BY n HAVING COUNT(*) = 4", true));
    }
  }

  /**
   * Verifies LEFT, RIGHT, and FULL NATURAL JOIN coalesce the merged key from the
   * non-null side and null-extend non-common columns, including NULL join keys.
   *
   * @param pushdown
   *          whether predicate pushdown is enabled
   * @throws Exception
   *           if setup or querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void outerNaturalJoinsCoalesceKeys(boolean pushdown) throws Exception {
    String from = " FROM (VALUES (1, 'a1'), (2, 'a2'), (CAST(NULL AS INTEGER), 'a0')) a(x, l)"
        + " %s JOIN (VALUES (2, 'b2'), (3, 'b3'), (CAST(NULL AS INTEGER), 'b0')) b(x, r)";
    try (var connection = open(pushdown)) {
      assertEquals(List.of(List.of(2, "a2", "b2")),
          rows(connection, "SELECT *" + from.formatted("NATURAL") + " ORDER BY l", false));
      assertEquals(List.of(asList(null, "a0", null), asList(1, "a1", null), asList(2, "a2", "b2")),
          rows(connection, "SELECT *" + from.formatted("NATURAL LEFT") + " ORDER BY l", true));
      assertEquals(List.of(asList(null, null, "b0"), asList(2, "a2", "b2"), asList(3, null, "b3")),
          rows(connection, "SELECT *" + from.formatted("NATURAL RIGHT") + " ORDER BY r", true));
      assertEquals(
          List.of(asList(null, null, "b0"), asList(2, "a2", "b2"), asList(3, null, "b3"), asList(null, "a0", null),
              asList(1, "a1", null)),
          rows(connection, "SELECT *" + from.formatted("NATURAL FULL OUTER") + " ORDER BY r NULLS LAST, l", true));
      assertEquals(List.of(asList(2, "a2", "b2")),
          rows(connection, "SELECT *" + from.formatted("NATURAL FULL") + " WHERE x = 2", true));
      assertEquals(List.of(asList(null, null, "b0"), asList(null, "a0", null)), rows(connection,
          "SELECT *" + from.formatted("NATURAL FULL") + " WHERE x IS NULL ORDER BY l NULLS FIRST", true));
    }
  }

  /**
   * Checks 7.7 SR 9 column order: common columns in left ordinal order first,
   * then remaining left columns, then remaining right columns.
   *
   * @param pushdown
   *          whether predicate pushdown is enabled
   * @throws Exception
   *           if setup or querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void commonColumnsFollowLeftOrdinalOrder(boolean pushdown) throws Exception {
    String sql = "SELECT * FROM (VALUES (1, 10, 100), (2, 20, 200)) l(b, a, c)"
        + " NATURAL JOIN (VALUES (10, 1, 1000), (30, 3, 3000)) r(a, b, d)";
    try (var connection = open(pushdown)) {
      try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
        List<String> labels = new ArrayList<>();
        for (int i = 1; i <= result.getMetaData().getColumnCount(); i++) {
          labels.add(result.getMetaData().getColumnLabel(i));
        }
        assertEquals(List.of("b", "a", "c", "d"), labels);
        assertEquals(1, countRows(result));
      }
      assertEquals(List.of(List.of(1, 10, 100, 1000)), rows(connection, sql, false));
      assertEquals(List.of(List.of(10, 1000, 100, 1)),
          rows(connection, "SELECT a, r.d, c, l.b FROM (VALUES (1, 10, 100)) l(b, a, c)"
              + " NATURAL JOIN (VALUES (10, 1, 1000)) r(a, b, d)", true));
    }
  }

  /**
   * A NATURAL JOIN without common columns uses Cartesian-product matching (7.7 GR
   * 1.c), including outer-join behavior on empty inputs.
   *
   * @param pushdown
   *          whether predicate pushdown is enabled
   * @throws Exception
   *           if setup or querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void noCommonColumnsActsAsCrossProduct(boolean pushdown) throws Exception {
    try (var connection = open(pushdown)) {
      assertEquals(List.of(List.of(1, 10), List.of(1, 20), List.of(2, 10), List.of(2, 20)), rows(connection,
          "SELECT * FROM (VALUES (1), (2)) a(x)" + " NATURAL JOIN (VALUES (10), (20)) b(y) ORDER BY x, y", false));
      assertEquals(List.of(asList(1, null)), rows(connection,
          "SELECT * FROM (VALUES (1)) a(x) NATURAL LEFT JOIN" + " (SELECT CAST(NULL AS INTEGER) AS y WHERE 1 = 0) b",
          true));
    }
  }

  /**
   * Later natural joins match common columns against the accumulated merged row
   * type, and parenthesized groups expose merged columns to outer joins.
   *
   * @param pushdown
   *          whether predicate pushdown is enabled
   * @throws Exception
   *           if setup or querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void chainedAndGroupedNaturalJoins(boolean pushdown) throws Exception {
    writeIntegerFixture(directory);
    try (var connection = open(pushdown)) {
      assertEquals(List.of(List.of(1, 10)),
          rows(connection, "SELECT * FROM (VALUES (1), (2)) a(x) NATURAL JOIN (VALUES (1, 10), (2, 20)) b(x, y)"
              + " NATURAL JOIN (VALUES (10), (99)) c(y) ORDER BY x", false));
      assertEquals(List.of(List.of(1), List.of(1)),
          rows(connection, "SELECT g.n FROM ((VALUES (1), (2)) a(n) NATURAL JOIN (VALUES (1), (3)) b(n)) g"
              + " NATURAL JOIN (VALUES (1), (1)) c(n) ORDER BY g.n", true));
      assertEquals(List.of(List.of(2, "b", "c")),
          rows(connection, "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(x, label)"
              + " NATURAL JOIN (VALUES (2, 'c'), (3, 'd')) u(x, other)", true));
      assertEquals(List.of(List.of(1), List.of(2)),
          rows(connection, "WITH b AS (SELECT n FROM o WHERE n <= 2) SELECT n FROM o a NATURAL JOIN b"
              + " WHERE n IS NOT NULL GROUP BY n ORDER BY n", true));
    }
  }

  /**
   * Positional column aliases rename inputs before common columns are found, and
   * derived tables over NATURAL JOINs export their merged schema.
   *
   * @throws Exception
   *           if setup or querying fails
   */
  @Test
  void columnAliasesAndDerivedNaturalJoins() throws Exception {
    writeIntegerFixture(directory);
    try (var connection = open(true)) {
      assertEquals(List.of(List.of(1), List.of(1), List.of(1), List.of(1), List.of(2), List.of(3)),
          rows(connection, "SELECT x FROM (SELECT * FROM o a(x) NATURAL JOIN o b(x)) d ORDER BY x", false));
      assertEquals(25, rows(connection, "SELECT * FROM o a(x) NATURAL JOIN o b(n)", false).size());
    }
  }

  /**
   * The NATURAL JOIN example that motivated degree validation inside ARRAY
   * subqueries (issues #389 and #390) now executes with a one-column degree.
   *
   * @throws Exception
   *           if setup or querying fails
   */
  @Test
  void arrayOfNaturalJoinSubqueryExecutes() throws Exception {
    writeIntegerFixture(directory);
    try (var connection = open(false);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT ARRAY(SELECT * FROM o a NATURAL JOIN o b ORDER BY n)")) {
      result.next();
      Object[] values = (Object[]) result.getArray(1).getArray();
      assertEquals(List.of(1, 1, 1, 1, 2, 3),
          Arrays.stream(values).map(Number.class::cast).map(Number::intValue).toList());
    }
  }

  /**
   * Delimited and unquoted spellings of the same lowercase name are common
   * columns, matching USING equivalence, while delimited mixed-case names stay
   * distinct (7.7 SR 9.a).
   *
   * @throws Exception
   *           if setup or querying fails
   */
  @Test
  void quotedAndUnquotedCommonNamesMatchLikeUsing() throws Exception {
    writeIntegerFixture(directory);
    try (var connection = open(true)) {
      String cteNatural = "WITH c(\"n\") AS (SELECT n FROM o) SELECT COUNT(*) FROM o NATURAL JOIN c";
      String cteUsing = "WITH c(\"n\") AS (SELECT n FROM o) SELECT COUNT(*) FROM o JOIN c USING (n)";
      assertEquals(scalarLong(connection, cteUsing), scalarLong(connection, cteNatural));
      assertEquals(6L, scalarLong(connection, cteNatural));

      String valuesNatural = "SELECT * FROM o x NATURAL JOIN (VALUES (1)) AS y(\"n\")";
      String valuesUsing = "SELECT * FROM o x JOIN (VALUES (1)) AS y(\"n\") USING (n)";
      assertEquals(rows(connection, valuesUsing, true), rows(connection, valuesNatural, true));
      assertEquals(List.of(List.of(1), List.of(1)), rows(connection, valuesNatural, false));
      try (var statement = connection.createStatement(); var result = statement.executeQuery(valuesNatural)) {
        assertEquals(1, result.getMetaData().getColumnCount());
        assertEquals("n", result.getMetaData().getColumnLabel(1));
      }
      assertEquals(List.of(List.of(1), List.of(1), List.of(1), List.of(1), List.of(2), List.of(3)), rows(connection,
          "SELECT * FROM (SELECT n AS m FROM o) x" + " NATURAL JOIN (SELECT n AS \"m\" FROM o) y ORDER BY m", true));

      // The cross product used to have degree 2 and pass this row predicate; the
      // merged join has degree 1 and must fail the two-column row comparison.
      String rowIn = "SELECT n FROM o x WHERE (n, n) IN"
          + " (SELECT * FROM o x NATURAL JOIN (SELECT n AS \"n\" FROM o) y)";
      var rowError = assertThrows(SQLException.class, () -> rows(connection, rowIn, true), rowIn);
      assertEquals("42000", rowError.getSQLState(), rowIn);

      // Quoted mixed-case "M" and unquoted m are not equivalent names.
      String mixedCase = "SELECT * FROM (SELECT n AS \"M\" FROM o) x NATURAL JOIN (SELECT n AS m FROM o) y";
      assertEquals(25, rows(connection, mixedCase, true).size());
    }
  }

  /**
   * A delimited common column on the LEFT input resolves against an unquoted
   * right column identically to the swapped join or USING (7.7 SR 9.a).
   *
   * @throws Exception
   *           if setup or querying fails
   */
  @Test
  void delimitedLeftCommonNamesResolveLikeUsing() throws Exception {
    writeIntegerFixture(directory);
    List<List<Object>> expected = List.of(List.of(1), List.of(1), List.of(1), List.of(1), List.of(2), List.of(3));
    try (var connection = open(true)) {
      assertEquals(expected,
          rows(connection, "SELECT * FROM (SELECT n AS \"n\" FROM o) x NATURAL JOIN o y ORDER BY n", false));
      assertEquals(6L,
          scalarLong(connection, "WITH c(\"n\") AS (SELECT n FROM o) SELECT COUNT(*) FROM c NATURAL JOIN o"));

      String valuesLeft = "SELECT * FROM (VALUES (1)) AS y(\"n\") NATURAL JOIN o x ORDER BY n";
      String valuesUsing = "SELECT * FROM o x JOIN (VALUES (1)) AS y(\"n\") USING (n) ORDER BY n";
      assertEquals(rows(connection, valuesUsing, true), rows(connection, valuesLeft, true));
      assertEquals(List.of(List.of(1), List.of(1)), rows(connection, valuesLeft, false));

      assertEquals(expected, rows(connection,
          "SELECT * FROM (SELECT n AS \"m\" FROM o) x NATURAL JOIN (SELECT n AS m FROM o) y" + " ORDER BY m", false));
      String fullLeft = "SELECT * FROM (SELECT n AS \"n\" FROM o) x NATURAL FULL JOIN o y ORDER BY n";
      String fullSwapped = "SELECT * FROM o y NATURAL FULL JOIN (SELECT n AS \"n\" FROM o) x ORDER BY n";
      assertEquals(rows(connection, fullSwapped, true), rows(connection, fullLeft, true));
      assertEquals(rows(connection, "SELECT * FROM o x FULL JOIN o y USING (n) ORDER BY n", true),
          rows(connection, fullLeft, true));
      assertEquals(8, rows(connection, fullLeft, false).size());
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT * FROM (SELECT n AS \"n\" FROM o) x NATURAL JOIN o y")) {
        assertEquals(1, result.getMetaData().getColumnCount());
        assertEquals("n", result.getMetaData().getColumnLabel(1));
      }
    }
  }

  /**
   * Common names that match more than one field on either side are rejected with
   * a class-42 SQLState, matching USING (7.7 SR 9.a). Non-common duplicate names
   * on the left alone are not join keys and remain allowed.
   *
   * @throws Exception
   *           if setup or querying fails
   */
  @Test
  void duplicateCommonColumnNamesRejected() throws Exception {
    writePairFixture(directory);
    List<String> invalid = List.of("SELECT * FROM t x CROSS JOIN t y NATURAL JOIN t z",
        "SELECT * FROM t x JOIN t y USING (a) NATURAL JOIN t z",
        "SELECT * FROM t x NATURAL JOIN (SELECT a, b AS a FROM t) y");
    try (var connection = open(true)) {
      for (String sql : invalid) {
        var error = assertThrows(SQLException.class, () -> rows(connection, sql, true), sql);
        assertEquals("42702", error.getSQLState(), sql);
      }
      String nonCommonDuplicates = "SELECT * FROM t x CROSS JOIN t y NATURAL JOIN (VALUES (5)) w(c)";
      assertEquals(9, rows(connection, nonCommonDuplicates, false).size());
    }
  }

  /**
   * Joins without ON or USING are syntax errors with SQLState 42000 (7.7 format,
   * #791), including NATURAL INNER JOIN whose NATURAL flag JSqlParser drops
   * (#792).
   *
   * @throws Exception
   *           if setup fails
   */
  @Test
  void missingJoinSpecificationRejected() throws Exception {
    writeIntegerFixture(directory);
    List<String> forms = List.of("", "INNER ", "LEFT ", "RIGHT ", "FULL ", "NATURAL INNER ");
    try (var connection = open(true)) {
      for (String form : forms) {
        String sql = "SELECT * FROM o x " + form + "JOIN o y";
        var error = assertThrows(SQLException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Invalid NATURAL JOIN combinations are syntax errors carrying SQLState 42000
   * (7.7 format, SR 1 / join specification rules).
   *
   * @param pushdown
   *          whether predicate pushdown is enabled
   * @throws Exception
   *           if setup fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsInvalidNaturalJoinClauses(boolean pushdown) throws Exception {
    writeIntegerFixture(directory);
    List<String> invalid = List.of("SELECT * FROM o a NATURAL JOIN o b ON a.n = b.n",
        "SELECT * FROM o a NATURAL JOIN o b USING (n)", "SELECT * FROM o a NATURAL CROSS JOIN o b");
    try (var connection = open(pushdown)) {
      for (String sql : invalid) {
        var error = assertThrows(SQLException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Opening a reader over an empty NATURAL partner with common columns still
   * yields an empty inner result with the merged schema.
   *
   * @throws Exception
   *           if setup or querying fails
   */
  @Test
  void emptyNaturalPartnerKeepsMergedSchema() throws Exception {
    writeIntegerFixture(directory);
    writeEmptyIntegerFixture(directory);
    try (var connection = open(true);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT * FROM o NATURAL JOIN e")) {
      assertEquals(1, result.getMetaData().getColumnCount());
      assertEquals("n", result.getMetaData().getColumnLabel(1));
      assertEquals(0, countRows(result));
    }
  }

  private java.sql.Connection open(boolean pushdown) throws SQLException {
    return DriverManager.getConnection("jdbc:jparq:" + directory + "?predicatePushdown=" + pushdown);
  }

  private static long scalarLong(java.sql.Connection connection, String sql) throws SQLException {
    try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
      result.next();
      return result.getLong(1);
    }
  }

  private static int countRows(java.sql.ResultSet result) throws SQLException {
    int count = 0;
    while (result.next()) {
      count++;
    }
    return count;
  }

}
