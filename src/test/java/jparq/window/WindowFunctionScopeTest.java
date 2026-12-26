package jparq.window;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLSyntaxErrorException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies the clause scopes of window functions (#350). The SQL standard
 * permits window functions in the SELECT list and in ORDER BY, and forbids them
 * in WHERE, HAVING, GROUP BY, and join ON conditions. Disallowed uses,
 * including uses in set operation branches, in VALUES rows and table function
 * arguments (#639), and in the subqueries of ANY, ALL, and SOME operands, must
 * be rejected during preparation with SQLState 42000, for plain, parameterized,
 * and time-dependent prepared statements alike, and ORDER BY window functions
 * must be supported by planning their expressions together with the SELECT
 * list. Named windows in ORDER BY, directly or in an ordering key the planner
 * binds to a SELECT-list named window, are rejected during preparation while
 * WINDOW clause definitions are not resolved; an inline window specification in
 * a nested query that references an enclosing query's window rejects as
 * unimplemented when the nested query sits inside the enclosing select list and
 * that list simply contains a window function (7.11 SR 12 and GR 1, the latter
 * counting an ORDER BY window function per 6.10 SR 4 a), and as a syntax error
 * otherwise; a subquery written in the ORDER BY is not standard SQL (7.13 SR 28
 * b) but JParq accepts it as an extension, and within it the region includes
 * the ORDER BY; a positional key after a wildcard select item is resolved by
 * planning instead, because the wildcard's width is only known once the input
 * schema is bound.
 */
class WindowFunctionScopeTest {

  private static Path mtcarsDirectory;

  /**
   * Locate the shared mtcars fixture directory once for every test.
   *
   * @throws Exception
   *           if the fixture is missing from the test classpath
   */
  @BeforeAll
  static void locateFixture() throws Exception {
    mtcarsDirectory = Path.of(WindowFunctionScopeTest.class.getResource("/mtcars.parquet").toURI()).getParent();
  }

  /**
   * Reject window functions in WHERE before any row is read, with and without
   * pushdown.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInWhere(boolean pushdown) throws Exception {
    List<String> queries = List.of("SELECT cyl FROM mtcars WHERE ROW_NUMBER() OVER () > 0",
        "SELECT cyl FROM mtcars WHERE RANK() OVER (ORDER BY mpg) = 1",
        "SELECT cyl, COUNT(*) FROM mtcars WHERE ROW_NUMBER() OVER () > 0 GROUP BY cyl");
    for (String sql : queries) {
      assertRejectedAtPreparation(pushdown, sql, "Window functions are not allowed in the WHERE clause");
    }
  }

  /**
   * Reject window functions in HAVING with and without pushdown.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInHaving(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) FROM mtcars GROUP BY cyl HAVING ROW_NUMBER() OVER () > 0",
        "Window functions are not allowed in the HAVING clause");
  }

  /**
   * Reject window functions in GROUP BY expressions with and without pushdown.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInGroupBy(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT cyl FROM mtcars GROUP BY ROW_NUMBER() OVER ()",
        "Window functions are not allowed in the GROUP BY clause");
  }

  /**
   * Reject window functions in join ON conditions of inner and outer joins,
   * including nested join groups, with and without pushdown.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInJoinOn(boolean pushdown) throws Exception {
    List<String> queries = List.of(
        "SELECT a.cyl FROM mtcars a JOIN mtcars b ON a.cyl = b.cyl AND ROW_NUMBER() OVER () > 0",
        "SELECT a.cyl FROM mtcars a LEFT JOIN mtcars b ON a.cyl = b.cyl AND ROW_NUMBER() OVER () > 0",
        "SELECT a.cyl FROM mtcars a JOIN (mtcars b JOIN mtcars c ON b.cyl = c.cyl AND ROW_NUMBER() OVER () > 0)"
            + " ON a.cyl = b.cyl");
    for (String sql : queries) {
      assertRejectedAtPreparation(pushdown, sql, "Window functions are not allowed in the ON clause");
    }
  }

  /**
   * Reject window functions in the ORDER BY of a set operation, where no
   * surrounding query scope can plan the window state, in the bare and the
   * parenthesized form alike.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInSetOrdering(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars UNION SELECT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER ()",
        "Window functions are not allowed in the ORDER BY clause of a set operation");
    // The parenthesized form carries the set operation's ORDER BY on the
    // ParenthesedSelect itself; it is the same clause.
    assertRejectedAtPreparation(pushdown,
        "(SELECT cyl FROM mtcars UNION SELECT cyl FROM mtcars) ORDER BY ROW_NUMBER() OVER ()",
        "Window functions are not allowed in the ORDER BY clause of a set operation");
  }

  /**
   * Reject window functions in the branches of a set operation during
   * preparation, like plain queries, not only when the branch is executed.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInSetOperationBranches(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WHERE ROW_NUMBER() OVER () > 0 UNION SELECT cyl FROM mtcars",
        "Window functions are not allowed in the WHERE clause");
  }

  /**
   * Reject window functions in VALUES rows and in table function arguments, which
   * sit outside any query specification's select list and ORDER BY, in top-level
   * and nested scopes alike (#639).
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInValuesRowsAndTableFunctionArguments(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT * FROM (VALUES (ROW_NUMBER() OVER ())) v(x)",
        "Window functions are not allowed in the VALUES clause");
    assertRejectedAtPreparation(pushdown, "SELECT * FROM UNNEST(ARRAY[ROW_NUMBER() OVER ()]) t(x)",
        "Window functions are not allowed in a table function argument");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WHERE cyl IN (SELECT x FROM (VALUES (ROW_NUMBER() OVER ())) v(x))",
        "Window functions are not allowed in the VALUES clause");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WHERE cyl IN (SELECT x FROM UNNEST(ARRAY[ROW_NUMBER() OVER ()]) u(x))",
        "Window functions are not allowed in a table function argument");
  }

  /**
   * Reject named windows in ORDER BY: the planner does not resolve WINDOW clause
   * definitions, so sorting by a named window would silently return a wrong
   * order. The rejection runs during preparation, so the parameterized and
   * time-dependent forms, whose planning is deferred to execution, fail at
   * prepareStatement instead of only at executeQuery.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsNamedWindowsInOrderBy(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WINDOW w AS (ORDER BY mpg) ORDER BY ROW_NUMBER() OVER w LIMIT 3",
        "Named windows are not supported: w");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WHERE cyl > ? WINDOW w AS (ORDER BY mpg) ORDER BY ROW_NUMBER() OVER w LIMIT 3",
        "Named windows are not supported: w");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WHERE CURRENT_DATE IS NOT NULL WINDOW w AS (ORDER BY mpg) ORDER BY ROW_NUMBER() OVER w"
            + " LIMIT 3",
        "Named windows are not supported: w");
  }

  /**
   * Rejects an inline window specification that references an existing window by
   * name. The 6.10 SR 11 transformation rewrites the specification into a WINDOW
   * clause definition, so 7.11 SR 10 a requires the referenced name to be in
   * scope, and 7.11 GR 1 i) 4) B and 5) B give the new window the named window's
   * partitioning and ordering. Resolving named windows is unimplemented work
   * (#638), and evaluating the reference while ignoring it would silently return
   * the values of the unnamed specification, so a reference to a window the
   * query's WINDOW clause defines rejects with SQLState 0A000, and a reference to
   * no in-scope window rejects with the 42000 the SR 10 a violation carries. Name
   * equivalence follows the 5.2 identifier rules: unquoted names match
   * case-insensitively (SR 27), an unquoted name matches a quoted name whose body
   * equals its case-normal form (SR 28), and two delimited identifiers match only
   * when their bodies are equal (SR 29). The rejection runs during preparation
   * for plain, parameterized, and time-dependent statements alike.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsInlineWindowSpecificationsThatReferenceNamedWindows(boolean pushdown) throws Exception {
    // The reported shapes: a partitioned window referenced with an ordering, an
    // empty specification, and a specification adding a frame to the named
    // window's partitioning and ordering.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, SUM(carb) OVER (w ORDER BY carb) FROM mtcars WINDOW w AS (PARTITION BY gear)",
        "Inline window specifications referencing a named window are not supported: w");
    assertUnsupportedAtPreparation(pushdown, "SELECT cyl, COUNT(*) OVER (w) FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM mtcars"
            + " WINDOW w AS (PARTITION BY cyl ORDER BY mpg)",
        "Inline window specifications referencing a named window are not supported: w");
    // An undefined name has no window to resolve to; 7.11 SR 10 a rejects it.
    assertRejectedAtPreparation(pushdown, "SELECT cyl, COUNT(*) OVER (undefined_w ORDER BY mpg) FROM mtcars",
        "Window name undefined_w does not refer to a window defined in the WINDOW clause");
    // 5.2 SR 27: unquoted names match case-insensitively in both directions.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (w ORDER BY carb) FROM mtcars WINDOW W AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    // 5.2 SR 29: identically quoted names match.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (\"w\" ORDER BY carb) FROM mtcars WINDOW \"w\" AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: \"w\"");
    // 5.2 SR 28: a regular name matches a quoted name whose body equals its
    // case-normal form, so w matches "W" but not "w".
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (W) FROM mtcars WINDOW \"W\" AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: W");
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (\"W\") FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: \"W\"");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (\"w\" ORDER BY carb) FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Window name \"w\" does not refer to a window defined in the WINDOW clause");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (\"w\" ORDER BY carb) FROM mtcars WINDOW \"W\" AS (PARTITION BY cyl)",
        "Window name \"w\" does not refer to a window defined in the WINDOW clause");
    // The parameterized and time-dependent forms reject at prepareStatement
    // like the plain form; planning never runs for them.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (w) FROM mtcars WHERE cyl > ? WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (w) FROM mtcars WHERE CURRENT_DATE IS NOT NULL WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (undefined_w) FROM mtcars WHERE cyl > ? WINDOW w AS (PARTITION BY cyl)",
        "Window name undefined_w does not refer to a window defined in the WINDOW clause");
  }

  /**
   * Rejects a window reference whose name is out of scope. The 6.10 SR 11
   * transformation rewrites an inline window specification into a window
   * definition inside the nested query, and 7.11 SR 10 a requires that definition
   * to be within the scope of an equivalent window name. The 7.11 SR 12 scope of
   * a window name covers the select list of the query specification containing
   * the WINDOW clause, so a nested query resolves an enclosing name only when it
   * sits inside that region and 7.11 GR 1 a) leaves the enclosing WINDOW clause
   * in effect, which happens only when that region simply contains a window
   * function; a reference outside the scope region, or one the GR 1 a) disregard
   * leaves without a window structure descriptor, rejects with 42000. The
   * in-scope shape rejects as unimplemented instead
   * ({@link #rejectsInlineWindowReferencesToEnclosingWindowClauses(boolean)}). A
   * window definition referencing another window is rejected by the definition
   * check itself
   * ({@link #rejectsWindowDefinitionsThatReferenceNamedWindows(boolean)}), and a
   * CTE body scopes its own query specification.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsInlineWindowReferencesOutsideTheScopeOfTheirDefinition(boolean pushdown) throws Exception {
    // The outer WINDOW clause does not scope the scalar subquery's
    // specification; the name is undefined for it (7.11 SR 12). GR 1 a)
    // disregards a WINDOW clause the select list does not simply contain a
    // window function for, so no window structure descriptor exists for the
    // subquery to reference.
    assertRejectedAtPreparation(pushdown,
        "SELECT (SELECT SUM(carb) OVER (w ORDER BY carb) FROM mtcars) AS n FROM mtcars"
            + " WINDOW w AS (PARTITION BY gear) LIMIT 1",
        "Window name w does not refer to a window defined in the WINDOW clause");
    // A FROM clause subquery sits outside the select list the SR 12 scope
    // covers, so even an enclosing select list with a window function does
    // not bring the name into scope for it.
    assertRejectedAtPreparation(pushdown,
        "SELECT COUNT(*) OVER w FROM (SELECT SUM(carb) OVER (w) FROM mtcars) x" + " WINDOW w AS (PARTITION BY cyl)",
        "Window name w does not refer to a window defined in the WINDOW clause");
    // A CTE body sits in the WITH clause, not in the select list the SR 12
    // scope covers.
    assertRejectedAtPreparation(pushdown,
        "WITH c AS (SELECT SUM(carb) OVER (w) FROM mtcars)"
            + " SELECT cyl, COUNT(*) OVER w FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Window name w does not refer to a window defined in the WINDOW clause");
    // An ORDER BY subquery is not standard SQL (7.13 SR 28 b forbids a query
    // expression in a sort key); within JParq's extension that accepts and
    // executes it, the subquery sits in the region, but the region simply
    // contains no window function: the bounded GR 1 scan stops at the
    // subquery boundary, so GR 1 a) still disregards the WINDOW clause.
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WINDOW w AS (PARTITION BY cyl)"
            + " ORDER BY (SELECT SUM(carb) OVER (w) FROM mtcars LIMIT 1)",
        "Window name w does not refer to a window defined in the WINDOW clause");
    // 5.2 SR 28: the case-normal form of w does not match the delimited body
    // "w", so the enclosing clause defines no equivalent name either.
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w, (SELECT SUM(carb) OVER (\"w\") FROM mtcars LIMIT 1)"
            + " FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Window name \"w\" does not refer to a window defined in the WINDOW clause");
    // The definition check rejects the WINDOW clause before the walk reaches
    // the inline specification that uses the referencing window.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER (w2 ORDER BY carb) FROM mtcars"
            + " WINDOW w AS (PARTITION BY gear), w2 AS (w ORDER BY gear)",
        "Window definitions referencing a named window are not supported: w");
    // The WINDOW clause of a CTE body scopes its own query specification.
    assertUnsupportedAtPreparation(pushdown,
        "WITH c AS (SELECT cyl, COUNT(*) OVER (w ORDER BY carb) AS n FROM mtcars"
            + " WINDOW w AS (PARTITION BY gear)) SELECT * FROM c",
        "Inline window specifications referencing a named window are not supported: w");
  }

  /**
   * Rejects an inline window specification in a nested query that references a
   * window an enclosing query's WINDOW clause defines as unimplemented, with
   * SQLState 0A000. The 6.10 SR 11 transformation rewrites the specification into
   * a window definition inside the nested query; the 7.11 SR 12 scope of the
   * enclosing name covers the select list of the query specification containing
   * the WINDOW clause, which textually contains a scalar subquery written there,
   * and 7.11 GR 1 b) with i) keeps the clause in effect because that select list
   * simply contains a window function; 6.10 SR 4 a counts a window function
   * written in the ORDER BY, which the 7.13 transformation moves into the select
   * list first, so such a window function keeps the clause in effect as well. A
   * nested query written in the ORDER BY itself is not standard SQL (7.13 SR 28 b
   * forbids a query expression in a sort key), but JParq accepts and executes it
   * as an extension, and within that extension the region includes the ORDER BY,
   * so those references reject here like select-list ones. Resolving the
   * reference to the enclosing window's partitioning and ordering is
   * unimplemented work (#638).
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsInlineWindowReferencesToEnclosingWindowClauses(boolean pushdown) throws Exception {
    // The reported shape: the outer select list directly contains a window
    // function, so GR 1 b) keeps the WINDOW clause in effect, and the scalar
    // subquery sits inside the select list SR 12 scopes the name to.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w, (SELECT SUM(carb) OVER (w) FROM mtcars LIMIT 1)"
            + " FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    // The scope region descends through nested queries, so a scalar subquery
    // nested another level inside the select list stays in scope.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT COUNT(*) OVER w, (SELECT (SELECT SUM(carb) OVER (w) FROM mtcars) FROM mtcars)"
            + " FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    // The GR 1 a) scan descends through ordinary expression structure, so a
    // window function inside an arithmetic operand keeps the clause in effect.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT (SELECT SUM(carb) OVER (w) FROM mtcars) + COUNT(*) OVER w AS n FROM mtcars"
            + " WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    // 5.2 SR 28: the case-normal form of w matches the delimited body "W",
    // so the enclosing clause defines an equivalent name.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w, (SELECT SUM(carb) OVER (\"W\") FROM mtcars LIMIT 1)"
            + " FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: \"W\"");
    // The parameterized form rejects at prepareStatement like the plain form.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w, (SELECT SUM(carb) OVER (w) FROM mtcars WHERE cyl > ? LIMIT 1)"
            + " FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    // A nested query's own unrelated WINDOW clause does not shadow the
    // enclosing name; the reference still resolves to the enclosing clause.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w, (SELECT SUM(carb) OVER (w) FROM mtcars"
            + " WINDOW w2 AS (PARTITION BY gear) LIMIT 1) FROM mtcars WINDOW w AS (PARTITION BY cyl)",
        "Inline window specifications referencing a named window are not supported: w");
    // A scalar subquery written in the ORDER BY is not standard SQL (7.13
    // SR 28 b forbids a query expression in a sort key), but JParq accepts
    // and executes it as an extension, and within that extension the region
    // includes the ORDER BY; the outer select list simply contains the
    // window function GR 1 b) needs.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w FROM mtcars WINDOW w AS (PARTITION BY cyl)"
            + " ORDER BY (SELECT SUM(carb) OVER (w) FROM mtcars LIMIT 1)",
        "Inline window specifications referencing a named window are not supported: w");
    // 6.10 SR 4 a counts an ORDER BY window function, which the 7.13
    // transformation moves into the select list before GR 1 applies, so a
    // window function written in the ORDER BY alone keeps the WINDOW clause
    // in effect; the subquery's presence in the region is JParq's ORDER BY
    // extension, as above.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WINDOW w AS (PARTITION BY cyl)"
            + " ORDER BY COUNT(*) OVER w, (SELECT SUM(carb) OVER (w) FROM mtcars LIMIT 1)",
        "Inline window specifications referencing a named window are not supported: w");
  }

  /**
   * Rejects a WINDOW clause definition that references another window by name,
   * whether or not a window function uses the definition. The 7.11 SR 12 scope of
   * a new window name covers the window definitions that follow it and the select
   * list of the query specification that contains the WINDOW clause, so a
   * definition may reference only a window an earlier definition in the same
   * clause names; 7.11 SR 10 a requires that name to be in scope, and 7.11 GR 1
   * i) 4) B and 5) B give the new window the named window's partitioning and
   * ordering. Resolving named windows is unimplemented work (#638), and
   * evaluating the definition while ignoring the reference would silently return
   * the values of an unnamed specification, so a reference to a window an earlier
   * definition names rejects with SQLState 0A000, and a reference to no in-scope
   * window — including a self-reference and a forward reference — rejects with
   * the 42000 the SR 10 a violation carries. Name equivalence follows the 5.2
   * identifier rules.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowDefinitionsThatReferenceNamedWindows(boolean pushdown) throws Exception {
    // The reported shapes: a plain OVER reference to a window whose own
    // definition references an earlier window, without and with a frame
    // inherited over the named window's partitioning and ordering.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w2 FROM mtcars WINDOW w1 AS (PARTITION BY cyl), w2 AS (w1 ORDER BY mpg)",
        "Window definitions referencing a named window are not supported: w1");
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, SUM(carb) OVER w2 FROM mtcars WINDOW w1 AS (PARTITION BY cyl ORDER BY mpg),"
            + " w2 AS (w1 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) LIMIT 3",
        "Window definitions referencing a named window are not supported: w1");
    // An undefined name has no window to resolve to; 7.11 SR 10 a rejects it
    // whether or not a window function references the definition.
    assertRejectedAtPreparation(pushdown, "SELECT cyl, COUNT(*) OVER w2 FROM mtcars WINDOW w2 AS (nope ORDER BY mpg)",
        "Window name nope does not refer to a window defined in the WINDOW clause");
    assertRejectedAtPreparation(pushdown, "SELECT cyl FROM mtcars WINDOW w2 AS (nope ORDER BY mpg) LIMIT 2",
        "Window name nope does not refer to a window defined in the WINDOW clause");
    // 7.11 SR 12 scopes a name to the definitions that follow it, so neither a
    // self-reference nor a forward reference is in scope.
    assertRejectedAtPreparation(pushdown, "SELECT cyl, COUNT(*) OVER w1 FROM mtcars WINDOW w1 AS (w1 ORDER BY mpg)",
        "Window name w1 does not refer to a window defined in the WINDOW clause");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w1 FROM mtcars WINDOW w1 AS (w2 ORDER BY mpg), w2 AS (PARTITION BY cyl)",
        "Window name w2 does not refer to a window defined in the WINDOW clause");
    // 5.2 SR 28 equivalence applies to the definition reference too: the
    // case-normal form of W matches the delimited body "W".
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w2 FROM mtcars WINDOW \"W\" AS (PARTITION BY cyl), w2 AS (W ORDER BY mpg)",
        "Window definitions referencing a named window are not supported: W");
    // A set operation member's WINDOW clause scopes its own definitions.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w2 FROM mtcars WINDOW w1 AS (PARTITION BY cyl), w2 AS (w1 ORDER BY mpg)"
            + " UNION ALL SELECT cyl, 1",
        "Window definitions referencing a named window are not supported: w1");
    // The parameterized and time-dependent forms reject at prepareStatement
    // like the plain form; planning never runs for them.
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w2 FROM mtcars WHERE cyl > ?"
            + " WINDOW w1 AS (PARTITION BY cyl), w2 AS (w1 ORDER BY mpg)",
        "Window definitions referencing a named window are not supported: w1");
    assertUnsupportedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) OVER w2 FROM mtcars WHERE CURRENT_DATE IS NOT NULL"
            + " WINDOW w1 AS (PARTITION BY cyl), w2 AS (w1 ORDER BY mpg)",
        "Window definitions referencing a named window are not supported: w1");
  }

  /**
   * Pins the values of unnamed inline window specifications, the form the
   * named-reference rejection must not affect. A row-count assertion cannot
   * detect an ignored window, so the partition totals are asserted exactly:
   * mtcars has eleven cyl=4 rows, seven cyl=6 rows, and fourteen cyl=8 rows, and
   * a frame spanning the partition returns the same totals.
   *
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @Test
  void keepsUnnamedInlineWindowSpecificationsCorrect() throws Exception {
    try (Connection connection = connection(true)) {
      List<Integer> expected = new ArrayList<>();
      for (int i = 0; i < 11; i++) {
        expected.add(11);
      }
      for (int i = 0; i < 7; i++) {
        expected.add(7);
      }
      for (int i = 0; i < 14; i++) {
        expected.add(14);
      }
      assertEquals(expected,
          columns(connection, "SELECT cyl, COUNT(*) OVER (PARTITION BY cyl) FROM mtcars ORDER BY cyl", 2),
          "the window counts must follow the partitioning");
      assertEquals(expected,
          columns(connection,
              "SELECT cyl, COUNT(*) OVER (PARTITION BY cyl ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
                  + " FROM mtcars ORDER BY cyl",
              2),
          "a frame spanning the partition must keep the partition totals");
      assertEquals(List.of(4, 4, 4),
          columns(connection, "SELECT cyl, COUNT(*) OVER (PARTITION BY cyl ORDER BY mpg ROWS BETWEEN"
              + " UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM mtcars ORDER BY cyl LIMIT 3"));
      assertEquals(List.of(11, 11, 11),
          columns(connection, "SELECT cyl, COUNT(*) OVER (PARTITION BY cyl ORDER BY mpg ROWS BETWEEN"
              + " UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM mtcars ORDER BY cyl LIMIT 3", 2));
    }
  }

  /**
   * Reject ordering by a key the planner binds to a SELECT-list named window: an
   * output alias, which takes precedence over input columns, or a positional
   * reference. The ORDER BY key is evaluated against the unresolved named-window
   * definition, so it would silently return a wrong order. The rejection runs
   * during preparation, so the parameterized and time-dependent forms, whose
   * planning is deferred to execution, fail at prepareStatement instead of only
   * at executeQuery.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsNamedWindowAliasInOrderBy(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown,
        "SELECT mpg, ROW_NUMBER() OVER w AS rn FROM mtcars WINDOW w AS (ORDER BY mpg DESC) ORDER BY rn LIMIT 3",
        "Named windows are not supported: w");
    assertRejectedAtPreparation(pushdown,
        "SELECT mpg, ROW_NUMBER() OVER w AS rn FROM mtcars WINDOW w AS (ORDER BY mpg DESC) ORDER BY 2 LIMIT 3",
        "Named windows are not supported: w");
    assertRejectedAtPreparation(pushdown,
        "SELECT model, ROW_NUMBER() OVER w AS rn FROM mtcars WHERE cyl = ? WINDOW w AS (ORDER BY mpg) ORDER BY rn",
        "Named windows are not supported: w");
    assertRejectedAtPreparation(pushdown,
        "SELECT mpg, ROW_NUMBER() OVER w AS rn FROM mtcars WHERE CURRENT_DATE IS NOT NULL"
            + " WINDOW w AS (ORDER BY mpg DESC) ORDER BY rn LIMIT 3",
        "Named windows are not supported: w");
  }

  /**
   * A positional ORDER BY reference after a wildcard select item must not be
   * checked against the raw select list, where the wildcard is a single item: the
   * planner expands the wildcard before resolving positions, and its width is
   * only known once the input schema is bound, so preparation must accept the key
   * and planning must resolve it. A key that names the named window through the
   * expansion, or the window's output alias, is rejected with 42000 whenever the
   * query plans, at preparation for the plain form and at execution for the
   * parameterized one.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void ordersPositionallyAfterWildcardSelectItems(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      List<Integer> expected = columns(connection, "SELECT mpg FROM mtcars ORDER BY mpg LIMIT 3");
      List<Integer> star = columns(connection,
          "SELECT *, ROW_NUMBER() OVER w AS rn FROM mtcars WINDOW w AS (ORDER BY mpg) ORDER BY 2 LIMIT 3", 2);
      assertEquals(expected, star, "the position after a star must resolve in the expanded select list");
      List<Integer> tableStar = columns(connection,
          "SELECT m.*, ROW_NUMBER() OVER w AS rn FROM mtcars m WINDOW w AS (ORDER BY mpg) ORDER BY 2 LIMIT 3", 2);
      assertEquals(expected, tableStar, "the position after a table star must resolve in the expanded select list");
      // The window sits at position 13 of the expanded list, which preparation
      // cannot see; the planner rejects the key when the query plans.
      assertRejectedAtPreparation(pushdown,
          "SELECT *, ROW_NUMBER() OVER w FROM mtcars WINDOW w AS (ORDER BY mpg DESC) ORDER BY 13 LIMIT 3",
          "Named windows are not supported: w");
      try (PreparedStatement statement = connection.prepareStatement(
          "SELECT *, ROW_NUMBER() OVER w FROM mtcars WHERE cyl = ? WINDOW w AS (ORDER BY mpg DESC) ORDER BY 13 LIMIT"
              + " 3")) {
        statement.setInt(1, 4);
        SQLException failure = assertThrowsSyntax(() -> statement.executeQuery());
        assertEquals("42000", failure.getSQLState());
        assertTrue(rootMessage(failure).contains("Named windows are not supported: w"),
            "expected 'Named windows are not supported: w' in: " + rootMessage(failure));
      }
      // An output alias is position independent, so the wildcard does not
      // shield it; the rejection still runs at preparation.
      assertRejectedAtPreparation(pushdown,
          "SELECT *, ROW_NUMBER() OVER w AS rn FROM mtcars WHERE cyl = ? WINDOW w AS (ORDER BY mpg) ORDER BY rn",
          "Named windows are not supported: w");
    }
  }

  /**
   * Keep nested query scopes separate: a window function in the subquery's own
   * SELECT list or ORDER BY is legal in that scope, whatever clause of the
   * enclosing query the subquery sits in, while one in a subquery's disallowed
   * clause is rejected during preparation, before the subquery can run,
   * independent of data and pushdown. Subqueries in the SELECT list and in a
   * nested query's FROM, join, and WITH are discovered as well, as are the
   * disallowed clauses of a nested set operation's branches, WITH items, and
   * ORDER BY, of table function arguments, and of VALUES predicate subqueries.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void nestedQueryScopesRetainTheirWindowFunctions(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      assertEquals(32, rows(connection,
          "SELECT cyl FROM mtcars WHERE cyl IN (SELECT b.cyl FROM mtcars b ORDER BY ROW_NUMBER() OVER ())"));
      // A window in the subquery's own SELECT list is legal in that scope
      // wherever the subquery appears; the enclosing clause's context must not
      // leak into the nested scope.
      assertEquals(List.of(32),
          columns(connection, "SELECT COUNT(*) FROM mtcars WHERE cyl IN (SELECT ROW_NUMBER() OVER () FROM mtcars b)"));
      assertEquals(3, rows(connection, "SELECT cyl FROM mtcars GROUP BY cyl HAVING COUNT(*) >"
          + " (SELECT MAX(x.rn) - 30 FROM (SELECT ROW_NUMBER() OVER () AS rn FROM mtcars) x)"));
      assertEquals(List.of(366), columns(connection,
          "SELECT COUNT(*) FROM mtcars a JOIN mtcars b ON a.cyl = b.cyl AND EXISTS (SELECT ROW_NUMBER() OVER () FROM"
              + " mtcars c)"));
      assertEquals(3,
          rows(connection,
              "SELECT COUNT(*) FROM mtcars GROUP BY cyl + (SELECT MIN(rn) FROM (SELECT ROW_NUMBER() OVER () AS rn FROM"
                  + " mtcars) s)"));
      assertEquals(List.of(32), columns(connection,
          "SELECT COUNT(*) FROM mtcars WHERE cyl IN (WITH t AS (SELECT ROW_NUMBER() OVER () AS rn FROM mtcars) SELECT"
              + " rn FROM t)"));
      assertEquals(List.of(32), columns(connection,
          "SELECT COUNT(*) FROM mtcars WHERE cyl < ANY (SELECT ROW_NUMBER() OVER () FROM mtcars b)"));
      assertEquals(List.of(32), columns(connection, "SELECT COUNT(*) FROM mtcars WHERE cyl IN"
          + " (SELECT rn FROM (SELECT ROW_NUMBER() OVER () AS rn FROM mtcars) x)"));
      // A parenthesized plain select is not a set operation, so its ORDER BY is
      // accepted, not rejected. The clause is silently dropped until #412 is
      // fixed, so only the row count is pinned, not any ordering.
      assertEquals(32, rows(connection, "(SELECT cyl FROM mtcars) ORDER BY ROW_NUMBER() OVER (ORDER BY cyl)"));
    }
    List<String> whereWindows = List.of(
        "SELECT cyl FROM mtcars WHERE cyl IN (SELECT b.cyl FROM mtcars b WHERE ROW_NUMBER() OVER () > 0)",
        "SELECT (SELECT MAX(b.cyl) FROM mtcars b WHERE ROW_NUMBER() OVER () > 0) FROM mtcars WHERE cyl > 100",
        "SELECT CASE WHEN cyl > 100 THEN (SELECT MAX(b.cyl) FROM mtcars b WHERE ROW_NUMBER() OVER () > 0) ELSE 0"
            + " END FROM mtcars LIMIT 1",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (SELECT s.cyl FROM (SELECT b.cyl FROM mtcars b WHERE"
            + " ROW_NUMBER() OVER () > 0) s)",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (SELECT b.cyl FROM mtcars b JOIN (SELECT c.cyl FROM"
            + " mtcars c WHERE ROW_NUMBER() OVER () > 0) s ON b.cyl = s.cyl)",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (WITH t AS (SELECT b.cyl FROM mtcars b WHERE"
            + " ROW_NUMBER() OVER () > 0) SELECT cyl FROM t)",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (SELECT (SELECT MAX(c.cyl) FROM mtcars c WHERE"
            + " ROW_NUMBER() OVER () > 0) FROM mtcars b)",
        "SELECT a.cyl FROM mtcars a CROSS JOIN LATERAL (SELECT c.cyl FROM mtcars c WHERE ROW_NUMBER() OVER () > 0)"
            + " s",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (WITH t AS (SELECT b.cyl FROM mtcars b WHERE"
            + " ROW_NUMBER() OVER () > 0) SELECT cyl FROM t UNION SELECT cyl FROM t)",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (SELECT x FROM UNNEST(ARRAY[(SELECT MAX(c.cyl) FROM"
            + " mtcars c WHERE ROW_NUMBER() OVER () > 0)]) u(x))",
        "SELECT cyl FROM mtcars WHERE EXISTS (VALUES ((SELECT MAX(c.cyl) FROM mtcars c WHERE ROW_NUMBER() OVER ()"
            + " > 0)))",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (VALUES ((SELECT MAX(c.cyl) FROM mtcars c WHERE"
            + " ROW_NUMBER() OVER () > 0)))");
    for (String sql : whereWindows) {
      assertRejectedAtPreparation(pushdown, sql, "Window functions are not allowed in the WHERE clause");
    }
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (SELECT b.cyl FROM (mtcars b JOIN mtcars c ON b.cyl = c.cyl"
            + " AND ROW_NUMBER() OVER () > 0))",
        "Window functions are not allowed in the ON clause");
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl IN (SELECT cyl FROM mtcars UNION SELECT cyl FROM mtcars"
            + " ORDER BY ROW_NUMBER() OVER ())",
        "Window functions are not allowed in the ORDER BY clause of a set operation");
  }

  /**
   * Order rows by a window function expression, matching the ordering implied by
   * the window's ORDER BY, with and without pushdown.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void ordersByWindowFunctionExpressions(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      List<Integer> expected = columns(connection, "SELECT cyl FROM mtcars ORDER BY cyl");
      List<Integer> actual = columns(connection, "SELECT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER (ORDER BY cyl)");
      assertEquals(expected, actual, "ROW_NUMBER() OVER (ORDER BY cyl) must sort like ORDER BY cyl");

      List<Integer> inputOrder = columns(connection, "SELECT cyl FROM mtcars");
      List<Integer> rowNumberOrder = columns(connection, "SELECT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER ()");
      assertEquals(inputOrder, rowNumberOrder, "ROW_NUMBER() OVER () must retain the input row order");
    }
  }

  /**
   * Order rows by an alias that denotes a window function expression.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void ordersByWindowFunctionAliases(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      List<Integer> sequence = new ArrayList<>(32);
      for (int rn = 1; rn <= 32; rn++) {
        sequence.add(rn);
      }
      List<Integer> ascending = columns(connection,
          "SELECT ROW_NUMBER() OVER (ORDER BY mpg) AS rn FROM mtcars ORDER BY rn");
      assertEquals(sequence, ascending, "alias must resolve to the window expression");
      List<Integer> reversed = new ArrayList<>(32);
      for (int i = sequence.size() - 1; i >= 0; i--) {
        reversed.add(sequence.get(i));
      }
      List<Integer> descending = columns(connection,
          "SELECT ROW_NUMBER() OVER (ORDER BY mpg) AS rn FROM mtcars ORDER BY rn DESC");
      assertEquals(reversed, descending, "DESC must invert the window ordering");
    }
  }

  /**
   * Combine ORDER BY window functions with LIMIT and empty input.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void ordersByWindowFunctionsWithLimitAndEmptyInput(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      assertEquals(List.of(4, 4, 4, 4, 4),
          columns(connection, "SELECT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER (ORDER BY cyl) LIMIT 5"),
          "LIMIT must apply after sorting by the window function");
      assertEquals(0,
          rows(connection, "SELECT cyl FROM mtcars WHERE cyl > 100 ORDER BY ROW_NUMBER() OVER (ORDER BY cyl)"),
          "an empty input must not evaluate the window function");
    }
  }

  /**
   * Report an unknown window function name in ORDER BY the same way the SELECT
   * list does.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void reportsUnknownWindowFunctionInOrderBy(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT cyl FROM mtcars ORDER BY NO_SUCH(cyl) OVER ()",
        "Unsupported window function: NO_SUCH");
  }

  /**
   * Support ORDER BY window functions through prepared statements, including
   * parameterized statements whose planning is deferred to execution.
   *
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @Test
  void preparedStatementSupportsOrderByWindowFunctions() throws Exception {
    try (Connection connection = connection(true)) {
      try (PreparedStatement statement = connection
          .prepareStatement("SELECT cyl FROM mtcars WHERE cyl > ? ORDER BY ROW_NUMBER() OVER (ORDER BY cyl)")) {
        statement.setInt(1, 4);
        try (ResultSet resultSet = statement.executeQuery()) {
          List<Integer> actual = new ArrayList<>();
          while (resultSet.next()) {
            actual.add(resultSet.getInt(1));
          }
          assertEquals(evensThenEights(), actual, "deferred planning must plan the ORDER BY window");
        }
      }
    }
  }

  /**
   * Reject a parameterized WHERE window function during preparation, before the
   * deferred planning at execution, with the same 42000 classification.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void parameterizedWhereWindowIsRejectedAtPreparation(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT cyl FROM mtcars WHERE cyl > ? AND ROW_NUMBER() OVER () > 0",
        "Window functions are not allowed in the WHERE clause");
  }

  /**
   * Reject a WHERE window function in a time-dependent prepared statement during
   * preparation, not only in the deferred planning at execution.
   *
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @Test
  void timeDependentWhereWindowIsRejectedAtPreparation() throws Exception {
    assertRejectedAtPreparation(true,
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND CURRENT_DATE IS NOT NULL AND ROW_NUMBER() OVER () > 0",
        "Window functions are not allowed in the WHERE clause");
  }

  /**
   * Reject a window function in the subquery of an ANY, ALL, or SOME operand
   * during preparation; the default expression traversal does not descend into
   * those operands, so the walker must visit them explicitly.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInQuantifiedSubqueries(boolean pushdown) throws Exception {
    List<String> queries = List.of(
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl < ANY (SELECT b.cyl FROM mtcars b WHERE ROW_NUMBER() OVER ()"
            + " > 0)",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl > ALL (SELECT b.cyl FROM mtcars b WHERE ROW_NUMBER() OVER ()"
            + " > 0)",
        "SELECT cyl FROM mtcars WHERE cyl > 100 AND cyl < SOME (SELECT b.cyl FROM mtcars b WHERE ROW_NUMBER() OVER ()"
            + " > 0)");
    for (String sql : queries) {
      assertRejectedAtPreparation(pushdown, sql, "Window functions are not allowed in the WHERE clause");
    }
  }

  /**
   * Keep the window functions of a quantified subquery's own ORDER BY: they are
   * legal in that scope and the comparison still executes.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void quantifiedSubqueriesKeepTheirWindowFunctions(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      assertEquals(18, rows(connection,
          "SELECT cyl FROM mtcars WHERE cyl < ANY (SELECT b.cyl FROM mtcars b ORDER BY ROW_NUMBER() OVER ())"));
    }
  }

  /**
   * Keep WITHIN GROUP aggregates out of the window clause rejection: they are not
   * window functions. A grouped query reports them as unsupported WITHIN GROUP
   * with SQLState 42000 during preparation, not as a window function in a
   * disallowed clause. Accepting an aggregate directly in WHERE is a separate
   * standard deviation tracked by #642 and is not pinned here.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void withinGroupAggregatesAreNotWindowClauses(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) FROM mtcars GROUP BY cyl HAVING PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY mpg) > 1",
        "WITHIN GROUP is not supported: PERCENTILE_CONT");
  }

  /**
   * Reject a window function in a subquery of the ORDER BY during preparation,
   * for join queries and plain queries alike.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsWindowFunctionsInOrderBySubqueries(boolean pushdown) throws Exception {
    List<String> queries = List.of(
        "SELECT a.cyl FROM mtcars a JOIN mtcars b ON a.cyl = b.cyl WHERE a.cyl > 100 ORDER BY (SELECT MAX(c.cyl) FROM"
            + " mtcars c WHERE ROW_NUMBER() OVER () > 0)",
        "SELECT cyl FROM mtcars WHERE cyl > 100 ORDER BY (SELECT MAX(c.cyl) FROM mtcars c WHERE ROW_NUMBER() OVER ()"
            + " > 0)");
    for (String sql : queries) {
      assertRejectedAtPreparation(pushdown, sql, "Window functions are not allowed in the WHERE clause");
    }
  }

  /**
   * Keep the existing rejection of window functions ordered over grouped results.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void groupedQueriesStillRejectWindowOrdering(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown,
        "SELECT cyl, COUNT(*) FROM mtcars GROUP BY cyl ORDER BY RANK() OVER (ORDER BY cyl)",
        "Window functions are not supported in grouped queries");
  }

  /**
   * Support ORDER BY window functions in the materialized input of a derived
   * table.
   *
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @Test
  void derivedTablesSupportOrderByWindowFunctions() throws Exception {
    try (Connection connection = connection(true)) {
      assertEquals(32, rows(connection, "SELECT * FROM (SELECT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER ()) s"));
      assertEquals(32,
          rows(connection, "SELECT cyl FROM (SELECT cyl, ROW_NUMBER() OVER () AS rn FROM mtcars ORDER BY rn) s"));
      assertEquals(columns(connection, "SELECT cyl FROM mtcars ORDER BY cyl"),
          columns(connection,
              "SELECT cyl FROM (SELECT cyl, ROW_NUMBER() OVER (ORDER BY cyl) AS rn FROM mtcars ORDER BY rn) s"),
          "the inner ORDER BY window must order the derived table input");
    }
  }

  /**
   * Assert that a statement is rejected while it is being prepared, before any
   * execution, with SQLState 42000 and the expected diagnostic fragment.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @param sql
   *          query to prepare
   * @param messageFragment
   *          diagnostic fragment that must be reported
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  private static void assertRejectedAtPreparation(boolean pushdown, String sql, String messageFragment)
      throws Exception {
    try (Connection connection = connection(pushdown)) {
      SQLException failure = assertThrowsSyntax(() -> connection.prepareStatement(sql));
      assertEquals("42000", failure.getSQLState(), sql);
      assertTrue(rootMessage(failure).contains(messageFragment),
          "expected '" + messageFragment + "' in: " + rootMessage(failure));
    }
  }

  /**
   * Assert that a statement is rejected while it is being prepared, before any
   * execution, as an unimplemented feature with SQLState 0A000 and the expected
   * diagnostic fragment.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @param sql
   *          query to prepare
   * @param messageFragment
   *          diagnostic fragment that must be reported
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  private static void assertUnsupportedAtPreparation(boolean pushdown, String sql, String messageFragment)
      throws Exception {
    try (Connection connection = connection(pushdown)) {
      SQLFeatureNotSupportedException failure = assertThrows(SQLFeatureNotSupportedException.class,
          () -> connection.prepareStatement(sql), sql);
      assertEquals("0A000", failure.getSQLState(), sql);
      assertTrue(rootMessage(failure).contains(messageFragment),
          "expected '" + messageFragment + "' in: " + rootMessage(failure));
    }
  }

  /**
   * Assert that the supplied action raises a classified syntax failure.
   *
   * @param action
   *          JDBC action to attempt
   * @return the syntax failure for message and state inspection
   */
  private static SQLException assertThrowsSyntax(SqlExecution action) {
    return assertThrows(SQLSyntaxErrorException.class, () -> action.run());
  }

  /**
   * Open a connection to the mtcars fixture with the requested pushdown settings.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @return an open connection to the fixture directory
   * @throws Exception
   *           if the connection cannot be opened
   */
  private static Connection connection(boolean pushdown) throws Exception {
    return DriverManager.getConnection(
        "jdbc:jparq:" + mtcarsDirectory + "?predicatePushdown=" + pushdown + "&projectionPushdown=" + pushdown);
  }

  /**
   * Read the first column of a query.
   *
   * @param connection
   *          open fixture connection
   * @param sql
   *          query to read
   * @return the column values in result order
   * @throws Exception
   *           if the query fails
   */
  private static List<Integer> columns(Connection connection, String sql) throws Exception {
    return columns(connection, sql, 1);
  }

  /**
   * Read a column of a query.
   *
   * @param connection
   *          open fixture connection
   * @param sql
   *          query to read
   * @param index
   *          1-based index of the column to read
   * @return the column values in result order
   * @throws Exception
   *           if the query fails
   */
  private static List<Integer> columns(Connection connection, String sql, int index) throws Exception {
    List<Integer> values = new ArrayList<>();
    try (PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet resultSet = statement.executeQuery()) {
      while (resultSet.next()) {
        values.add(resultSet.getInt(index));
      }
    }
    return values;
  }

  /**
   * Count the rows returned by a query.
   *
   * @param connection
   *          open fixture connection
   * @param sql
   *          query to count
   * @return the number of returned rows
   * @throws Exception
   *           if the query fails
   */
  private static int rows(Connection connection, String sql) throws Exception {
    try (PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet resultSet = statement.executeQuery()) {
      int count = 0;
      while (resultSet.next()) {
        count++;
      }
      return count;
    }
  }

  /**
   * Extract the innermost failure message of an exception chain.
   *
   * @param failure
   *          JDBC failure to inspect
   * @return the message of the innermost cause
   */
  private static String rootMessage(SQLException failure) {
    Throwable cause = failure;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause.getMessage();
  }

  /**
   * Build the expected ordering for {@code cyl > 4}: the seven six-cylinder rows
   * followed by the fourteen eight-cylinder rows.
   *
   * @return the expected column values
   */
  private static List<Integer> evensThenEights() {
    List<Integer> expected = new ArrayList<>(21);
    for (int i = 0; i < 7; i++) {
      expected.add(6);
    }
    for (int i = 0; i < 14; i++) {
      expected.add(8);
    }
    return expected;
  }

  /**
   * JDBC action that may raise a syntax failure.
   */
  @FunctionalInterface
  private interface SqlExecution {
    /**
     * Run the JDBC action.
     *
     * @throws SQLException
     *           if the action fails
     */
    void run() throws SQLException;
  }
}
