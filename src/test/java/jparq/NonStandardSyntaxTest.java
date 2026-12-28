package jparq;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import org.junit.jupiter.api.Test;

/**
 * Verifies that JParq rejects the query syntax ISO/IEC 9075-2 forbids — the
 * shapes the relaxed JSqlParser 5.4.334 grammar accepts (FROM-first query
 * specifications, doubled unary signs, the {@code ==} comparison operator,
 * chained IS tests, and non-value operands of IS NULL tests) and the literals
 * whose value violates their Syntax Rule (approximate numeric literals that
 * overflow the approximate range) — in every query scope, including VALUES rows
 * in FROM position, and that the legal neighbors of those shapes still run.
 */
class NonStandardSyntaxTest {

  /**
   * Opens the shared Parquet fixtures.
   *
   * @return a JDBC connection
   * @throws SQLException
   *           if connection setup fails
   */
  private Connection connect() throws SQLException {
    return DriverManager.getConnection("jdbc:jparq:" + Path.of("src/test/resources").toAbsolutePath());
  }

  /**
   * Asserts that preparing the query fails with SQLState 42000.
   *
   * @param sql
   *          query to prepare
   * @throws SQLException
   *           if connection setup fails
   */
  private void assertRejected(String sql) throws SQLException {
    try (Connection connection = connect()) {
      var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
      assertEquals("42000", error.getSQLState(), sql);
    }
  }

  /**
   * Counts the rows a query returns.
   *
   * @param sql
   *          query to execute
   * @return the number of result rows
   * @throws SQLException
   *           if preparation or execution fails
   */
  private int countRows(String sql) throws SQLException {
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet rows = statement.executeQuery()) {
      int count = 0;
      while (rows.next()) {
        count++;
      }
      return count;
    }
  }

  /**
   * Asserts that a single-row query evaluates its first column to the expected
   * boolean.
   *
   * @param sql
   *          query to execute
   * @param expected
   *          the boolean value the first column must carry
   * @throws SQLException
   *           if preparation or execution fails
   */
  private void assertEvaluatesTo(String sql, boolean expected) throws SQLException {
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet rows = statement.executeQuery()) {
      assertTrue(rows.next(), sql);
      assertEquals(expected, rows.getBoolean(1), sql);
    }
  }

  /**
   * Rejects FROM-first query specifications at the top level and as set operation
   * operands; the 7.12 &lt;query specification&gt; Format puts SELECT before the
   * select list and the table expression.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsFromFirstSelects() throws SQLException {
    for (String sql : new String[]{
        "SELECT carb except FROM mtcars", "SELECT carb union FROM mtcars", "SELECT carb minus FROM mtcars",
        "SELECT carb FROM mtcars UNION FROM mtcars", "FROM mtcars SELECT carb WHERE carb = 8",
        "FROM mtcars SELECT carb UNION ALL SELECT carb FROM mtcars",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects FROM-first query specifications in nested scopes that execution might
   * skip.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsFromFirstSelectsInNestedScopes() throws SQLException {
    for (String sql : new String[]{
        "SELECT * FROM (FROM mtcars SELECT carb) nested LIMIT 1", "WITH c AS (FROM mtcars SELECT carb) SELECT * FROM c",
        "SELECT (SELECT COUNT(*) FROM (FROM mtcars SELECT carb) nested) AS n",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects doubled unary signs; the 6.27 &lt;factor&gt; production allows at
   * most one sign per numeric value, so nested signs need parentheses.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsDoubledUnarySigns() throws SQLException {
    for (String sql : new String[]{
        "SELECT - - 1", "SELECT + + 1", "SELECT - - carb FROM mtcars", "SELECT - - - 1",
        "SELECT carb FROM mtcars WHERE carb = - -1", "SELECT carb FROM mtcars ORDER BY - -1",
        "SELECT (SELECT - -1) AS n", "WITH c AS (SELECT - -1 AS n FROM mtcars) SELECT * FROM c",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects the {@code ==} comparison operator at prepare time; the 8.2 &lt;comp
   * op&gt; production defines only the standard six comparison operators.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsDoubleEqualsOperator() throws SQLException {
    for (String sql : new String[]{
        "SELECT carb FROM mtcars WHERE carb == 8", "SELECT 1 == 1",
        "SELECT carb FROM mtcars WHERE carb == ANY (SELECT carb FROM mtcars)",
        "SELECT carb FROM mtcars PREWHERE carb == 8", "SELECT (SELECT 1 FROM mtcars WHERE carb == 8) AS n",
        "WITH c AS (SELECT carb FROM mtcars WHERE carb == 8) SELECT * FROM c",
        "SELECT carb FROM mtcars UNION ALL SELECT carb FROM mtcars WHERE carb == 8",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects the {@code **} exponentiation operator at prepare time; the 6.27
   * &lt;numeric value expression&gt; Format has no exponentiation operator —
   * exponentiation is the POWER function — and the 5.4 grammar rejects every
   * {@code **} form at parse time while the Manticore grammar parses it into an
   * Exponentiation node the evaluator does not support.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsNonStandardExponentiationOperator() throws SQLException {
    for (String sql : new String[]{
        "SELECT 2 ** 3 FROM mtcars", "SELECT carb FROM mtcars WHERE carb ** 2 > 4",
        "SELECT 2 ** 3 FROM mtcars WHERE carb > 100", "SELECT carb FROM mtcars PREWHERE carb ** 2 > 4",
        "SELECT (SELECT 2 ** 3 FROM mtcars) AS n", "WITH c AS (SELECT 2 ** 3 AS n FROM mtcars) SELECT * FROM c",
        "SELECT 2 ** 3 FROM mtcars UNION ALL SELECT 1 ** 2 FROM mtcars",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects approximate numeric literals that overflow the approximate range at
   * prepare time; the 5.3 SR 23 Syntax Rule requires the value of an
   * &lt;approximate numeric literal&gt; to be no greater than the maximum value
   * representable in the approximate numeric types, and NOTE 111 makes that
   * overflow the literal's only syntax error, so the rejection does not depend on
   * rows — {@code WHERE 1 = 0} fails like any other invalid syntax.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsOverflowingApproximateLiterals() throws SQLException {
    for (String sql : new String[]{
        "SELECT 1e400", "SELECT 1e400 FROM mtcars", "SELECT 1e400 FROM mtcars WHERE 1 = 0", "SELECT 1e999999999",
        "SELECT 1e2000 / 0", "SELECT -1e400", "SELECT 1e999 + 1e-1000", "SELECT SUM(1e400) FROM mtcars",
        "SELECT b FROM (SELECT 1e400 b FROM mtcars) d LIMIT 1", "SELECT x FROM (VALUES (1e400)) v(x)",
        "SELECT cyl FROM mtcars WHERE cyl / 1e400 > 0", "WITH c AS (SELECT 1e400 AS n FROM mtcars) SELECT * FROM c",
        "SELECT (SELECT 1e400 FROM mtcars) AS n", "SELECT carb FROM mtcars ORDER BY 1e400",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Runs the approximate numeric literals that stay valid: in-range values, zeros
   * at any exponent, and underflowing literals, whose value is the rounded zero
   * (5.3 GR 5; NOTE 111 makes underflow no syntax error).
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void acceptsValidApproximateLiterals() throws SQLException {
    try (Connection connection = connect()) {
      assertDoesNotThrow(() -> connection
          .prepareStatement("SELECT 1e308, 1e-320, 0e2000, 1e-400, -0e0, 3.5e0, 2.5 FROM mtcars WHERE 1 = 0"));
      assertDoesNotThrow(() -> connection.prepareStatement("SELECT 1e-400 FROM mtcars ORDER BY 1e308"));
    }
    assertEquals(1, countRows("SELECT 1e-400"));
  }

  /**
   * Rejects non-standard syntax inside VALUES rows in FROM position, which the
   * parser wraps in a ParenthesedFromItem around a Values node.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsNonStandardSyntaxInValuesFromItems() throws SQLException {
    for (String sql : new String[]{
        "SELECT * FROM (VALUES (- - 1)) v(x)", "SELECT * FROM mtcars m JOIN (VALUES (- - 1)) AS v(x) ON true LIMIT 1",
        "SELECT * FROM ((VALUES (- - 1)) AS v(x) JOIN mtcars m ON true) LIMIT 1",
        "WITH c AS (SELECT * FROM (VALUES (- - 1)) v(x)) SELECT * FROM c",
        "SELECT (SELECT x FROM (VALUES (- - 1)) v(x))", "SELECT * FROM (VALUES (1 == 1)) v(x)",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects non-standard syntax in the ORDER BY, LIMIT, OFFSET, and FETCH clauses
   * of the query shapes whose own clauses execution might skip — the parenthesed
   * selects and the top-level VALUES queries — and in the row-count clauses of
   * every query shape. The 5.4 grammar rejected these shapes with the same
   * SQLState everywhere they appear.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsNonStandardSyntaxInClauseExpressionsOfEveryQueryShape() throws SQLException {
    for (String sql : new String[]{
        "(SELECT carb FROM mtcars) ORDER BY - - carb", "(SELECT carb FROM mtcars) ORDER BY carb ** 2",
        "(SELECT carb FROM mtcars) ORDER BY carb == 1", "(SELECT carb FROM mtcars) ORDER BY carb = 8 IS NULL",
        "(SELECT carb FROM mtcars) ORDER BY carb IS NULL IS NULL",
        "WITH c AS ((SELECT carb FROM mtcars) ORDER BY - - carb) SELECT * FROM c",
        "(SELECT carb FROM mtcars) ORDER BY 1 LIMIT 2 ** 3", "(SELECT carb FROM mtcars) ORDER BY 1 OFFSET - - 1",
        "(SELECT carb FROM mtcars) FETCH FIRST 2 ** 3 ROWS ONLY", "VALUES (1), (2) ORDER BY - - 1",
        "VALUES (1), (2) ORDER BY 1 LIMIT 2 ** 3", "VALUES (1) ORDER BY 1 OFFSET - - 1",
        "SELECT carb FROM mtcars LIMIT carb ** 2", "SELECT carb FROM mtcars ORDER BY 1 OFFSET - - 1",
        "SELECT carb FROM mtcars FETCH FIRST 2 ** 3 ROWS ONLY",
        "SELECT (SELECT carb FROM mtcars ORDER BY - - 1) AS n FROM mtcars LIMIT 1",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects chained IS tests; the 6.35 &lt;boolean test&gt; Format applies
   * {@code IS [ NOT ] <truth value>} to a &lt;boolean primary&gt;, and the 8.8
   * &lt;null predicate&gt; applies {@code IS NULL} to a &lt;row value
   * predicand&gt;, so a chain needs parentheses.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsChainedIsTests() throws SQLException {
    for (String sql : new String[]{
        "SELECT TRUE IS TRUE IS TRUE", "SELECT TRUE IS NOT TRUE IS TRUE",
        "SELECT carb FROM mtcars WHERE carb IS NULL IS NULL LIMIT 1",
        "SELECT carb FROM mtcars WHERE (carb = 8) IS TRUE IS NOT FALSE LIMIT 1",
        "SELECT 1 FROM mtcars HAVING TRUE IS TRUE IS TRUE", "SELECT 1 IS TRUE IS TRUE",
        "SELECT TRUE IS TRUE IS UNKNOWN", "SELECT carb FROM mtcars WHERE carb IS UNKNOWN IS TRUE LIMIT 1",
        "SELECT (SELECT carb FROM mtcars WHERE carb IS NULL IS NULL) AS n",
        "WITH c AS (SELECT carb FROM mtcars WHERE carb IS NULL IS NULL) SELECT * FROM c",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects unparenthesized predicate operands of IS NULL tests; the 8.8 &lt;null
   * predicate&gt; applies {@code IS [ NOT ] NULL} to a &lt;row value
   * predicand&gt; (7.2), which a comparison, IN, BETWEEN, LIKE, DISTINCT,
   * OVERLAPS, quantified comparison, or the dialect {@code ~}, {@code @@},
   * {@code @>}, and {@code <@} operators is not.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsPredicateOperandsOfIsNull() throws SQLException {
    for (String sql : new String[]{
        "SELECT carb = 8 IS NULL FROM mtcars", "SELECT carb FROM mtcars WHERE carb = 8 IS NULL",
        "SELECT NOT carb = 8 IS NULL FROM mtcars", "SELECT carb <> 8 IS NULL FROM mtcars",
        "SELECT carb < 8 IS NULL FROM mtcars", "SELECT carb > 8 IS NULL FROM mtcars",
        "SELECT carb IN (8) IS NULL FROM mtcars", "SELECT carb NOT IN (8) IS NULL FROM mtcars",
        "SELECT carb BETWEEN 1 AND 2 IS NULL FROM mtcars", "SELECT carb LIKE '8' IS NULL FROM mtcars",
        "SELECT carb NOT LIKE '8' IS NULL FROM mtcars", "SELECT carb SIMILAR TO '8' IS NULL FROM mtcars",
        "SELECT carb IS DISTINCT FROM 8 IS NULL FROM mtcars", "SELECT carb ~ '8' IS NULL FROM mtcars",
        "SELECT carb = ANY (SELECT carb FROM mtcars) IS NULL FROM mtcars",
        "SELECT carb > ALL (SELECT carb FROM mtcars) IS NULL FROM mtcars",
        "SELECT carb FROM mtcars WHERE (DATE '2020-01-01', DATE '2020-02-01') OVERLAPS"
            + " (DATE '2020-01-15', DATE '2020-03-01') IS NULL",
        "SELECT carb FROM mtcars WHERE carb > 100 AND (DATE '2020-01-01', DATE '2020-02-01') OVERLAPS"
            + " (DATE '2020-01-15', DATE '2020-03-01') IS NULL",
        "SELECT carb FROM mtcars WHERE (DATE '2020-01-01', DATE '2020-02-01') OVERLAPS"
            + " (DATE '2020-01-15', DATE '2020-03-01') IS NOT NULL",
        "SELECT (SELECT carb FROM mtcars WHERE (DATE '2020-01-01', DATE '2020-02-01') OVERLAPS"
            + " (DATE '2020-01-15', DATE '2020-03-01') IS NULL) AS n",
        "SELECT carb FROM mtcars WHERE model @@ 'M' IS NULL LIMIT 1",
        "SELECT carb FROM mtcars WHERE carb > 100 AND model @@ 'M' IS NULL", "SELECT model @@ 'M' IS NULL FROM mtcars",
        "SELECT (SELECT carb FROM mtcars WHERE model @@ 'M' IS NULL) AS n",
        "SELECT carb FROM mtcars WHERE carb > 100 AND ARRAY[1] @> ARRAY[1] IS NULL",
        "SELECT carb FROM mtcars WHERE carb > 100 AND ARRAY[1] <@ ARRAY[1] IS NULL",
        "SELECT (SELECT carb = 8 IS NULL FROM mtcars) AS n",
        "WITH c AS (SELECT carb = 8 IS NULL AS n FROM mtcars) SELECT * FROM c",
        "SELECT carb FROM mtcars UNION ALL SELECT carb = 8 IS NULL FROM mtcars",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Rejects operands of IS NULL tests that are neither a value expression nor one
   * of the two dialect predicates main already accepts (#764). The value-form
   * check is deny-by-default, so the 8.12 IS NORMALIZED predicate, the INCLUDES
   * and EXCLUDES operators, the dialect bitwise, shift, {@code DIV}, {@code #},
   * and {@code **} operators, array element access, JSON aggregates, user
   * variables, sequence values, STRUCT constructors, and bare wildcards are
   * rejected at prepare time instead of failing at evaluation or succeeding
   * silently on zero-row queries.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsUnsupportedOperandFormsOfIsNull() throws SQLException {
    for (String sql : new String[]{
        "SELECT carb FROM mtcars WHERE model IS NORMALIZED IS NULL",
        "SELECT carb FROM mtcars WHERE carb > 100 AND model IS NORMALIZED IS NULL",
        "SELECT carb FROM mtcars WHERE model IS NOT NORMALIZED IS NULL",
        "SELECT carb FROM mtcars WHERE carb INCLUDES (1,2) IS NULL",
        "SELECT carb FROM mtcars WHERE carb > 100 AND carb INCLUDES (1,2) IS NULL",
        "SELECT carb FROM mtcars WHERE carb > 100 AND carb EXCLUDES (1,2) IS NULL",
        "SELECT carb FROM mtcars WHERE carb > 100 AND carb INCLUDES (1,2) IS NOT NULL",
        "SELECT carb FROM mtcars WHERE carb INCLUDES (1,2) IS NULL LIMIT 1",
        "SELECT 7 DIV 2 IS NULL FROM mtcars LIMIT 1", "SELECT 6 & 3 IS NULL FROM mtcars LIMIT 1",
        "SELECT 6 | 3 IS NULL FROM mtcars LIMIT 1", "SELECT 2 ^ 3 IS NULL FROM mtcars LIMIT 1",
        "SELECT 6 << 1 IS NULL FROM mtcars LIMIT 1", "SELECT 6 >> 1 IS NULL FROM mtcars LIMIT 1",
        "SELECT 6 # 3 IS NULL FROM mtcars LIMIT 1", "SELECT 2 ** 3 IS NULL FROM mtcars LIMIT 1",
        "SELECT (ARRAY[1,2])[1] IS NULL FROM mtcars LIMIT 1", "SELECT JSON_ARRAYAGG(carb) IS NULL FROM mtcars",
        "SELECT @x IS NULL FROM mtcars LIMIT 1", "SELECT NEXT VALUE FOR seq IS NULL FROM mtcars LIMIT 1",
        "SELECT STRUCT(1,2) IS NULL FROM mtcars LIMIT 1", "SELECT * IS NULL FROM mtcars LIMIT 1",
        "SELECT t.* IS NULL FROM mtcars LIMIT 1",
    }) {
      assertRejected(sql);
    }
  }

  /**
   * Runs the legal IS test forms: an IS NULL test is a &lt;predicate&gt; and
   * stays a legal operand of an IS truth-value test, a parenthesized predicate is
   * a legal operand of an IS NULL test, a parenthesized boolean test is a
   * &lt;boolean predicand&gt;, and a single IS test still runs.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void acceptsLegalIsTestForms() throws SQLException {
    assertEquals(32, countRows("SELECT carb FROM mtcars WHERE carb IS NOT NULL IS TRUE"));
    assertEquals(1, countRows("SELECT carb FROM mtcars WHERE carb = 8 IS NOT FALSE LIMIT 1"));
    assertEquals(25, countRows("SELECT carb FROM mtcars WHERE carb > ALL (SELECT 1) IS TRUE"));
    assertEquals(1, countRows("SELECT carb IS NULL IS UNKNOWN FROM mtcars LIMIT 1"));
    assertEvaluatesTo("SELECT (carb = 8) IS NULL FROM mtcars WHERE carb = 8 LIMIT 1", false);
    assertEvaluatesTo("SELECT (TRUE IS TRUE) IS TRUE", true);
    assertEvaluatesTo("SELECT TRUE IS TRUE", true);
    assertEvaluatesTo("SELECT TRUE IS UNKNOWN", false);
  }

  /**
   * Runs the value expression forms an IS NULL test may apply to: the
   * deny-by-default check accepts the forms JParq evaluates — literals (including
   * ODBC escape literals), the numeric and concatenation operators, function
   * calls, window functions, TRIM, EXTRACT, CONVERT, SQL/JSON value functions,
   * parenthesized expressions, row tuples, scalar subqueries, CASE, CAST, array
   * constructors, COLLATE, and dynamic parameters.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void acceptsValueOperandFormsOfIsNull() throws SQLException {
    assertEvaluatesTo("SELECT 7 % 2 IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT 'a' || 'b' IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT model COLLATE \"C\" IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT CONVERT(INT, carb) IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT ROW_NUMBER() OVER () IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT EXTRACT(YEAR FROM CURRENT_DATE) IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT TRIM(BOTH FROM ' x ') IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT INTERVAL '1' DAY IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT CURRENT_DATE IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT DATE '2020-01-01' IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT X'FF' IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT {d '2020-01-01'} IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT {ts '2020-01-01 00:00:00'} IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT (SELECT 1) IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT (1,2) IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT ARRAY[1,2] IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT JSON_ARRAY(1) IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT CASE WHEN 1 > 2 THEN 1 ELSE 2 END IS NULL FROM mtcars LIMIT 1", false);
    assertEvaluatesTo("SELECT CAST(1 AS INT) IS NULL FROM mtcars LIMIT 1", false);
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement("SELECT ? IS NULL FROM mtcars LIMIT 1")) {
      statement.setObject(1, 5);
      try (ResultSet rows = statement.executeQuery()) {
        assertTrue(rows.next());
        assertEquals(false, rows.getObject(1));
      }
    }
  }

  /**
   * Runs standard VALUES rows in FROM position, including a single sign and a
   * VALUES input joined to a table.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void acceptsStandardValuesFromItems() throws SQLException {
    assertEquals(1, countRows("SELECT x FROM (VALUES (1)) v(x)"));
    assertEquals(1, countRows("SELECT x FROM (VALUES (-1)) v(x)"));
    assertEquals(1, countRows("SELECT v.x FROM mtcars m JOIN (VALUES (8)) AS v(x) ON true LIMIT 1"));
  }

  /**
   * Runs the standard ORDER BY, LIMIT, OFFSET, and FETCH forms on the query
   * shapes whose clauses the walker now inspects. A top-level parenthesized
   * select's or VALUES query's own clauses prepare without error; how their
   * execution applies them stays as #412 and #754 track.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void acceptsStandardClauseFormsOfParenthesedSelectsAndValues() throws SQLException {
    try (Connection connection = connect()) {
      assertDoesNotThrow(() -> connection.prepareStatement("(SELECT carb FROM mtcars) ORDER BY carb LIMIT 5"));
      assertDoesNotThrow(() -> connection
          .prepareStatement("(SELECT carb FROM mtcars) ORDER BY carb OFFSET 2 FETCH FIRST 3 ROWS ONLY"));
      assertDoesNotThrow(() -> connection.prepareStatement("VALUES (1), (2) ORDER BY 1"));
      assertDoesNotThrow(() -> connection.prepareStatement("VALUES (1), (2), (3) ORDER BY 1 LIMIT 2"));
      assertDoesNotThrow(() -> connection.prepareStatement("SELECT carb FROM mtcars LIMIT ?"));
    }
    assertEquals(5, countRows("SELECT carb FROM mtcars LIMIT 5 OFFSET 2"));
    assertEquals(5, countRows("SELECT carb FROM mtcars ORDER BY carb FETCH FIRST 5 ROWS ONLY"));
  }

  /**
   * Runs the legal neighbors of the rejected shapes: single signs, parenthesized
   * signs, a binary minus followed by a negative operand, the standard not-equals
   * operators, the POWER function replacement for the rejected {@code **}
   * operator, and the 6.35 boolean test
   * {@code <boolean primary> [ IS [ NOT ] <truth value> ]}.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void acceptsStandardSignAndComparisonForms() throws SQLException {
    assertEquals(1, countRows("SELECT -1 AS n"));
    assertEquals(1, countRows("SELECT - (-1) AS n"));
    assertEquals(1, countRows("SELECT 1 - -1 AS n"));
    // != is not the 8.2 <not equals operator> <>, a known deviation tracked in
    // #764; the assertion pins the behavior JParq currently has.
    assertEquals(1, countRows("SELECT 1 AS n FROM mtcars WHERE 1 != 2 LIMIT 1"));
    assertEquals(1, countRows("SELECT 1 AS n FROM mtcars WHERE 1 <> 2 LIMIT 1"));
    assertEquals(1, countRows("SELECT POWER(2, 3) AS n FROM mtcars LIMIT 1"));
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement("SELECT 1 = 1 IS TRUE");
        ResultSet rows = statement.executeQuery()) {
      assertTrue(rows.next());
      assertTrue(rows.getBoolean(1));
    }
  }
}