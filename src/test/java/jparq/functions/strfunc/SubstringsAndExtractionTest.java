package jparq.functions.strfunc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicReference;
import jparq.support.SqlFailureAssertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import se.alipsa.jparq.JParqSql;

/** Tests for substring-related helpers. */
class SubstringsAndExtractionTest {

  private static JParqSql sql;

  @BeforeAll
  static void setup() {
    sql = StringFunctionTestSupport.createSql();
  }

  @Test
  void testSubstringLeftRight() {
    AtomicReference<String> substringNamed = new AtomicReference<>();
    AtomicReference<String> substringPositional = new AtomicReference<>();
    AtomicReference<String> leftVal = new AtomicReference<>();
    AtomicReference<String> rightVal = new AtomicReference<>();

    sql.query("SELECT SUBSTRING('abcdef' FROM 2 FOR 3) AS sub_named, "
        + "SUBSTRING('abcdef', 3, 2) AS sub_pos, LEFT('abcdef', 3) AS left_val, "
        + "RIGHT('abcdef', 2) AS right_val FROM mtcars LIMIT 1", rs -> {
          try {
            assertTrue(rs.next(), "Expected a row");
            substringNamed.set(rs.getString("sub_named"));
            substringPositional.set(rs.getString("sub_pos"));
            leftVal.set(rs.getString("left_val"));
            rightVal.set(rs.getString("right_val"));
          } catch (SQLException e) {
            fail(e);
          }
        });

    assertEquals("bcd", substringNamed.get(), "Named SUBSTRING should honour FROM/FOR");
    assertEquals("cd", substringPositional.get(), "Positional SUBSTRING should work");
    assertEquals("abc", leftVal.get(), "LEFT should extract leading characters");
    assertEquals("ef", rightVal.get(), "RIGHT should extract trailing characters");
  }

  /**
   * Classifies a position or length operand that is neither a number nor text as
   * SQLState 42000: ISO/IEC 9075-2 6.30 SR 3 requires the declared type of the
   * SUBSTRING and OVERLAY position and length operands to be exact numeric with
   * scale 0, and 6.27 SR 4 requires the declared type of a numeric primary to be
   * numeric, so a TIME, DATE or BOOLEAN operand violates those syntax rules
   * (#491). A single-field INTERVAL violates them too, although on main its
   * toString() form made it work as a number; that silent behavior now fails with
   * 42000 and these tests pin it. SUBSTRING and OVERLAY share the conversion
   * path, and both the FROM position and the FOR length operand are covered.
   */
  @Test
  void nonNumericPositionOperandIsSyntaxError() {
    String url = StringFunctionTestSupport.jdbcUrl();
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT SUBSTRING('abc' FROM LOCALTIME)", "42000",
        "TIME is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT SUBSTRING('abc' FROM TRUE)", "42000",
        "BOOLEAN is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT SUBSTRING('abc' FROM DATE '2020-01-01')", "42000",
        "DATE is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT OVERLAY('abcdef' PLACING 'X' FROM TRUE)", "42000",
        "BOOLEAN is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT SUBSTRING('abc' FROM 1 FOR TRUE)", "42000",
        "BOOLEAN is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT SUBSTRING('abcdef' FROM INTERVAL '3' DAY)", "42000",
        "INTERVAL is not a numeric operand");
  }

  /**
   * Covers the FunctionSupport call sites of the position and length converter
   * outside SUBSTRING and OVERLAY: LOCATE (start), LPAD and RPAD (length), INSERT
   * (start and length) and CHAR (code) share {@code NumericFunctions.toInteger},
   * so their operands are classified the same way (#491). On main a single-field
   * INTERVAL worked silently in CHAR, LPAD, RPAD and SPACE through the removed
   * toString() fallback, and non-numeric operands of LOCATE and INSERT failed
   * with an unclassified null state; all now raise 42000.
   */
  @Test
  void nonNumericOperandIsSyntaxErrorInOtherCharacterFunctions() {
    String url = StringFunctionTestSupport.jdbcUrl();
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT CHAR(INTERVAL '65' DAY)", "42000",
        "INTERVAL is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT LPAD('a', INTERVAL '3' DAY, 'x')", "42000",
        "INTERVAL is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT RPAD('a', INTERVAL '3' DAY, 'x')", "42000",
        "INTERVAL is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT SPACE(INTERVAL '3' DAY)", "42000",
        "INTERVAL is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT INSERT('abc', TRUE, 1, 'x')", "42000",
        "BOOLEAN is not a numeric operand");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT LOCATE('b', 'abc', TRUE)", "42000",
        "BOOLEAN is not a numeric operand");
  }

  /**
   * Classifies numeric text that fails to parse as SQLState 22018 for both
   * SUBSTRING and OVERLAY, as CAST does (#491). Out-of-range text is narrowed
   * silently instead of raising 22003, as on main (#744). This pins the behavior
   * #663 asks for: under 6.30 SR 3 and 6.27 SR 4 a character-string operand is
   * itself a syntax-rule violation, so the expected state flips to 42000 when
   * #667 rejects text operands.
   */
  @Test
  void unparsableTextPositionOperandIsCastError() {
    String url = StringFunctionTestSupport.jdbcUrl();
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT SUBSTRING('abc' FROM 'x')", "22018",
        "Cannot cast value 'x'");
    SqlFailureAssertions.assertQueryFailsWith(url, "SELECT OVERLAY('abcdef' PLACING 'X' FROM 'x')", "22018",
        "Cannot cast value 'x'");
  }

  /**
   * Trims numeric text in a position operand like CAST does, so a padded literal
   * converts instead of failing with an unclassified error (#491). This pins the
   * behavior #663 asks for; under 6.30 SR 3 and 6.27 SR 4 any character-string
   * operand is a syntax-rule violation, so the expectation flips to 42000 when
   * #667 rejects text operands.
   *
   * @throws SQLException
   *           if connecting or closing fails
   */
  @Test
  void paddedTextPositionOperandIsTrimmed() throws SQLException {
    try (Connection connection = DriverManager.getConnection(StringFunctionTestSupport.jdbcUrl());
        PreparedStatement statement = connection.prepareStatement("SELECT SUBSTRING('abc' FROM ' 2')");
        ResultSet results = statement.executeQuery()) {
      assertTrue(results.next(), "Expected a row");
      assertEquals("bc", results.getString(1));
    }
  }

  /**
   * Guards the Number fast path of the position and length converters: a large
   * DOUBLE length keeps Java's saturating conversion and returns the whole
   * string, instead of routing through BigDecimal, where the low 32 bits of 3e9
   * would wrap to a negative length. Integer and text operands of the same
   * magnitude wrap on main and on this branch; the #744 fix will probably change
   * the expected value here, through exact arithmetic or a 42000 for approximate
   * operands replacing the saturating result.
   *
   * @throws SQLException
   *           if connecting or closing fails
   */
  @Test
  void largeDoubleLengthKeepsSaturatingConversion() throws SQLException {
    try (Connection connection = DriverManager.getConnection(StringFunctionTestSupport.jdbcUrl());
        PreparedStatement statement = connection
            .prepareStatement("SELECT LEFT('abc', CAST(3e9 AS DOUBLE)) AS l, RIGHT('abc', CAST(3e9 AS DOUBLE)) AS r");
        ResultSet results = statement.executeQuery()) {
      assertTrue(results.next(), "Expected a row");
      assertEquals("abc", results.getString("l"));
      assertEquals("abc", results.getString("r"));
    }
  }

  /**
   * Confirms the 42000 classification survives query wrappers: it is raised by
   * SqlExceptions.syntaxFailure, a different factory than the 22018 cast failure,
   * so projection, WHERE, scalar subquery, derived table, CTE, aggregate, window
   * ordering, UNION, VALUES, LATERAL, recursive CTE, INTERSECT, EXCEPT, DISTINCT,
   * a grouped aggregate and an ARRAY element each have to keep the state on their
   * own (#491). The empty-input aggregate case is not covered yet: it returns
   * NULL instead of failing, which #745 tracks.
   */
  @Test
  void syntaxErrorPropagatesThroughQueryContexts() {
    String url = StringFunctionTestSupport.jdbcUrl();
    String[] queries = {
        "SELECT SUBSTRING('abc' FROM TRUE)", "SELECT model FROM mtcars WHERE SUBSTRING('abc' FROM TRUE) = 'x'",
        "SELECT (SELECT SUBSTRING('abc' FROM TRUE))", "SELECT * FROM (SELECT SUBSTRING('abc' FROM TRUE) AS x) t",
        "WITH c AS (SELECT SUBSTRING('abc' FROM TRUE) AS x) SELECT * FROM c",
        "SELECT COUNT(SUBSTRING('abc' FROM TRUE)) FROM mtcars",
        "SELECT ROW_NUMBER() OVER (ORDER BY SUBSTRING('abc' FROM TRUE)) FROM mtcars",
        "SELECT SUBSTRING('abc' FROM TRUE) UNION SELECT 'x'", "VALUES (SUBSTRING('abc' FROM TRUE))",
        "SELECT x FROM (VALUES (1)) v(x) CROSS JOIN LATERAL (SELECT SUBSTRING('abc' FROM TRUE) AS y) l",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE SUBSTRING('abc' FROM TRUE) = 'x') "
            + "SELECT * FROM r",
        "SELECT SUBSTRING('abc' FROM TRUE) INTERSECT SELECT 'x'", "SELECT SUBSTRING('abc' FROM TRUE) EXCEPT SELECT 'x'",
        "SELECT DISTINCT SUBSTRING('abc' FROM TRUE)",
        "SELECT cyl, MAX(SUBSTRING(model FROM TRUE)) FROM mtcars GROUP BY cyl",
        "SELECT ARRAY[SUBSTRING('abc' FROM TRUE)]"
    };
    for (String query : queries) {
      SqlFailureAssertions.assertQueryFailsWith(url, query, "42000", "is not a numeric operand");
    }
  }
}
