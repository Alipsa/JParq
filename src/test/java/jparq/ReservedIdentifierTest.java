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
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLSyntaxErrorException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Verifies that JParq rejects SQL reserved words in unquoted identifier
 * definition and reference positions regardless of which keywords the parser
 * accepts, and that quoted identifiers and non-reserved dialect words stay
 * usable.
 */
class ReservedIdentifierTest {

  /**
   * Supplies reserved words that JSqlParser 5.4.334 accepts in name positions
   * where JSqlParser 5.4 rejected them.
   *
   * @return reserved SQL keywords newly accepted by the parser
   */
  private static Stream<String> parserRelaxedReservedWords() {
    return Stream.of("between", "current", "exists", "full", "only", "returns", "unknown");
  }

  /**
   * Supplies the reserved words the parser newly accepts in common table
   * expression column lists. CURRENT is absent: both parser builds parse it there
   * as a temporal keyword rather than an identifier, so it stays accepted on main
   * and on this branch.
   *
   * @return reserved SQL keywords newly accepted by the parser in CTE column
   *         lists
   */
  private static Stream<String> cteColumnListReservedWords() {
    return Stream.of("between", "exists", "full", "only", "returns", "unknown");
  }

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
   * Evaluates a single-row, single-column query and returns its first column as
   * an int.
   *
   * @param sql
   *          query to execute
   * @return the integer value of the first column of the first row
   * @throws SQLException
   *           if preparation or execution fails
   */
  private int firstInt(String sql) throws SQLException {
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet rows = statement.executeQuery()) {
      assertTrue(rows.next(), sql);
      return rows.getInt(1);
    }
  }

  /**
   * Rejects CTE names the parser newly accepts but the standard reserves.
   *
   * @param name
   *          the reserved word used without identifier quotes
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @MethodSource("parserRelaxedReservedWords")
  void rejectsParserRelaxedReservedCteNames(String name) throws SQLException {
    String sql = "WITH " + name + " AS (SELECT model FROM mtcars WHERE cyl = 4) SELECT COUNT(*) FROM " + name;
    try (Connection connection = connect()) {
      var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
      assertEquals("42000", error.getSQLState(), sql);
    }
  }

  /**
   * Rejects a reserved CTE name the old lexer accepted in that position (#415),
   * where the standard already forbids it.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedCteNameTheOldLexerAccepted() throws SQLException {
    String sql = "WITH on AS (SELECT model FROM mtcars WHERE cyl = 4) SELECT q.model FROM on q";
    try (Connection connection = connect()) {
      var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
      assertEquals("42000", error.getSQLState(), sql);
    }
  }

  /**
   * Rejects reserved words used as table names.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedTableNames() throws SQLException {
    try (Connection connection = connect()) {
      for (String name : new String[]{
          "full", "current"
      }) {
        String sql = "SELECT * FROM " + name;
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Rejects reserved words used as table aliases, output column aliases, and
   * derived table aliases.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedAliases() throws SQLException {
    try (Connection connection = connect()) {
      for (String sql : new String[]{
          "SELECT * FROM mtcars current", "SELECT 1 AS current FROM mtcars",
          "SELECT * FROM (SELECT model FROM mtcars) current",
      }) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Rejects reserved words in derived table column lists, a position where the
   * parser newly accepts all seven words the old lexer rejected.
   *
   * @param name
   *          the reserved word used without identifier quotes
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @MethodSource("parserRelaxedReservedWords")
  void rejectsReservedWordsInDerivedColumnLists(String name) throws SQLException {
    String sql = "SELECT * FROM (SELECT 1, 2) AS t(x, " + name + ")";
    try (Connection connection = connect()) {
      var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
      assertEquals("42000", error.getSQLState(), sql);
    }
  }

  /**
   * Rejects reserved words in common table expression column lists, the positions
   * where the old lexer accepted all but CURRENT.
   *
   * @param name
   *          the reserved word used without identifier quotes
   * @throws SQLException
   *           if connection setup fails
   */
  @ParameterizedTest
  @MethodSource("cteColumnListReservedWords")
  void rejectsReservedWordsInCteColumnLists(String name) throws SQLException {
    String sql = "WITH c(" + name + ") AS (SELECT model FROM mtcars) SELECT * FROM c";
    try (Connection connection = connect()) {
      var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
      assertEquals("42000", error.getSQLState(), sql);
    }
  }

  /**
   * Rejects reserved words used as named window references and as WINDOW
   * definition names.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedWordsAsWindowNames() throws SQLException {
    try (Connection connection = connect()) {
      for (String name : new String[]{
          "between", "current", "exists", "full", "only", "returns", "unknown"
      }) {
        for (String sql : new String[]{
            "SELECT SUM(carb) OVER " + name + " FROM mtcars",
            "SELECT SUM(carb) FROM mtcars WINDOW " + name + " AS (ORDER BY carb)",
        }) {
          var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
          assertEquals("42000", error.getSQLState(), sql);
        }
      }
    }
  }

  /**
   * Rejects reserved words as the base window name an inline window specification
   * references, which the 5.4 lexer rejected in that position like the OVER w
   * form, and rejects a reference to a window the query's WINDOW clause defines
   * (0A000 until #638), because the reference would otherwise be ignored and
   * return wrong values. A specification without a base name stays usable.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedWordsAsInlineWindowBaseNames() throws SQLException {
    try (Connection connection = connect()) {
      for (String sql : new String[]{
          "SELECT SUM(carb) OVER (only ORDER BY carb) FROM mtcars WINDOW \"only\" AS (PARTITION BY gear)",
          "SELECT SUM(carb) OVER (unknown ORDER BY carb) FROM mtcars WINDOW \"unknown\" AS (PARTITION BY gear)",
          "SELECT SUM(carb) OVER (between ORDER BY carb) FROM mtcars",
      }) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
      for (String sql : new String[]{
          "SELECT SUM(carb) OVER (w ORDER BY carb) FROM mtcars WINDOW w AS (PARTITION BY gear)",
          "SELECT SUM(carb) OVER (\"only\" ORDER BY carb) FROM mtcars WINDOW \"only\" AS (PARTITION BY gear)",
      }) {
        var error = assertThrows(SQLFeatureNotSupportedException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("0A000", error.getSQLState(), sql);
      }
    }
    assertEquals(32, countRows("SELECT SUM(carb) OVER (PARTITION BY gear) FROM mtcars"));
  }

  /**
   * Rejects reserved words used as function names, including each part of a
   * qualified name, in every clause the walker inspects; the 5.2 SR 26 rule
   * applies to the &lt;routine name&gt; identifiers of a function call, and the
   * 5.4 lexer rejected these words in function-name position.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedWordsAsFunctionNames() throws SQLException {
    try (Connection connection = connect()) {
      for (String sql : new String[]{
          "SELECT between(carb) FROM mtcars WHERE carb > 100", "SELECT only(carb) FROM mtcars WHERE carb > 100",
          "SELECT unknown(carb) FROM mtcars WHERE carb > 100", "SELECT returns(carb) FROM mtcars WHERE carb > 100",
          "SELECT carb FROM mtcars ORDER BY full(carb)", "SELECT carb FROM mtcars GROUP BY only(carb)",
          "SELECT m.only(carb) FROM mtcars m", "SELECT carb FROM mtcars GROUP BY carb HAVING between(carb)",
          "SELECT (SELECT between(carb) FROM mtcars) AS n FROM mtcars LIMIT 1",
          "SELECT carb FROM mtcars UNION ALL SELECT only(carb) FROM mtcars",
      }) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Rejects reserved words in nested query scopes that execution might skip.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedNamesInNestedQueries() throws SQLException {
    try (Connection connection = connect()) {
      for (String sql : new String[]{
          "SELECT (SELECT COUNT(*) FROM current) AS n FROM mtcars LIMIT 1",
          "SELECT model FROM mtcars UNION ALL SELECT model FROM current",
      }) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Rejects reserved words used as unquoted column references and table
   * qualifiers; the 5.2 SR 26 rule applies to every regular identifier, not only
   * to definitions.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedColumnReferences() throws SQLException {
    try (Connection connection = connect()) {
      for (String sql : new String[]{
          "SELECT between FROM (SELECT carb AS \"between\" FROM mtcars) t LIMIT 1",
          "SELECT t.full FROM (SELECT carb AS \"full\" FROM mtcars) t LIMIT 1",
          "SELECT t.exists FROM (SELECT carb AS \"exists\" FROM mtcars) t LIMIT 1",
          "SELECT unknown FROM (SELECT carb AS \"unknown\" FROM mtcars) t LIMIT 1",
          "SELECT returns FROM (SELECT carb AS \"returns\" FROM mtcars) t LIMIT 1",
          "SELECT only.carb FROM mtcars AS \"only\" LIMIT 1",
          "SELECT 1 FROM mtcars m JOIN mtcars n USING (only) LIMIT 1",
      }) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Rejects reserved words as qualifiers of a qualified wildcard projection,
   * including a wildcard nested inside a function, aggregate, or array
   * constructor; the 5.2 SR 26 rule applies to every regular identifier,
   * including the table qualifier of a {@code <table qualifier>.*} form.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedWildcardQualifiers() throws SQLException {
    try (Connection connection = connect()) {
      for (String sql : new String[]{
          "SELECT only.* FROM mtcars AS \"only\"", "SELECT between.* FROM mtcars AS \"between\"",
          "SELECT * FROM (SELECT only.* FROM mtcars AS \"only\") d",
          "SELECT carb FROM mtcars UNION ALL SELECT between.* FROM mtcars AS \"between\"",
          "SELECT COUNT(between.*) FROM mtcars AS \"between\"",
          "SELECT COUNT(only.*) FROM mtcars AS \"only\" WHERE carb > 100",
          "SELECT ARRAY[only.*] FROM mtcars AS \"only\" WHERE carb > 100",
          "SELECT JSON_OBJECT(only.*) FROM mtcars AS \"only\" LIMIT 1",
          "SELECT * FROM (SELECT SUM(only.*) AS n FROM mtcars AS \"only\") d",
      }) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Rejects reserved words used as column references in nested query scopes that
   * execution might skip.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void rejectsReservedColumnReferencesInNestedQueries() throws SQLException {
    try (Connection connection = connect()) {
      for (String sql : new String[]{
          "SELECT (SELECT exists FROM (SELECT carb AS \"exists\" FROM mtcars) t) AS n",
          "SELECT model FROM mtcars UNION ALL SELECT returns FROM (SELECT carb AS \"returns\" FROM mtcars) t",
          "WITH c AS (SELECT only FROM (SELECT carb AS \"only\" FROM mtcars) t) SELECT * FROM c",
      }) {
        var error = assertThrows(SQLSyntaxErrorException.class, () -> connection.prepareStatement(sql), sql);
        assertEquals("42000", error.getSQLState(), sql);
      }
    }
  }

  /**
   * Allows the same words as delimited column references, table qualifiers, and
   * join USING columns.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void acceptsQuotedReservedColumnReferences() throws SQLException {
    assertEquals(1, countRows("SELECT \"between\" FROM (SELECT carb AS \"between\" FROM mtcars) t LIMIT 1"));
    assertEquals(1, countRows("SELECT t.\"full\" FROM (SELECT carb AS \"full\" FROM mtcars) t LIMIT 1"));
    assertEquals(1, countRows("SELECT \"only\".carb FROM mtcars AS \"only\" LIMIT 1"));
    try (Connection connection = connect()) {
      // Preparation succeeds; the missing column only fails at execution.
      assertDoesNotThrow(
          () -> connection.prepareStatement("SELECT 1 FROM mtcars m JOIN mtcars n USING (\"only\") LIMIT 1"));
    }
  }

  /**
   * Runs qualified wildcard projections with a plain and a quoted qualifier,
   * including a wildcard nested inside an aggregate; the qualifier is a regular
   * identifier, so only reserved words are rejected. The qualified asterisk
   * inside expressions is itself non-standard and stays accepted for now (#767).
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void acceptsQualifiedWildcards() throws SQLException {
    assertEquals(32, countRows("SELECT m.* FROM mtcars m"));
    assertEquals(32, countRows("SELECT \"only\".* FROM mtcars AS \"only\""));
    assertEquals(32, firstInt("SELECT COUNT(m.*) FROM mtcars m"));
    assertEquals(32, firstInt("SELECT COUNT(\"only\".*) FROM mtcars AS \"only\""));
  }

  /**
   * Keeps boolean and null literals out of the column-reference check: TRUE,
   * FALSE, and NULL parse as literals, not column references, even though they
   * are reserved words.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void acceptsBooleanAndNullLiterals() throws SQLException {
    assertEquals(1, countRows("SELECT TRUE AS flag LIMIT 1"));
    assertEquals(1, countRows("SELECT FALSE AS flag LIMIT 1"));
    assertEquals(1, countRows("SELECT NULL AS nothing FROM mtcars LIMIT 1"));
  }

  /**
   * Keeps unqualified time keywords usable; the parser resolves them to value
   * keywords rather than column references.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void acceptsTimeKeywords() throws SQLException {
    assertEquals(1, countRows("SELECT CURRENT_DATE FROM mtcars LIMIT 1"));
  }

  /**
   * Allows the same words as delimited identifiers.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void acceptsQuotedReservedNames() throws SQLException {
    assertEquals(11,
        countRows("WITH \"current\" AS (SELECT model FROM mtcars WHERE cyl = 4) SELECT q.model FROM \"current\" q"));
    assertEquals(1, countRows("SELECT COUNT(*) FROM (SELECT model FROM mtcars WHERE cyl = 4) \"only\""));
    assertEquals(1, countRows("SELECT COUNT(*) FROM (SELECT model, cyl FROM mtcars WHERE cyl = 4) t(x, \"full\")"));
    assertEquals(32, countRows("WITH c(\"exists\") AS (SELECT model FROM mtcars) SELECT * FROM c"));
    assertEquals(1, countRows("SELECT COUNT(carb) FROM mtcars WINDOW \"full\" AS (ORDER BY carb)"));
    try (Connection connection = connect()) {
      // The quoted function name passes the reserved-word check; the missing
      // function only fails at execution.
      assertDoesNotThrow(() -> connection.prepareStatement("SELECT \"only\"(carb) FROM mtcars"));
    }
  }

  /**
   * Allows dialect words that are not SQL reserved words.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void acceptsNonReservedDialectWords() throws SQLException {
    assertEquals(32, countRows("WITH returning AS (SELECT model FROM mtcars) SELECT model FROM returning"));
    assertEquals(11,
        countRows("WITH unbounded AS (SELECT model FROM mtcars WHERE cyl = 4) SELECT model FROM unbounded"));
  }

  /**
   * Keeps reserved-word text inside string literals untouched.
   *
   * @throws SQLException
   *           if execution fails
   */
  @Test
  void ignoresReservedWordsInsideLiterals() throws SQLException {
    String sql = "SELECT 'current' AS s FROM mtcars LIMIT 1";
    try (Connection connection = connect();
        PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet rows = statement.executeQuery()) {
      assertTrue(rows.next());
      assertEquals("current", rows.getString("s"));
    }
  }
}