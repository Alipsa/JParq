package jparq;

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
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Verifies that JParq rejects SQL reserved words in unquoted identifier
 * definition positions regardless of which keywords the parser accepts, and
 * that quoted identifiers and non-reserved dialect words stay usable.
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