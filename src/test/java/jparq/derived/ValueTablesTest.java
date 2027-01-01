package jparq.derived;

import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.DriverManager;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import jparq.support.QueryTestSupport;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import se.alipsa.jparq.JParqSql;

/**
 * Integration tests verifying SQL value table constructors.
 */
class ValueTablesTest {

  private static JParqSql jparqSql;
  private static String jdbcUrl;

  @BeforeAll
  static void setUp() throws URISyntaxException {
    URL mtcarsUrl = ValueTablesTest.class.getResource("/mtcars.parquet");
    Assertions.assertNotNull(mtcarsUrl, "mtcars.parquet must be available on the classpath");
    Path mtcarsPath = Paths.get(mtcarsUrl.toURI());
    Path dataDirectory = mtcarsPath.getParent();
    jdbcUrl = "jdbc:jparq:" + dataDirectory.toAbsolutePath();
    jparqSql = new JParqSql(jdbcUrl);
  }

  @Test
  void valuesStatementProducesRows() {
    String sql = "VALUES (1, 'A'), (2, 'B'), (3, 'C')";
    jparqSql.query(sql, rs -> {
      try {
        ResultSetMetaData meta = rs.getMetaData();
        Assertions.assertEquals(2, meta.getColumnCount(), "VALUES statement should expose two columns");
        Assertions.assertEquals("column1", meta.getColumnLabel(1));
        Assertions.assertEquals("column2", meta.getColumnLabel(2));
        List<String> values = new ArrayList<>();
        while (rs.next()) {
          values.add(rs.getInt(1) + ":" + rs.getString(2));
        }
        Assertions.assertEquals(List.of("1:A", "2:B", "3:C"), values);
      } catch (SQLException e) {
        Assertions.fail(e);
      }
    });
  }

  /**
   * Verifies that bare values in VALUES each form their own degree-1 row under
   * 7.3 GR 2 and 7.1 SR 1 (issue #393), in derived tables, standalone queries,
   * CTEs, and scalar subqueries.
   *
   * @throws SQLException
   *           if querying or reading results fails
   */
  @Test
  void valuesBareScalarsAreSeparateRows() throws SQLException {
    try (var connection = DriverManager.getConnection(jdbcUrl)) {
      Assertions.assertEquals(List.of(List.of(1), List.of(2)), QueryTestSupport.rows(connection, "VALUES 1, 2", true));
      Assertions.assertEquals(List.of(List.of(1), List.of(2)),
          QueryTestSupport.rows(connection, "SELECT * FROM (VALUES 2, 1) t ORDER BY 1", false));
      Assertions.assertEquals(List.of(List.of(1)), QueryTestSupport.rows(connection, "VALUES 1", false));
      Assertions.assertEquals(List.of(List.of(1)), QueryTestSupport.rows(connection, "VALUES (1)", false));
      Assertions.assertEquals(List.of(List.of(2L), List.of(3L)),
          QueryTestSupport.rows(connection, "SELECT * FROM (VALUES 2 + 1, 1 + 1) t ORDER BY 1", false));
      Assertions.assertEquals(List.of(List.of(1), List.of(2)),
          QueryTestSupport.rows(connection, "WITH v(n) AS (VALUES 2, 1) SELECT n FROM v ORDER BY n", false));
      Assertions.assertEquals(List.of(List.of(1)), QueryTestSupport.rows(connection, "SELECT (VALUES 1)", false));
      Assertions.assertEquals(List.of(List.of(1, 2), List.of(3, 4)),
          QueryTestSupport.rows(connection, "VALUES ROW(1, 2), ROW(3, 4)", false));
      Assertions.assertEquals(List.of(List.of(7, 8)),
          QueryTestSupport.rows(connection, "SELECT * FROM (VALUES ROW(7, 8)) t", false));
      Assertions.assertEquals(List.of(List.of(1, 2), List.of(3, 4)),
          QueryTestSupport.rows(connection, "SELECT * FROM (VALUES ROW(1, 2), (3, 4)) t(a, b) ORDER BY a", false));
      Assertions.assertEquals(List.of(List.of(1)), QueryTestSupport.rows(connection, "VALUES ROW((1))", false));
      for (String badNested : List.of("VALUES (ROW(1, 2), 3)", "VALUES ROW((1, 2))",
          "VALUES ROW((1, 2)), ROW((3, 4))")) {
        SQLException nestedRow = Assertions.assertThrows(SQLException.class,
            () -> connection.prepareStatement(badNested), badNested);
        Assertions.assertEquals("0A000", nestedRow.getSQLState(), badNested);
      }
      for (String emptyRowSql : List.of("VALUES ROW()", "VALUES (ROW())", "VALUES ROW(1, ROW())")) {
        SQLException emptyRow = Assertions.assertThrows(SQLException.class,
            () -> connection.prepareStatement(emptyRowSql), emptyRowSql);
        Assertions.assertEquals("42000", emptyRow.getSQLState(), emptyRowSql);
        Assertions.assertTrue(emptyRow.getMessage().contains("ROW constructor requires at least one field"),
            emptyRow.getMessage());
      }
    }
  }

  /**
   * Checks column counts, labels, and qualified references for bare-value and
   * parenthesized-row VALUES forms.
   *
   * @throws SQLException
   *           if querying or reading metadata fails
   */
  @Test
  void valuesRowDegreeControlsColumnsAndLabels() throws SQLException {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var rs = statement.executeQuery("SELECT t.n FROM (VALUES 2, 1) AS t(n) ORDER BY t.n")) {
        ResultSetMetaData meta = rs.getMetaData();
        Assertions.assertEquals(1, meta.getColumnCount());
        Assertions.assertEquals("n", meta.getColumnLabel(1));
        Assertions.assertTrue(rs.next());
        Assertions.assertEquals(1, rs.getInt(1));
        Assertions.assertTrue(rs.next());
        Assertions.assertEquals(2, rs.getInt(1));
        Assertions.assertFalse(rs.next());
      }
      try (var rs = statement.executeQuery("VALUES (1, 2)")) {
        ResultSetMetaData meta = rs.getMetaData();
        Assertions.assertEquals(2, meta.getColumnCount());
        Assertions.assertEquals("column1", meta.getColumnLabel(1));
        Assertions.assertEquals("column2", meta.getColumnLabel(2));
        Assertions.assertTrue(rs.next());
        Assertions.assertEquals(1, rs.getInt(1));
        Assertions.assertEquals(2, rs.getInt(2));
        Assertions.assertFalse(rs.next());
      }
    }
  }

  /**
   * Rejects VALUES row constructors of differing degrees per 7.3 SR 1 and derived
   * column lists whose length differs from the table degree per 7.6 SR 16 a ii,
   * with SQLState 42000 and the specific reason.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void valuesMixedRowDegreesAreRejected() throws SQLException {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      for (String sql : List.of("VALUES 1, (2, 3)", "VALUES (1, 2), 3", "VALUES (1, 2), (3)",
          "SELECT * FROM (VALUES 1, 2) AS t(a, b)")) {
        SQLException direct = Assertions.assertThrows(SQLException.class, () -> statement.executeQuery(sql), sql);
        Assertions.assertEquals("42000", direct.getSQLState(), sql);
        Assertions.assertTrue(direct.getMessage().contains("VALUES"), direct.getMessage());
        SQLException prepared = Assertions.assertThrows(SQLException.class, () -> connection.prepareStatement(sql),
            sql);
        Assertions.assertEquals("42000", prepared.getSQLState(), sql);
      }
    }
  }

  /**
   * Rejects row value constructors nested as fields of a VALUES row with SQLState
   * 0A000 at prepare time until row-typed columns (feature T051) are supported,
   * rather than exposing them as SQL ARRAY values. Genuine ARRAY fields remain
   * allowed.
   *
   * @throws SQLException
   *           if connection setup or the positive control query fails
   */
  @Test
  void valuesNestedRowsAreRejectedWithUnsupportedFeature() throws SQLException {
    List<String> queries = List.of("VALUES ((1, 2), (3, 4))", "VALUES ((1, 2))", "VALUES (1, (2, 3))",
        "VALUES ((1, 2)), ((3, 4))", "SELECT * FROM (VALUES ((1, 2))) t WHERE column1 = ARRAY[1, 2]",
        "SELECT x FROM (VALUES ((1, 2))) t(r), UNNEST(t.r) AS u(x)");
    try (var connection = DriverManager.getConnection(jdbcUrl)) {
      for (String sql : queries) {
        SQLException error = Assertions.assertThrows(SQLException.class, () -> connection.prepareStatement(sql), sql);
        Assertions.assertEquals("0A000", error.getSQLState(), sql);
        Assertions.assertTrue(error.getMessage().contains("Row-typed VALUES"), error.getMessage());
        try (var statement = connection.createStatement()) {
          SQLException direct = Assertions.assertThrows(SQLException.class, () -> statement.executeQuery(sql), sql);
          Assertions.assertEquals("0A000", direct.getSQLState(), sql);
        }
      }
      Assertions.assertEquals(2,
          QueryTestSupport.rows(connection, "VALUES (ARRAY[1, 2]), (ARRAY[3, 4])", false).size());
    }
  }

  @Test
  void valuesDerivedTableSupportsAliases() {
    String sql = """
        SELECT t.id, t.name
        FROM (VALUES (1, 'Alpha'), (2, 'Beta')) AS t(id, name)
        ORDER BY t.id
        """;
    jparqSql.query(sql, rs -> {
      try {
        ResultSetMetaData meta = rs.getMetaData();
        Assertions.assertEquals("id", meta.getColumnLabel(1));
        Assertions.assertEquals("name", meta.getColumnLabel(2));
        List<String> rows = new ArrayList<>();
        while (rs.next()) {
          rows.add(rs.getInt("id") + ":" + rs.getString("name"));
        }
        Assertions.assertEquals(List.of("1:Alpha", "2:Beta"), rows);
      } catch (SQLException e) {
        Assertions.fail(e);
      }
    });
  }

  @Test
  void valuesJoinWithExistingTable() {
    String sql = """
        SELECT m.model, lookup.category
        FROM mtcars m
        JOIN (VALUES (4, 'Economy'), (6, 'Sport'), (8, 'Performance')) AS lookup(cyl, category)
          ON m.cyl = lookup.cyl
        WHERE m.model IN ('Mazda RX4', 'Datsun 710', 'Camaro Z28')
        ORDER BY m.model
        """;
    jparqSql.query(sql, rs -> {
      try {
        List<String> results = new ArrayList<>();
        while (rs.next()) {
          results.add(rs.getString("model") + ":" + rs.getString("category"));
        }
        Assertions.assertEquals(List.of("Camaro Z28:Performance", "Datsun 710:Economy", "Mazda RX4:Sport"), results);
      } catch (SQLException e) {
        Assertions.fail(e);
      }
    });
  }

  @Test
  void valuesRealColumnReportsFloat() {
    String sql = "VALUES (CAST(1.0 AS REAL)), (CAST(2.5 AS REAL))";
    jparqSql.query(sql, rs -> {
      try {
        ResultSetMetaData meta = rs.getMetaData();
        Assertions.assertEquals(Float.class.getName(), meta.getColumnClassName(1),
            "REAL literals should report Float column class");
        Assertions.assertTrue(rs.next(), "First VALUES row should be available");
        Assertions.assertEquals(1.0f, rs.getFloat(1));
        Assertions.assertTrue(rs.next(), "Second VALUES row should be available");
        Assertions.assertEquals(2.5f, rs.getFloat(1));
      } catch (SQLException e) {
        Assertions.fail(e);
      }
    });
  }

  @Test
  void valuesIntAndRealColumnReportsDouble() {
    String sql = "VALUES (1), (CAST(2.5 AS REAL))";
    jparqSql.query(sql, rs -> {
      try {
        ResultSetMetaData meta = rs.getMetaData();
        Assertions.assertEquals(Double.class.getName(), meta.getColumnClassName(1),
            "INT and REAL values should widen to Double column class");
        Assertions.assertTrue(rs.next(), "First VALUES row should be available");
        Assertions.assertEquals(1.0d, rs.getDouble(1));
        Assertions.assertTrue(rs.next(), "Second VALUES row should be available");
        Assertions.assertEquals(2.5d, rs.getDouble(1));
      } catch (SQLException e) {
        Assertions.fail(e);
      }
    });
  }

  /**
   * Rejects DATE and TIME inputs because their datetime fields are incompatible.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void valuesDateAndTimeColumnsAreIncompatible() throws SQLException {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      SQLException exception = Assertions.assertThrows(SQLException.class,
          () -> statement.executeQuery("VALUES (DATE '2023-01-01'), (TIME '12:34:56')"));
      Assertions.assertEquals("42000", exception.getSQLState());
    }
  }

  /**
   * Checks that character text is not silently converted into an interval in a
   * VALUES list: 7.3 SR 4 derives the VALUES row type with 9.5, and 9.5 SR 3 a i
   * allows character only with character, so an interval and a character value
   * have no common row type and the query must not return coerced rows. The
   * standard outcome, 42000 at prepare time, is tracked in #798, and the
   * assertion only requires that no row comes back rather than which exception is
   * thrown, so the test stays valid when #798 replaces the current unclassified
   * conversion failure. The recursive CTE alignment parses interval text with the
   * GR 19 b literal rules, and this guards that the parse stays on the alignment
   * path.
   *
   * @throws SQLException
   *           if connection setup fails
   */
  @Test
  void valuesIntervalTextIsNotCoerced() throws SQLException {
    List<String> queries = List.of("SELECT * FROM (VALUES (INTERVAL '1' DAY), ('2')) AS v(i)",
        "SELECT * FROM (VALUES (1, INTERVAL '1' DAY), (2, '3')) AS v(k, i) WHERE i > INTERVAL '2' DAY");
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      for (String sql : queries) {
        Assertions.assertThrows(SQLException.class, () -> {
          try (var rs = statement.executeQuery(sql)) {
            rs.next();
          }
        }, sql);
      }
    }
  }
}
