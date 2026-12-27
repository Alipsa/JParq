package jparq.aggregate;

import static jparq.support.QueryTestSupport.writeIntegerFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies that aggregate decimal division reports its declared quotient policy
 * bounds independently of returned rows, while quotient values keep the scale
 * DECIMAL64 division computes (#381).
 */
class AggregateDivisionBoundsTest {

  /** Grouped quotient over the mtcars fixture, ordered by gear. */
  private static final String GROUPED_DIVISION = "SELECT gear, SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars GROUP BY gear";

  /** The same quotient over an input filtered to no rows. */
  private static final String EMPTY_GROUPED_DIVISION = "SELECT gear, SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear";

  @TempDir
  Path base;

  private Path mtcars;

  /**
   * Writes the integer fixture and locates the mtcars fixture directory.
   *
   * @throws Exception
   *           if fixture creation or lookup fails
   */
  @BeforeEach
  void fixture() throws Exception {
    writeIntegerFixture(base);
    var resource = getClass().getResource("/mtcars.parquet");
    assertNotNull(resource);
    mtcars = Path.of(resource.toURI()).getParent();
  }

  /**
   * Checks that a genuinely empty grouped input reports the declared quotient
   * bounds instead of unknown decimal bounds (#381).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void emptyGroupedInputReportsDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, EMPTY_GROUPED_DIVISION + " ORDER BY gear", prepared)) {
      assertDecimalBounds(result.getMetaData(), 2, 33, 5);
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a HAVING clause eliminating all groups reports the declared
   * quotient bounds (#381).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void havingEliminatingAllGroupsReportsDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, GROUPED_DIVISION + " HAVING COUNT(*) > 100 ORDER BY gear", prepared)) {
      assertDecimalBounds(result.getMetaData(), 2, 33, 5);
      assertFalse(result.next());
    }
  }

  /**
   * Checks that an all-NULL aggregate input reports the declared quotient bounds
   * and a NULL quotient, including the zero-row ungrouped case (#381).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void allNullInputReportsDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + base)) {
      try (ResultSet result = query(connection,
          "SELECT SUM(CAST(n AS DECIMAL(10,1))) / COUNT(*) s FROM o WHERE n IS NULL", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT SUM(CAST(n AS DECIMAL(10,1))) / COUNT(*) s FROM o WHERE 1 = 0",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that an exact quotient keeps its DECIMAL64 value while reporting the
   * declared quotient bounds, so the advisory bounds never coerce values (#381).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void exactQuotientValueAndBoundsAreIndependent(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + base);
        ResultSet result = query(connection, "SELECT SUM(CAST(n AS DECIMAL(10,1))) / COUNT(*) s FROM o", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 33, 5);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1.4"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that whole-number operands also receive quotient policy bounds (#381).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void integerOperandQuotientReportsPolicyBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + base);
        ResultSet result = query(connection, "SELECT SUM(n) / COUNT(*) s FROM o", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 23, 4);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1.4"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that CTEs and derived tables materialize aggregate quotients at their
   * DECIMAL64 scales without rounding them to the advisory reported bounds,
   * including empty inputs (#381).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void cteAndDerivedTablesPreserveQuotients(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      Map<Integer, BigDecimal> direct = quotients(connection, GROUPED_DIVISION + " ORDER BY gear", prepared);
      assertEquals(3, direct.size());
      assertEquals(new BigDecimal("21.38"), direct.get(5));
      Map<Integer, BigDecimal> cte = quotients(connection,
          "WITH c AS (" + GROUPED_DIVISION + ") SELECT c.gear, c.s FROM c ORDER BY c.gear", prepared);
      assertSameQuotients(direct, cte);
      Map<Integer, BigDecimal> derived = quotients(connection,
          "SELECT d.gear, d.s FROM (" + GROUPED_DIVISION + ") d ORDER BY d.gear", prepared);
      assertSameQuotients(direct, derived);
      try (ResultSet result = query(connection, "WITH c AS (" + EMPTY_GROUPED_DIVISION + ") SELECT * FROM c",
          prepared)) {
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT * FROM (" + EMPTY_GROUPED_DIVISION + ") d", prepared)) {
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a quotient with an unbounded decimal operand keeps value
   * inference instead of fabricating declared bounds (#381).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void unboundedOperandQuotientKeepsInferredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + base);
        ResultSet result = query(connection,
            "SELECT ROUND(SUM(CAST(n AS DECIMAL(10,1)))) / COUNT(*) s FROM o WHERE 1 = 0", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 0, 0);
      assertTrue(result.next());
      assertNull(result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that an approximate quotient keeps its DOUBLE declaration rather than
   * decimal quotient bounds (#381 scope boundary with #467).
   *
   * @param prepared
   *          whether to use a prepared statement
   * @throws SQLException
   *           if query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      false, true
  })
  void approximateQuotientStaysDouble(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + base);
        ResultSet result = query(connection, "SELECT AVG(n) / COUNT(*) s FROM o", prepared)) {
      assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
      assertTrue(result.next());
      assertNotNull(result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Runs one query through a Statement or PreparedStatement.
   *
   * @param connection
   *          fixture connection
   * @param sql
   *          query to execute
   * @param prepared
   *          whether to use a prepared statement
   * @return the open result set positioned before the first row
   * @throws SQLException
   *           if query execution fails
   */
  private static ResultSet query(Connection connection, String sql, boolean prepared) throws SQLException {
    var statement = prepared ? connection.prepareStatement(sql) : connection.createStatement();
    return prepared ? ((PreparedStatement) statement).executeQuery() : statement.executeQuery(sql);
  }

  /**
   * Checks the reported decimal bounds of one column.
   *
   * @param metadata
   *          result metadata
   * @param column
   *          one-based column index
   * @param precision
   *          the expected precision
   * @param scale
   *          the expected scale
   * @throws SQLException
   *           if metadata cannot be accessed
   */
  private static void assertDecimalBounds(ResultSetMetaData metadata, int column, int precision, int scale)
      throws SQLException {
    assertEquals(Types.DECIMAL, metadata.getColumnType(column));
    assertEquals(precision, metadata.getPrecision(column));
    assertEquals(scale, metadata.getScale(column));
  }

  /**
   * Reads one quotient per grouping key.
   *
   * @param connection
   *          fixture connection
   * @param sql
   *          grouped query returning a gear and its quotient
   * @param prepared
   *          whether to use a prepared statement
   * @return the quotients keyed by gear, in result order
   * @throws SQLException
   *           if query execution fails
   */
  private static Map<Integer, BigDecimal> quotients(Connection connection, String sql, boolean prepared)
      throws SQLException {
    Map<Integer, BigDecimal> values = new LinkedHashMap<>();
    try (ResultSet result = query(connection, sql, prepared)) {
      while (result.next()) {
        values.put(result.getInt(1), assertInstanceOf(BigDecimal.class, result.getObject(2)));
      }
    }
    return values;
  }

  /**
   * Checks that two materializations return the same gear keys and equal quotient
   * values, allowing lossless scale padding.
   *
   * @param expected
   *          quotients from the direct query
   * @param actual
   *          quotients from a materialized query
   */
  private static void assertSameQuotients(Map<Integer, BigDecimal> expected, Map<Integer, BigDecimal> actual) {
    assertEquals(expected.keySet(), actual.keySet());
    for (int gear : expected.keySet()) {
      assertEquals(0, expected.get(gear).compareTo(actual.get(gear)), "gear " + gear);
    }
  }
}