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
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies that a top-level division with an ordinary aggregate operand reports
 * the declared quotient policy bounds independently of returned rows, and that
 * the quotient values are computed at those bounds so they fit the declared
 * type (ISO/IEC 9075-2 6.27 GR 5b, #381). Row-level, window and wrapped
 * quotient divisions keep their previous value inference, which the tests below
 * pin as the scope boundary (#382 and the #475 deviation).
 */
class AggregateDivisionBoundsTest {

  /** Grouped quotient over the mtcars fixture, ordered by gear. */
  private static final String GROUPED_DIVISION = "SELECT gear, SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars GROUP BY gear";

  /** The same quotient over an input filtered to no rows. */
  private static final String EMPTY_GROUPED_DIVISION = "SELECT gear, SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear";

  /**
   * The quotients of {@link #GROUPED_DIVISION} in gear order, at the declared
   * scale.
   */
  private static final List<BigDecimal> GROUPED_QUOTIENTS = List.of(new BigDecimal("16.10667"),
      new BigDecimal("24.53333"), new BigDecimal("21.38000"));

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
   * Checks that grouped quotient values are computed at the declared scale
   * instead of the DECIMAL64 division scale (ISO/IEC 9075-2 6.27 GR 5b, #381).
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
  void groupedQuotientsAreComputedAtDeclaredScale(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, GROUPED_DIVISION + " ORDER BY gear", prepared)) {
      assertDecimalBounds(result.getMetaData(), 2, 33, 5);
      assertEquals(GROUPED_QUOTIENTS, values(result, 2));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that an exact quotient is computed at the declared scale of the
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
  void exactQuotientValueIsComputedAtDeclaredScale(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + base);
        ResultSet result = query(connection, "SELECT SUM(CAST(n AS DECIMAL(10,1))) / COUNT(*) s FROM o", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 33, 5);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1.40000"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that whole-number operands also receive quotient policy bounds and
   * quotients computed at that scale (#381).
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
  void integerOperandQuotientIsComputedAtDeclaredScale(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + base);
        ResultSet result = query(connection, "SELECT SUM(n) / COUNT(*) s FROM o", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 23, 4);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1.4000"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a count divided by a sum quotient follows the same policy in the
   * other direction (#381).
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
  void countOverSumQuotientIsComputedAtDeclaredScale(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT COUNT(*) / SUM(CAST(mpg AS DECIMAL(10,1))) s FROM mtcars",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 24, 4);
      assertTrue(result.next());
      assertEquals(new BigDecimal("0.0498"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a quotient whose integer part exceeds DECIMAL64 keeps every
   * leading digit: the value is computed at the declared precision and raises
   * SQLState 22003 instead of silently dropping digits (ISO/IEC 9075-2 6.27 GR
   * 5b, #381).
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
  void hugeQuotientKeepsEveryIntegerDigit(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT SUM(CAST(1234567890123456789.1 AS DECIMAL(20,1))) / COUNT(*) s FROM mtcars", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 43, 5);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1234567890123456789.10000"), result.getObject(1));
      assertFalse(result.next());
    }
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
   * Checks that a zero divisor yields NULL before the bounded quotient path is
   * reached, so the policy never divides by zero (#381).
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
  void zeroDivisorQuotientIsNull(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(CAST(mpg AS DECIMAL(10,1))) s FROM mtcars WHERE mpg IS NULL",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 33, 5);
      assertTrue(result.next());
      assertNull(result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that CTEs and derived tables report the declared quotient bounds and
   * materialize the quotients at that scale, including empty inputs (#381).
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
  void cteAndDerivedTablesReportDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "WITH c AS (" + GROUPED_DIVISION + ") SELECT c.s FROM c ORDER BY c.gear", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertEquals(GROUPED_QUOTIENTS, values(result, 1));
      }
      try (ResultSet result = query(connection, "SELECT d.s FROM (" + GROUPED_DIVISION + ") d ORDER BY d.gear",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertEquals(GROUPED_QUOTIENTS, values(result, 1));
      }
      try (ResultSet result = query(connection, "WITH c AS (" + EMPTY_GROUPED_DIVISION + ") SELECT c.s FROM c",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0) d", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a UNION ALL of aggregate quotients combines their declared bounds
   * and materializes the values at the combined scale (§9.5 SR 3c, #381).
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
  void unionAllCombinesQuotientBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars GROUP BY gear UNION ALL SELECT SUM(CAST(disp AS DECIMAL(12,1))) / COUNT(*) s FROM mtcars GROUP BY gear) q ORDER BY 1",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 35, 5);
        assertEquals(
            List.of(new BigDecimal("16.10667"), new BigDecimal("21.38000"), new BigDecimal("24.53333"),
                new BigDecimal("123.01667"), new BigDecimal("202.48000"), new BigDecimal("326.30000")),
            values(result, 1));
      }
      try (ResultSet result = query(connection,
          "SELECT s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear UNION ALL SELECT SUM(CAST(disp AS DECIMAL(12,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear) q",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 35, 5);
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that an INTERSECT of aggregate quotients keeps the declared bounds,
   * with and without rows (#381).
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
  void intersectKeepsQuotientBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT q.s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars GROUP BY gear INTERSECT SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars GROUP BY gear) q ORDER BY 1",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertEquals(List.of(new BigDecimal("16.10667"), new BigDecimal("21.38000"), new BigDecimal("24.53333")),
            values(result, 1));
      }
      try (ResultSet result = query(connection,
          "SELECT q.s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear INTERSECT SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear) q",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a recursive CTE reports the declared quotient bounds and
   * materializes the quotients at that scale (#381).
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
  void recursiveCteReportsDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "WITH RECURSIVE r(gear, s) AS (" + GROUPED_DIVISION
                + " UNION ALL SELECT r2.gear, r2.s FROM r r2 WHERE r2.gear < 3) SELECT r.s FROM r ORDER BY r.gear",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 33, 5);
      assertEquals(GROUPED_QUOTIENTS, values(result, 1));
    }
  }

  /**
   * Checks that LATERAL keeps the previous declarations: a plain aggregate and a
   * wrapped aggregate stay value-inferred while a LATERAL quotient receives the
   * policy bounds (#381 review finding 1).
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
  void lateralQuotientsKeepTheirDeclaredTypes(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT g.s FROM (SELECT 1 x) t, LATERAL (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) s FROM mtcars) g",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 4, 1);
        assertTrue(result.next());
        assertEquals(new BigDecimal("642.9"), result.getObject(1));
      }
      try (ResultSet result = query(connection,
          "SELECT g.s FROM (SELECT 1 x) t, LATERAL (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars) g",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 33, 5);
        assertTrue(result.next());
        assertEquals(new BigDecimal("20.09063"), result.getObject(1));
      }
      try (ResultSet result = query(connection,
          "SELECT g.s + 1 x FROM (SELECT 1 x) t, LATERAL (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) s FROM mtcars) g",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 5, 1);
        assertTrue(result.next());
        assertEquals(new BigDecimal("643.9"), result.getObject(1));
      }
    }
  }

  /**
   * Checks that a row-level division keeps value inference instead of the
   * aggregate quotient policy, with and without rows (#382, #381 review finding
   * 4).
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
  void rowLevelDivisionKeepsValueInference(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT CAST(mpg AS DECIMAL(10,1)) / 3 s FROM mtcars GROUP BY mpg ORDER BY mpg LIMIT 1", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 17, 15);
        assertTrue(result.next());
        assertEquals(new BigDecimal("3.466666666666667"), result.getObject(1));
      }
      try (ResultSet result = query(connection, "SELECT CAST(mpg AS DECIMAL(10,1)) / 3 s FROM mtcars WHERE 1 = 0",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 0, 0);
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a scalar subquery projection reports the policy bounds and
   * computes its quotient at that scale (#381).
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
  void scalarSubqueryQuotientInheritsDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) FROM mtcars) s",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 33, 5);
      assertTrue(result.next());
      assertEquals(new BigDecimal("20.09063"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks the known deviation for a quotient whose left operand is a scalar
   * wrapper: ROUND leaves the operand without declared bounds, so the quotient
   * policy cannot apply and the bounds stay unknown until #475 is fixed. This is
   * not the #381 policy (#381 review finding 5).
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
  void roundQuotientBoundsRemainAKnownDeviation(boolean prepared) throws SQLException {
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
   * Reads all remaining values of one column as exact decimals, so the expected
   * scale is part of the assertion.
   *
   * @param result
   *          open result set
   * @param column
   *          one-based column index
   * @return the values in reading order
   * @throws SQLException
   *           if the values cannot be read
   */
  private static List<BigDecimal> values(ResultSet result, int column) throws SQLException {
    List<BigDecimal> values = new ArrayList<>();
    while (result.next()) {
      values.add(assertInstanceOf(BigDecimal.class, result.getObject(column)));
    }
    return values;
  }
}