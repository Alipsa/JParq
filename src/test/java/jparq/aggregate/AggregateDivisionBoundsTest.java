package jparq.aggregate;

import static jparq.support.QueryTestSupport.writeIntegerFixture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.RoundingMode;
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
 * Verifies that an exact division reports the declared quotient policy bounds
 * independently of returned rows, at any expression depth: the declared type of
 * a division depends on its operands, not on where the division sits (ISO/IEC
 * 9075-2 6.27 SR 1d). The quotient values are computed at those bounds so they
 * fit the declared type (6.27 GR 5b, #381). Row-level, window, and
 * scalar-subquery operand divisions receive the same policy (#382); only
 * unbounded-decimal and approximate operands keep value inference (#467), which
 * the tests below pin as the scope boundary.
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
  private static final List<BigDecimal> GROUPED_QUOTIENTS = List.of(new BigDecimal("16.106666666666666666667"),
      new BigDecimal("24.533333333333333333333"), new BigDecimal("21.380000000000000000000"));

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
      assertDecimalBounds(result.getMetaData(), 2, 49, 21);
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
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1.400000000000000000000"), result.getObject(1));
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
      assertDecimalBounds(result.getMetaData(), 1, 39, 20);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1.40000000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a count divided by a sum quotient follows the same policy in the
   * other direction: the sum's declared digit count extends the quotient scale,
   * so the ratio keeps every significant digit (#381, #382 review).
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
      assertDecimalBounds(result.getMetaData(), 1, 50, 30);
      assertTrue(result.next());
      assertEquals(new BigDecimal("0.049774459480479079172499611137"), result.getObject(1));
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
      assertDecimalBounds(result.getMetaData(), 1, 59, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("1234567890123456789.100000000000000000000"), result.getObject(1));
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
      assertDecimalBounds(result.getMetaData(), 2, 49, 21);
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
      assertDecimalBounds(result.getMetaData(), 2, 49, 21);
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
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT SUM(CAST(n AS DECIMAL(10,1))) / COUNT(*) s FROM o WHERE 1 = 0",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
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
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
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
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
        assertEquals(GROUPED_QUOTIENTS, values(result, 1));
      }
      try (ResultSet result = query(connection, "SELECT d.s FROM (" + GROUPED_DIVISION + ") d ORDER BY d.gear",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
        assertEquals(GROUPED_QUOTIENTS, values(result, 1));
      }
      try (ResultSet result = query(connection, "WITH c AS (" + EMPTY_GROUPED_DIVISION + ") SELECT c.s FROM c",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0) d", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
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
        assertDecimalBounds(result.getMetaData(), 1, 51, 21);
        assertEquals(
            List.of(new BigDecimal("16.106666666666666666667"), new BigDecimal("21.380000000000000000000"),
                new BigDecimal("24.533333333333333333333"), new BigDecimal("123.016666666666666666667"),
                new BigDecimal("202.480000000000000000000"), new BigDecimal("326.300000000000000000000")),
            values(result, 1));
      }
      try (ResultSet result = query(connection,
          "SELECT s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear UNION ALL SELECT SUM(CAST(disp AS DECIMAL(12,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear) q",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 51, 21);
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
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
        assertEquals(List.of(new BigDecimal("16.106666666666666666667"), new BigDecimal("21.380000000000000000000"),
            new BigDecimal("24.533333333333333333333")), values(result, 1));
      }
      try (ResultSet result = query(connection,
          "SELECT q.s FROM (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear INTERSECT SELECT SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*) s FROM mtcars WHERE 1 = 0 GROUP BY gear) q",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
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
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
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
        assertDecimalBounds(result.getMetaData(), 1, 49, 21);
        assertTrue(result.next());
        assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(1));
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
   * Checks that a row-level division reports the quotient policy bounds instead
   * of unknown or value-inferred bounds, with and without rows (#382).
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
  void rowLevelDivisionReportsDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT CAST(mpg AS DECIMAL(10,1)) / 3 s FROM mtcars GROUP BY mpg ORDER BY mpg LIMIT 1", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 14, 5);
        assertTrue(result.next());
        assertEquals(new BigDecimal("3.46667"), result.getObject(1));
      }
      try (ResultSet result = query(connection, "SELECT CAST(mpg AS DECIMAL(10,1)) / 3 s FROM mtcars WHERE 1 = 0",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 14, 5);
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a row-level division inside VALUES and a recursive CTE reports
   * the quotient policy bounds and computes its quotient at that scale (#382).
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
  void valuesAndRecursiveCteRowDivisionReportDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT x / 3 s FROM (VALUES (1), (2)) t(x)", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 14, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.3333"), result.getObject(1));
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.6667"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n / 3 s FROM r ORDER BY s",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 14, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.3333"), result.getObject(1));
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.6667"), result.getObject(1));
        assertTrue(result.next());
        assertEquals(new BigDecimal("1.0000"), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Pins the VALUES row-constructor deviation: a division inside a row
   * constructor is computed at the policy scale, but the constructor re-infers
   * the column type from the row values, so the declared quotient bounds do not
   * survive the VALUES channel. The row inference is a separate deviation from
   * the quotient policy, related to #559, and out of scope for #382.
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
  void valuesRowConstructorReinfersQuotientColumnBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT x FROM (VALUES (7 / 2)) v(x)", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 5, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("3.5000"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT x FROM (VALUES (7 / 2), (2 / 30000)) v(x)", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 7, 6);
        assertTrue(result.next());
        assertEquals(new BigDecimal("3.500000"), result.getObject(1));
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.000067"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT x FROM (VALUES (1 / 3), (20 / 3)) v(x)", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 5, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.3333"), result.getObject(1));
        assertTrue(result.next());
        assertEquals(new BigDecimal("6.6667"), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that quotients used in predicates, join conditions, and DISTINCT keep
   * their significant digits: the divisor's declared digit count extends the
   * quotient scale, so dividing by a large literal or a large bound parameter
   * does not round small ratios to zero and filter out every row (#382 review).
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
  void rowQuotientsKeepSignificantDigitsInPredicateJoinAndDistinct(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT COUNT(*) FROM mtcars WHERE cyl / 100000 > 0", prepared)) {
        assertTrue(result.next());
        assertEquals(32L, result.getLong(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT COUNT(DISTINCT hp / 100000) FROM mtcars", prepared)) {
        assertTrue(result.next());
        assertEquals(22L, result.getLong(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT COUNT(*) FROM mtcars a JOIN mtcars b ON a.hp / 100000 = b.hp / 100000", prepared)) {
        assertTrue(result.next());
        assertEquals(58L, result.getLong(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT 2 / 30000 s", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 16, 6);
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.000067"), result.getObject(1));
        assertFalse(result.next());
      }
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        PreparedStatement statement = connection.prepareStatement("SELECT COUNT(*) FROM mtcars WHERE cyl / ? > 0")) {
      // A bound divisor declares fifteen digits, so the quotient scale keeps
      // the significant digits of 6 / 123456789.123456 instead of rounding
      // every row to 0.0000 and dropping it from the predicate.
      statement.setBigDecimal(1, new BigDecimal("123456789.123456"));
      try (ResultSet result = statement.executeQuery()) {
        assertTrue(result.next());
        assertEquals(32L, result.getLong(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that every integer-family divisor reserves its declared capacity as
   * fractional digits, so a quotient used in a predicate keeps its significant
   * digits and the predicate keeps every row: an expression divisor, a cast
   * divisor, a ten-digit literal, and a bound parameter all reserve capacity
   * digits rather than a smaller count (ISO/IEC 9075-2 6.27 SR 1d with GR 5b,
   * #382 review).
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
  void integerFamilyDivisorsKeepEveryRow(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT COUNT(*) FROM mtcars WHERE cyl / (hp * 1000) > 0", prepared)) {
        assertTrue(result.next());
        assertEquals(32L, result.getLong(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT COUNT(*) FROM mtcars WHERE cyl / (100000 + 0) > 0", prepared)) {
        assertTrue(result.next());
        assertEquals(32L, result.getLong(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT COUNT(*) FROM mtcars WHERE cyl / CAST(100000 AS INTEGER) > 0",
          prepared)) {
        assertTrue(result.next());
        assertEquals(32L, result.getLong(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT COUNT(*) FROM mtcars WHERE cyl / 1000000000 > 0", prepared)) {
        assertTrue(result.next());
        assertEquals(32L, result.getLong(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT 1 / 999999999 a, 1 / 1000000000 b", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 20, 10);
        assertDecimalBounds(result.getMetaData(), 2, 21, 11);
        assertTrue(result.next());
        assertEquals(new BigDecimal("1.0E-9"), result.getObject(1));
        assertEquals(new BigDecimal("1.00E-9"), result.getObject(2));
        assertFalse(result.next());
      }
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        PreparedStatement statement = connection.prepareStatement("SELECT COUNT(*) FROM mtcars WHERE cyl / ? > 0")) {
      // A bound integer divisor declares its ten-digit capacity, so the quotient
      // of 6 / 1000000000 keeps nine fractional digits instead of rounding to
      // zero and dropping every row from the predicate.
      statement.setObject(1, Integer.valueOf(1000000000));
      try (ResultSet result = statement.executeQuery()) {
        assertTrue(result.next());
        assertEquals(32L, result.getLong(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a signed literal divisor reserves the digit count of its
   * magnitude, seen through parentheses as well, so the sign of an operand does
   * not change the quotient bounds or round a small ratio to zero (#382 review).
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
  void signedDivisorsKeepTheDigitCountOfTheirMagnitude(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT 1 / 30000 a, 1 / -30000 b, -1 / 30000 c, -7 / 2 d, 1 / -(30000) e, 1 / (-30000) f", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 16, 6);
      assertDecimalBounds(result.getMetaData(), 2, 16, 6);
      assertDecimalBounds(result.getMetaData(), 3, 16, 6);
      assertDecimalBounds(result.getMetaData(), 4, 14, 4);
      assertDecimalBounds(result.getMetaData(), 5, 16, 6);
      assertDecimalBounds(result.getMetaData(), 6, 16, 6);
      assertTrue(result.next());
      assertEquals(new BigDecimal("0.000033"), result.getObject(1));
      assertEquals(new BigDecimal("-0.000033"), result.getObject(2));
      assertEquals(new BigDecimal("-0.000033"), result.getObject(3));
      assertEquals(new BigDecimal("-3.5000"), result.getObject(4));
      assertEquals(new BigDecimal("-0.000033"), result.getObject(5));
      assertEquals(new BigDecimal("-0.000033"), result.getObject(6));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that the quotient bounds are monotone in the divisor declaration: a
   * SMALLINT divisor reserves five digits and the narrower quotient stays
   * strictly inside the bounds of an INTEGER quotient, which reserves the
   * ten-digit capacity (ISO/IEC 9075-2 6.27 SR 1d, #382 review).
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
  void narrowerDivisorDeclarationGivesNarrowerBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet small = query(connection, "SELECT CAST(cyl AS SMALLINT) / CAST(7 AS SMALLINT) s FROM mtcars LIMIT 1",
            prepared);
        ResultSet wide = query(connection, "SELECT cyl / hp s FROM mtcars LIMIT 1", prepared)) {
      assertDecimalBounds(small.getMetaData(), 1, 11, 6);
      assertDecimalBounds(wide.getMetaData(), 1, 21, 11);
      assertTrue(small.next());
      assertEquals(new BigDecimal("0.857143"), small.getObject(1));
      assertTrue(wide.next());
      assertEquals(new BigDecimal("0.05454545455"), wide.getObject(1));
    }
  }

  /**
   * Pins the documented rounding boundary of the quotient scale policy: a divisor
   * declaring a single digit keeps the plain four-digit increment, so per-row
   * quotients round at scale four and the rounding accumulates in the aggregate
   * (ISO/IEC 9075-2 6.27 SR 1d leaves this implementation-defined, #382 review).
   * The exact sums of SUM(cyl / 7) are 16, 8, and 30/7, and 1 / 3 * 100 is
   * 33.3333..., but the policy reports 16.0004, 7.9996, and 4.2857, and 33.3300;
   * chained divisions round at each step, so 1 / 7 / 7 reports 0.02041429 instead
   * of 0.02040816....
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
  void singleDigitDivisorsRoundAtThePlainIncrement(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT SUM(cyl / 7) s FROM mtcars GROUP BY gear ORDER BY gear",
          prepared)) {
        assertEquals(List.of(new BigDecimal("16.0004"), new BigDecimal("7.9996"), new BigDecimal("4.2857")),
            values(result, 1));
      }
      try (ResultSet result = query(connection, "SELECT 1 / 3 * 100 s", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 17, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("33.3300"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT 1 / 7 / 7 s", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 18, 8);
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.02041429"), result.getObject(1));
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
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks the known deviation for a quotient whose left operand is a scalar
   * wrapper: ROUND leaves the operand without declared bounds, so the quotient
   * policy cannot apply and the bounds stay unknown. The standard ties ROUND's
   * result type to its argument, which would declare DECIMAL(29,1) here and make
   * the quotient DECIMAL(49,21); that fix is tracked in #424, not #381. The
   * assertion pins the current unknown-bounds declaration until then.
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
   * Checks that a quoted column reference resolves to its declared operand type,
   * so the quotient reports the policy bounds and computes its value at that
   * scale instead of failing store assignment (#381 review finding 1).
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
  void quotedColumnQuotientResolvesDeclaredOperand(boolean prepared) throws SQLException {
    String cte = "WITH a AS (SELECT gear, CAST(mpg AS DECIMAL(10,1)) \"V\" FROM mtcars)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, cte + " SELECT SUM(a.\"V\") / COUNT(*) s FROM a", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, cte + " SELECT SUM(\"V\") / COUNT(*) s FROM a", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            cte + " SELECT gear, SUM(\"V\") / COUNT(*) s FROM a GROUP BY gear ORDER BY gear", prepared)) {
      assertDecimalBounds(result.getMetaData(), 2, 49, 21);
      assertEquals(GROUPED_QUOTIENTS, values(result, 2));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a quotient over joined tables resolves each operand through its
   * qualified reference, so tables sharing a column name with different decimal
   * types cannot pick the wrong declared bounds (#381 review finding 1).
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
  void joinQuotientResolvesQualifiedOperandTypes(boolean prepared) throws SQLException {
    String ctes = "WITH a AS (SELECT gear, CAST(mpg AS DECIMAL(10,1)) v FROM mtcars),"
        + " b AS (SELECT DISTINCT gear, CAST(gear AS DECIMAL(10,3)) v FROM mtcars)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, ctes + " SELECT SUM(a.v) / COUNT(*) s FROM a JOIN b ON a.gear = b.gear",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, ctes + " SELECT SUM(b.v) / COUNT(*) s FROM b JOIN a ON a.gear = b.gear",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 49, 23);
      assertTrue(result.next());
      assertEquals(new BigDecimal("3.68750000000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, ctes + " SELECT SUM(a.v) / COUNT(*) s FROM b JOIN a ON a.gear = b.gear",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that the quotient is divided once, directly to the declared scale,
   * instead of rounding through a precision-limited intermediate, which could
   * carry a run of nines into the wrong digit: the exact quotient of
   * 9000000000000000000 / 180000000000000000000001 is
   * 0.00004999999999999999999999972..., and the 24-digit divisor reserves 25
   * fractional digits under the quotient scale policy (#382 review), so the run
   * of nines rounds to 0.00005 at the declared scale instead of collapsing to
   * 0.0000 (#381 review finding 2).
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
  void quotientRoundsOnceAtDeclaredScale(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT MAX(CAST(9000000000000000000 AS BIGINT))"
            + " / CAST(180000000000000000000001 AS DECIMAL(24,0)) s FROM mtcars", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 44, 25);
      assertTrue(result.next());
      assertEquals(new BigDecimal("0.0000500000000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that an aggregate quotient nested in a wider expression keeps the
   * policy bounds and the bounded computation wherever it appears: the wrapped
   * positions report the enclosing expression's declared type but compute the
   * quotient at the policy scale, matching the plain quotient (ISO/IEC 9075-2
   * 6.27 SR 1d, #381 review finding 3).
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
  void wrappedUngroupedQuotientsMatchDeclaredBounds(boolean prepared) throws SQLException {
    String quotient = "SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT " + quotient + " s, (" + quotient + ") + 0 t," + " -(" + quotient
            + ") u, CAST(" + quotient + " AS DECIMAL(12,6)) c," + " COALESCE(" + quotient + ", 0) d FROM mtcars",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 49, 21);
      assertDecimalBounds(result.getMetaData(), 2, 50, 21);
      assertDecimalBounds(result.getMetaData(), 3, 49, 21);
      assertDecimalBounds(result.getMetaData(), 4, 12, 6);
      assertDecimalBounds(result.getMetaData(), 5, 49, 21);
      assertTrue(result.next());
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(1));
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(2));
      assertEquals(new BigDecimal("-20.090625000000000000000"), result.getObject(3));
      assertEquals(new BigDecimal("20.090625"), result.getObject(4));
      assertEquals(new BigDecimal("20.090625000000000000000"), result.getObject(5));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a grouped wrapped quotient matches the plain quotient: the
   * grouped evaluator binds the quotient as one slot, so its value keeps the
   * policy scale inside the wider expression (#381 review finding 3).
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
  void groupedWrappedQuotientMatchesPlainQuotient(boolean prepared) throws SQLException {
    String quotient = "SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT gear, " + quotient + " s, (" + quotient + ") + 0 t" + " FROM mtcars GROUP BY gear ORDER BY gear",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 2, 49, 21);
      assertDecimalBounds(result.getMetaData(), 3, 50, 21);
      List<BigDecimal> plain = new ArrayList<>();
      List<BigDecimal> wrapped = new ArrayList<>();
      while (result.next()) {
        plain.add(assertInstanceOf(BigDecimal.class, result.getObject(2)));
        wrapped.add(assertInstanceOf(BigDecimal.class, result.getObject(3)));
      }
      assertEquals(GROUPED_QUOTIENTS, plain);
      assertEquals(GROUPED_QUOTIENTS, wrapped);
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a HAVING predicate over a wrapped quotient filters groups like
   * the plain quotient: both compare the quotient at the policy scale, so the
   * same groups survive (#381 review finding 3).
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
  void havingWrappedQuotientFiltersLikePlainQuotient(boolean prepared) throws SQLException {
    String quotient = "SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      // The grouped quotient is 16.106666666666666666667 at the declared scale;
      // a threshold one digit below its last digit keeps gear 3 on both sides.
      assertEquals(List.of(3, 4, 5), havingGears(connection, quotient + " > 16.106666666666666666", prepared));
      assertEquals(List.of(3, 4, 5),
          havingGears(connection, "(" + quotient + ") + 0 > 16.106666666666666666", prepared));
    }
  }

  /**
   * Checks that a quotient nested in a JSON constructor keeps the policy scale:
   * the JSON literal renders the bounded quotient, not the DECIMAL64 division
   * (#381 review finding 3).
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
  void jsonArrayQuotientKeepsDeclaredScale(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT JSON_ARRAY(SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)) s FROM mtcars", prepared)) {
      assertTrue(result.next());
      assertEquals("[20.090625000000000000000]", result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a quotient whose operand is a wrapped aggregate expression
   * receives the policy bounds: the declared type of a division depends on its
   * operands, so an inner quotient reports bounds independently of rows like a
   * bare aggregate call (ISO/IEC 9075-2 6.27 SR 1d, #381 review finding 1).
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
  void wrappedAggregateOperandQuotientReportsDeclaredBounds(boolean prepared) throws SQLException {
    String quotient = "SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (" + quotient + ") / 3 s FROM mtcars WHERE 1 = 0", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 53, 25);
      assertTrue(result.next());
      assertNull(result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (" + quotient + ") / 3 s FROM mtcars", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 53, 25);
      assertTrue(result.next());
      assertEquals(new BigDecimal("6.6968750000000000000000000"), result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT gear, (" + quotient + ") / 3 s FROM mtcars GROUP BY gear ORDER BY gear", prepared)) {
      assertDecimalBounds(result.getMetaData(), 2, 53, 25);
      assertEquals(List.of(new BigDecimal("5.3688888888888888888890000"), new BigDecimal("8.1777777777777777777776667"),
          new BigDecimal("7.1266666666666666666666667")), values(result, 2));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that arithmetic over an aggregate operand keeps the policy bounds for
   * the whole division: {@code (SUM(x) + 1) / 2} declares the same bounds as
   * {@code (SUM(x) + 1) / COUNT(*)}, because its operands carry declared bounds
   * independently of rows (ISO/IEC 9075-2 6.27 SR 1d, #381 review finding 1).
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
  void wrappedAggregateArithmeticQuotientReportsDeclaredBounds(boolean prepared) throws SQLException {
    String sum = "SUM(CAST(mpg AS DECIMAL(10,1)))";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (" + sum + " + 1) / 2 s FROM mtcars WHERE 1 = 0", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 34, 5);
      assertTrue(result.next());
      assertNull(result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (" + sum + " + 1) / 2 s FROM mtcars", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 34, 5);
      assertTrue(result.next());
      assertEquals(new BigDecimal("321.95000"), result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT gear, (" + sum + " + 1) / 2 s FROM mtcars GROUP BY gear ORDER BY gear", prepared)) {
      assertDecimalBounds(result.getMetaData(), 2, 34, 5);
      assertEquals(List.of(new BigDecimal("121.30000"), new BigDecimal("147.70000"), new BigDecimal("53.95000")),
          values(result, 2));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a quotient of two aggregate quotients composes the policy on the
   * bounded inner quotients: the outer division declares bounds from the inner
   * quotients' declared types — the divisor quotient's 49 declared digits extend
   * the scale to 71 — and computes at those bounds (ISO/IEC 9075-2 6.27 SR 1d,
   * #381 review finding 1, #382 review).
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
  void nestedQuotientsComposeDeclaredBounds(boolean prepared) throws SQLException {
    String inner = "SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)";
    String other = "SUM(CAST(disp AS DECIMAL(10,2))) / COUNT(*)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (" + inner + ") / (" + other + ") s FROM mtcars WHERE 1 = 0",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 121, 71);
      assertTrue(result.next());
      assertNull(result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (" + inner + ") / (" + other + ") s FROM mtcars", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 121, 71);
      assertTrue(result.next());
      assertEquals(new BigDecimal("0.08707724397610759707981742086657366147011417968062196096490634015521935"),
          result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that a HAVING predicate over a wrapped aggregate quotient compares the
   * bounded value: at the boundary of the declared scale the predicate keeps the
   * group the DECIMAL64 division would drop (#381 review finding 1).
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
  void havingWrappedAggregateQuotientComparesBoundedValue(boolean prepared) throws SQLException {
    String quotient = "SUM(CAST(mpg AS DECIMAL(10,1))) / COUNT(*)";
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      // The bounded quotient is 5.3688888888888888888890000 at the declared
      // scale 25, one unit above a threshold at its last digit's scale; the
      // predicate compares the bounded value, so gear 3 survives. The former
      // DECIMAL64 gap is subsumed: the scale-25 quotient carries more digits
      // than the approximate inference, and both exceed the exact 241.6 / 45.
      assertEquals(List.of(3, 4, 5),
          havingGears(connection, "(" + quotient + ") / 3 > 5.3688888888888888888889999", prepared));
    }
  }

  /**
   * Checks the scope boundary for operands without declared exact bounds: a
   * windowed aggregate and a scalar subquery resolve to their declared operand
   * types, so their quotients receive the policy bounds like any other exact
   * division (#382, #381 review finding 1).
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
  void windowAndScalarSubqueryOperandQuotientsReportDeclaredBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT (SUM(CAST(mpg AS DECIMAL(10,1))) OVER () + 1) / 2 s FROM mtcars",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 34, 5);
      assertTrue(result.next());
      assertEquals(new BigDecimal("321.95000"), result.getObject(1));
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection,
            "SELECT (SELECT SUM(CAST(mpg AS DECIMAL(10,1))) FROM mtcars) / 2 s FROM mtcars", prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 33, 5);
      assertTrue(result.next());
      assertEquals(new BigDecimal("321.45000"), result.getObject(1));
    }
  }

  /**
   * Checks that the reserved quotient scale stays inside the engine's exact-digit
   * bound: every chained division divides at its own declared scale, and the cap
   * keeps a long chain inside the bound instead of raising the bound's overflow
   * for a quotient that lost no leading digit, while a wide declared pair
   * composes to bounds that hold the full quotient (#382 review). Each step
   * rounds at its own scale, so the chain keeps the exact quotient's leading
   * digits and is checked within 10^-50 rather than digit for digit.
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
  void chainedDivisionStaysInsideTheExactDigitBound(boolean prepared) throws SQLException {
    StringBuilder chain = new StringBuilder("SELECT 1");
    for (int step = 0; step < 30; step++) {
      chain.append(" / CAST(3 AS DECIMAL(38,37))");
    }
    chain.append(" s");
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, chain.toString(), prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 2120, 1000);
      assertTrue(result.next());
      BigDecimal quotient = assertInstanceOf(BigDecimal.class, result.getObject(1));
      BigDecimal exact = BigDecimal.ONE.divide(BigDecimal.valueOf(3).pow(30), 1000, RoundingMode.HALF_UP);
      assertTrue(quotient.subtract(exact).abs().compareTo(BigDecimal.ONE.movePointLeft(50)) < 0,
          "chained quotient drifted from the exact value: " + quotient);
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT CAST(1 AS DECIMAL(38,18)) / CAST(3 AS DECIMAL(38,18)) s",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 95, 57);
      assertTrue(result.next());
      assertEquals(BigDecimal.ONE.divide(BigDecimal.valueOf(3), 57, RoundingMode.HALF_UP), result.getObject(1));
      assertFalse(result.next());
    }
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars);
        ResultSet result = query(connection, "SELECT CAST(1 AS DECIMAL(600,300)) / CAST(3 AS DECIMAL(600,300)) + 0 s",
            prepared)) {
      assertDecimalBounds(result.getMetaData(), 1, 1502, 901);
      assertTrue(result.next());
      assertEquals(BigDecimal.ONE.divide(BigDecimal.valueOf(3), 901, RoundingMode.HALF_UP), result.getObject(1));
      assertFalse(result.next());
    }
  }

  /**
   * Checks that an aggregate quotient with a large integer divisor keeps every
   * group: the divisor product reserves the nineteen-digit capacity of its
   * integer family, so the quotient scale keeps the significant digits of a ratio
   * below one part in a hundred thousand and the predicate keeps all three gears
   * (#382 review).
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
  void havingQuotientWithLargeIntegerDivisorKeepsEveryGroup(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      assertEquals(List.of(3, 4, 5), havingGears(connection, "SUM(cyl) / (COUNT(*) * 100000) > 0", prepared));
    }
  }

  /**
   * Checks that an approximate numeric literal makes the quotient approximate
   * (ISO/IEC 9075-2 6.27 SR 2 with 5.3 SR 23): the literal is typed as an
   * approximate numeric value (#607), so the quotient promotes to DOUBLE and
   * reports a DOUBLE column instead of the exact quotient policy's decimal
   * bounds. An aggregate over the approximate quotient is DOUBLE as well.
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
  void approximateLiteralDivisorYieldsDouble(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT cyl / 3.5e0 b FROM mtcars LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT 3.5e0 / cyl b FROM mtcars LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(0.5833333333333334), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT MIN(cyl / 3.5e0) s FROM mtcars", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.1428571428571428), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that an operand deriving from an approximate numeric literal makes the
   * quotient approximate even when the literal is wrapped: parentheses, a unary
   * sign, the arithmetic operators, and the result branches of CASE, COALESCE,
   * IFNULL, and NULLIF all propagate the approximateness, because the operand's
   * value still comes from the literal (ISO/IEC 9075-2 6.27 SR 2 with 5.3 SR 23,
   * #382 review). The literal is typed as an approximate numeric value (#607), so
   * the quotient promotes to DOUBLE.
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
  void wrappedApproximateOperandsYieldDouble(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT cyl / (3.5e0 + 0) b, cyl / COALESCE(3.5e0, 1) c, (cyl * 1e0) / 3 d FROM mtcars LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(2));
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(3));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(2));
        assertEquals(Double.valueOf(2.0), result.getObject(3));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT CASE WHEN cyl > 5 THEN 3.5e0 ELSE 1 END / 2 b FROM mtcars LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.75), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT cyl / NULLIF(3.5e0, 0) b FROM mtcars LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT cyl / IFNULL(3.5e0, 1) b FROM mtcars LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT MIN(cyl / (3.5e0 + 0)) s FROM mtcars", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.1428571428571428), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that an approximate numeric literal keeps the quotient approximate
   * through the query contexts that carry declarations and values: derived
   * tables, CTEs, scalar subqueries, window functions, LATERAL, VALUES-derived
   * tables, set operations, grouped and empty aggregates, and recursive CTEs
   * (ISO/IEC 9075-2 6.27 SR 2 with 5.3 SR 23, #607).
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
  void approximateLiteralDivisionKeepsDoubleThroughQueryContexts(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT b FROM (SELECT cyl / 3.5e0 b FROM mtcars) d LIMIT 1",
          prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "WITH c AS (SELECT cyl / 3.5e0 b FROM mtcars) SELECT b FROM c LIMIT 1",
          prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT cyl / (SELECT MAX(3.5e0) FROM mtcars) b FROM mtcars LIMIT 1",
          prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT (SELECT MAX(cyl) FROM mtcars) / 3.5e0 b", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(2.2857142857142856), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT MAX(cyl / 3.5e0) OVER () b FROM mtcars LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(2.2857142857142856), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT g.b FROM (SELECT cyl x FROM mtcars LIMIT 1) t,"
          + " LATERAL (SELECT t.x / 3.5e0 b FROM mtcars) g LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT v / 3.5e0 b FROM (VALUES (4)) t(v)", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.1428571428571428), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT cyl / 3.5e0 b FROM mtcars LIMIT 1 UNION ALL SELECT 2 / 3.5e0",
          prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.7142857142857142), result.getObject(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(0.5714285714285714), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT gear, AVG(cyl / 3.5e0) s FROM mtcars GROUP BY gear ORDER BY gear LIMIT 1", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(2));
        assertTrue(result.next());
        assertEquals(Double.valueOf(2.133333333333333), result.getObject(2));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT AVG(cyl / 3.5e0) s FROM mtcars WHERE 1 = 0", prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertNull(result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "WITH RECURSIVE r(n, b) AS (SELECT 1, 3.5e0 UNION ALL SELECT n + 1, b / 2 FROM r WHERE n < 3)"
              + " SELECT b FROM r ORDER BY n",
          prepared)) {
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(3.5), result.getObject(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.75), result.getObject(1));
        assertTrue(result.next());
        assertEquals(Double.valueOf(0.875), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a correlated DOUBLE binding keeps the quotient approximate: the
   * binding is inlined as an approximate numeric literal, so a division by the
   * binding promotes to DOUBLE like a division by an approximate literal, while
   * an exact decimal-point literal inside the same subquery keeps the exact
   * quotient policy (ISO/IEC 9075-2 5.3 SR 23 with 6.27 SR 2, #607).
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
  void correlatedApproximateBindingKeepsTheQuotientApproximate(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT t.gear, (SELECT MAX(cyl / t.mpg) FROM mtcars) x FROM mtcars t WHERE t.gear = 4 LIMIT 1", prepared)) {
        assertEquals(Types.INTEGER, result.getMetaData().getColumnType(1));
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(2));
        assertTrue(result.next());
        assertEquals(4, result.getInt(1));
        assertEquals(Double.valueOf(0.38095238095238093), result.getObject(2));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT t.gear, (SELECT MAX(cyl / 2.5) FROM mtcars) x FROM mtcars t WHERE t.gear = 4 LIMIT 1", prepared)) {
        assertEquals(Types.DECIMAL, result.getMetaData().getColumnType(2));
        assertTrue(result.next());
        assertEquals(new BigDecimal("3.2000"), result.getObject(2));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a decimal-point literal is an exact numeric literal (ISO/IEC
   * 9075-2 5.3 SR 22), not an approximate numeric literal, so it keeps the exact
   * quotient policy: the quotient reports the policy bounds of the operand
   * declarations and the value is computed exactly; an approximate numeric
   * literal instead promotes the quotient to DOUBLE (#607).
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
  void plainDecimalDivisorKeepsTheExactPolicy(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT cyl / 2.5 b FROM mtcars LIMIT 1", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 15, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("2.4000"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT cyl / (2.5 + 0) b FROM mtcars LIMIT 1", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 15, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("2.4000"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT cyl / NULLIF(2.5, 0) b FROM mtcars LIMIT 1", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 15, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("2.4000"), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that a quotient beyond the exact digit bound whose trailing zeros
   * carry it past the bound is compacted instead of rejected: the padded value
   * 2000 at the declared scale 1000 counts 1004 digits but loses no leading
   * significant digit, so the scale-aligned step of the quotient accepts it
   * (ISO/IEC 9075-2 6.27 general rule 5 b rejects only a lost leading digit, #382
   * review). The compacted scale is clamped at zero, so a following step reads
   * 2000 rather than the scientific-notation 2E+3, wherever the quotient sits. A
   * genuine loss still raises 22003, pinned by
   * jparq.DecimalArithmeticOverflowTest.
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
  void paddedQuotientBeyondTheDeclaredScaleIsCompacted(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection,
          "SELECT CAST(1000 AS DECIMAL(600,500)) / CAST(0.5 AS DECIMAL(600,500)) s FROM mtcars LIMIT 1", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 1600, 1000);
        assertTrue(result.next());
        BigDecimal quotient = assertInstanceOf(BigDecimal.class, result.getObject(1));
        assertEquals(0, new BigDecimal("2000").compareTo(quotient));
        assertEquals(1000, quotient.scale());
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT CAST(1000 AS DECIMAL(600,500)) / CAST(0.5 AS DECIMAL(600,500)) + 0 s FROM mtcars LIMIT 1",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 1601, 1000);
        assertTrue(result.next());
        assertEquals(new BigDecimal("2000"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT CAST(1000 AS DECIMAL(600,500)) / CAST(0.5 AS DECIMAL(600,500)) * 1 s FROM mtcars LIMIT 1",
          prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 1601, 1000);
        assertTrue(result.next());
        assertEquals(new BigDecimal("2000"), result.getObject(1));
        assertEquals("2000", result.getString(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection,
          "SELECT s * 1 v FROM (SELECT CAST(1000 AS DECIMAL(600,500)) / CAST(0.5 AS DECIMAL(600,500)) s"
              + " FROM mtcars) t LIMIT 1",
          prepared)) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("2000"), result.getObject(1));
        assertEquals("2000", result.getString(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks that the aggregate argument channel resolves a quotient argument
   * through the same policy as a plain projection: MIN and MAX of a quotient
   * report the plain quotient's declared bounds instead of re-deriving the
   * operand types through the argument schema (#382 review).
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
  void minMaxArgumentChannelMatchesPlainQuotientBounds(boolean prepared) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:jparq:" + mtcars)) {
      try (ResultSet result = query(connection, "SELECT MIN(cyl / 3) s FROM mtcars", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 14, 4);
        assertTrue(result.next());
        assertEquals(new BigDecimal("1.3333"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT MIN(cyl / hp) s FROM mtcars", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 21, 11);
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.02388059701"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT MIN(3 / cyl) s FROM mtcars", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 21, 11);
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.37500000000"), result.getObject(1));
        assertFalse(result.next());
      }
      try (ResultSet result = query(connection, "SELECT MAX(CAST(mpg AS DECIMAL(10,1)) / 3) s FROM mtcars", prepared)) {
        assertDecimalBounds(result.getMetaData(), 1, 14, 5);
        assertTrue(result.next());
        assertEquals(new BigDecimal("11.30000"), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Runs a grouped HAVING query and returns the surviving gear values in order.
   *
   * @param connection
   *          fixture connection
   * @param having
   *          the HAVING predicate
   * @param prepared
   *          whether to use a prepared statement
   * @return the surviving gear values in gear order
   * @throws SQLException
   *           if query execution fails
   */
  private static List<Integer> havingGears(Connection connection, String having, boolean prepared) throws SQLException {
    try (ResultSet result = query(connection,
        "SELECT gear FROM mtcars GROUP BY gear HAVING " + having + " ORDER BY gear", prepared)) {
      List<Integer> gears = new ArrayList<>();
      while (result.next()) {
        gears.add(result.getInt(1));
      }
      return gears;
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