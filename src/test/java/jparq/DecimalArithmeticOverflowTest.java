package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLDataException;
import java.sql.SQLException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Keeps exact decimal arithmetic within its digit bound, classifying extreme
 * exponents as SQLState 22003 instead of leaking an unclassified
 * ArithmeticException or rescaling into multi-second, very large work (#362).
 */
class DecimalArithmeticOverflowTest {
  private static String jdbcUrl;

  /**
   * Locates the decimal fixtures.
   *
   * @throws Exception
   *           if fixture lookup fails
   */
  @BeforeAll
  static void locateFixtures() throws Exception {
    jdbcUrl = "jdbc:jparq:" + Path.of(DecimalArithmeticOverflowTest.class.getResource("/hf").toURI());
  }

  /**
   * Rejects binary arithmetic operands whose exact digit count exceeds the bound,
   * in every direction and representation, instead of leaking an unclassified
   * ArithmeticException or materializing a huge value. The materializing forms
   * used to succeed after seconds of rescaling.
   *
   * @param sql
   *          the arithmetic projection
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT 1e999999999 + 1", "SELECT '1e999999999' + 1", "SELECT 1 + 1e999999999", "SELECT 1e-999999999 + 1",
      "SELECT 1 - 1e999999999", "SELECT 1e999999999 * 2", "SELECT 1e999999999 / 2", "SELECT 1e999999999 % 2",
      "SELECT '1e20000000' + 1", "SELECT '1e20000000' % 3",
  })
  void rejectsExtremeBinaryOperands(String sql) throws Exception {
    assertDecimalBoundFailure(sql);
  }

  /**
   * Rejects extreme operands in SUM, AVG, and their window forms, which
   * accumulate with the same BigDecimal arithmetic.
   *
   * @param sql
   *          the aggregate projection
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT SUM(1e999999999) FROM optimized WHERE id = 1", "SELECT AVG(1e999999999) FROM optimized WHERE id = 1",
      "SELECT SUM('1e20000000') FROM optimized WHERE id = 1",
      "SELECT SUM(1e999999999) OVER () AS v FROM optimized WHERE id = 1",
      "SELECT AVG(1e999999999) OVER () AS v FROM optimized WHERE id = 1",
  })
  void rejectsExtremeAggregateOperands(String sql) throws Exception {
    assertDecimalBoundFailure(sql);
  }

  /**
   * Rejects extreme operands and rounding scales in the exact decimal functions,
   * whose pow, setScale, and remainder steps expand extreme exponents the same
   * way binary arithmetic does.
   *
   * @param sql
   *          the function projection
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT TRUNC(1, -999999999)", "SELECT ROUND(1.5, 999999999)", "SELECT MOD(1e20000000, 3)",
      "SELECT FLOOR('1e20000000')", "SELECT CEIL(1e999999999)", "SELECT ABS(1e999999999)",
  })
  void rejectsExtremeFunctionOperands(String sql) throws Exception {
    assertDecimalBoundFailure(sql);
  }

  /**
   * Rejects the first digit counts beyond the bound, pinning the boundary from
   * the failing side.
   *
   * @param digits
   *          the integer digit count of the left operand
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(ints = {
      1001, 1500
  })
  void rejectsOperandsJustBeyondBound(int digits) throws Exception {
    assertDecimalBoundFailure("SELECT " + "9".repeat(digits) + " + 1");
  }

  /**
   * Keeps normal decimal arithmetic exact and keeps extreme literals valid values
   * on their own, so the bound rejects operations rather than values.
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void keepsNormalArithmeticAndStandaloneLiterals() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT 1.5 + 2.25, '1e5' + 1, 1e5 * 2")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("3.75"), result.getObject(1));
        assertEquals(new BigDecimal("100001"), result.getObject(2));
        assertEquals(new BigDecimal("2E+5"), result.getObject(3));
      }
      try (var result = statement.executeQuery("SELECT 1e999999999")) {
        assertTrue(result.next());
        assertEquals("1E+999999999", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT " + "9".repeat(1000) + " + 1")) {
        assertTrue(result.next());
        assertEquals(0, ((BigDecimal) result.getObject(1)).compareTo(new BigDecimal("1e1000")));
      }
      try (var result = statement.executeQuery("SELECT SUM(amount) FROM optimized WHERE id = 1")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("0.01"), result.getObject(1));
      }
      try (var result = statement.executeQuery("SELECT amount + 1 FROM optimized WHERE id = 1")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("1.01"), result.getObject(1));
      }
    }
  }

  /**
   * Asserts the digit-bound failure classification for one projection.
   *
   * @param sql
   *          the projection that must fail with SQLState 22003
   * @throws Exception
   *           if opening a connection or execution fails
   */
  private void assertDecimalBoundFailure(String sql) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            result.getObject(1);
          }
        }
      }, sql);
      assertInstanceOf(SQLDataException.class, failure, sql);
      assertEquals("22003", failure.getSQLState(), sql);
      assertTrue(failure.getMessage().contains("1000"), failure.getMessage());
    }
  }
}