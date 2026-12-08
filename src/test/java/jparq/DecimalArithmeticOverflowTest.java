package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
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
   * Rejects extreme operands and rounding scales in the exact decimal functions.
   * Their pow, setScale, and remainder steps expand extreme exponents the same
   * way binary arithmetic does, and a rounding scale beyond int narrowing would
   * wrap into a small scale and silently change the result, so the bound is
   * checked on the unnarrowed scale argument (#362 review).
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
      "SELECT ROUND(1.55, 4294967297)", "SELECT TRUNC(1.55, 4294967296)",
      "SELECT ROUND(1.55, CAST(4294967297 AS BIGINT))", "SELECT ROUND(1.55, 1e20000000)",
      "SELECT ROUND(1.55, 2147483648)",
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
      try (var result = statement.executeQuery("SELECT ROUND(1.55, ' 1 ')")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("1.6"), result.getObject(1));
      }
    }
  }

  /**
   * Keeps zero operands working at any exponent: a zero carries one digit of
   * magnitude, and a zero whose exponent exceeds the bound is replaced with plain
   * zero so its exponent cannot expand results (#362 review). In-bound zeros keep
   * their scale, so normal zero arithmetic is unchanged.
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void keepsZeroOperandsCheap() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT 0e2000 + 1, 0e-2000 + 1, 0e-20000000 + 1, 0e2000 * 2")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("1"), result.getObject(1));
        assertEquals(new BigDecimal("1"), result.getObject(2));
        assertEquals(new BigDecimal("1"), result.getObject(3));
        assertEquals(new BigDecimal("0"), result.getObject(4));
      }
      try (var result = statement.executeQuery("SELECT SUM(0e2000) FROM optimized WHERE id = 1")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("0"), result.getObject(1));
      }
      try (var result = statement.executeQuery("SELECT CEIL(0e2000), FLOOR(0e2000), MOD(0e-2000, 3)")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("0"), result.getObject(1));
        assertEquals(new BigDecimal("0"), result.getObject(2));
        assertEquals(new BigDecimal("0"), result.getObject(3));
      }
      try (var result = statement.executeQuery("SELECT 0.00 + 1")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("1.00"), result.getObject(1));
      }
    }
  }

  /**
   * Keeps division and remainder by zero NULL for any operand size: the zero
   * divisor rule is magnitude-independent, matching the documented rule and the
   * DOUBLE and BIGINT branches (#362 review).
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void keepsZeroDivisorNullForAnyOperandSize() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement
          .executeQuery("SELECT 1 / 0, 1e2000 / 0, 1e999999999 / 0, 1 % 0, MOD(1e2000, 0), MOD(1e999999999, 0)")) {
        assertTrue(result.next());
        for (int column = 1; column <= 6; column++) {
          assertNull(result.getObject(column));
        }
      }
    }
  }

  /**
   * Rejects rounding scales that are not finite or not whole numbers: a NaN
   * arriving from a function result such as ACOS(2) must not silently narrow to a
   * zero scale (22003), and a fractional scale must not silently truncate; it is
   * a bad argument rather than an overflow, so it is classified 22023 (#362
   * review).
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void rejectsInvalidRoundingScales() throws Exception {
    assertSqlFailure("SELECT ROUND(1.55, ACOS(2))", "22003", "out of range");
    assertSqlFailure("SELECT TRUNC(1.55, ACOS(2))", "22003", "out of range");
    assertSqlFailure("SELECT ROUND(1.55, 1.9)", "22023", "whole number");
    assertSqlFailure("SELECT TRUNC(1.55, CAST(1.5 AS REAL))", "22023", "whole number");
  }

  /**
   * Rejects non-numeric rounding scales the way arithmetic rejects them: BOOLEAN
   * is not a numeric operand and must be converted with an explicit CAST (#664),
   * and binary, date, and array arguments are named by their SQL type instead of
   * leaking a parse failure or an identity hash (#362 review).
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void rejectsNonNumericRoundingScales() throws Exception {
    assertSqlFailure("SELECT ROUND(1.55, TRUE)", "42000", "BOOLEAN is not a numeric operand");
    assertSqlFailure("SELECT TRUNC(1.55, FALSE)", "42000", "BOOLEAN is not a numeric operand");
    assertSqlFailure("SELECT ROUND(1.55, X'01')", "42000", "VARBINARY is not a numeric operand");
    assertSqlFailure("SELECT ROUND(1.55, DATE '2024-01-01')", "42000", "DATE is not a numeric operand");
    assertSqlFailure("SELECT ROUND(1.55, ARRAY[1])", "42000", "ARRAY is not a numeric operand");
  }

  /**
   * Rejects an invalid MOD dividend even when the divisor is zero: the dividend
   * is parsed before the zero-divisor rule, so MOD('abc', 0) classifies the
   * invalid text (22018) and MOD(TRUE, 0) rejects BOOLEAN as a non-numeric
   * operand (42000), matching the % operator instead of hiding the invalid
   * operand behind a NULL (#362 review).
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void rejectsInvalidModOperandsEvenWhenDivisorIsZero() throws Exception {
    assertSqlFailure("SELECT MOD('abc', 0)", "22018", "numeric value");
    assertSqlFailure("SELECT MOD(TRUE, 0)", "42000", "BOOLEAN is not a numeric operand");
  }

  /**
   * Documents that the digit bound is per operand: an intermediate arithmetic
   * result can exceed the bound and is returned as-is, then fails as the operand
   * of the next operation (#362 review).
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void allowsIntermediateResultsBeyondBoundThenFailsAsNextOperand() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT 1e999 + 1e-1000")) {
        assertTrue(result.next());
        BigDecimal intermediate = (BigDecimal) result.getObject(1);
        long digits = Math.max((long) intermediate.precision() - intermediate.scale(), 0)
            + Math.max(intermediate.scale(), 0);
        assertTrue(digits > 1000, "intermediate result should exceed the 1000-digit bound, got " + digits);
      }
    }
    assertDecimalBoundFailure("SELECT 1e999 + 1e-1000 + 1");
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

  /**
   * Asserts the failure classification of one projection by SQLState and message
   * fragment.
   *
   * @param sql
   *          the projection that must fail
   * @param expectedSqlState
   *          the SQLState the failure must carry (22003, 22018, 22023, or 42000)
   * @param expectedMessage
   *          the message fragment identifying the failure
   * @throws Exception
   *           if opening a connection or execution fails
   */
  private void assertSqlFailure(String sql, String expectedSqlState, String expectedMessage) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            result.getObject(1);
          }
        }
      }, sql);
      assertEquals(expectedSqlState, failure.getSQLState(), sql);
      assertTrue(failure.getMessage().contains(expectedMessage), failure.getMessage());
    }
  }
}