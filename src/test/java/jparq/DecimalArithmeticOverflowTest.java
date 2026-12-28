package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.sql.Types;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Keeps exact decimal arithmetic within its digit bound and approximate numeric
 * literals within the approximate range, classifying extreme exponents instead
 * of leaking an unclassified ArithmeticException, an infinity, or multi-second,
 * very large work: an exact operand beyond the 1000-digit bound raises SQLState
 * 22003, and an approximate numeric literal that overflows the approximate
 * range is rejected as a syntax error (SQLState 42000) at prepare time, while
 * an underflowing literal keeps the rounded zero value (#362, #607).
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
   * Rejects exact binary arithmetic operands whose digit count exceeds the bound,
   * in every direction, instead of leaking an unclassified ArithmeticException or
   * materializing a huge value. The materializing forms used to succeed after
   * seconds of rescaling. The unquoted approximate forms of the same values are
   * rejected as out of range at the literal instead (#607), covered by
   * rejectsExtremeApproximateLiterals.
   *
   * @param sql
   *          the arithmetic projection
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT '1e999999999' + 1", "SELECT 1 + '1e999999999'", "SELECT '1e-999999999' + 1", "SELECT 1 - '1e999999999'",
      "SELECT '1e999999999' * 2", "SELECT '1e999999999' / 2", "SELECT '1e999999999' % 2", "SELECT '1e20000000' + 1",
      "SELECT '1e20000000' % 3",
  })
  void rejectsExtremeBinaryOperands(String sql) throws Exception {
    assertDecimalBoundFailure(sql);
  }

  /**
   * Rejects exact extreme operands in SUM and AVG, which accumulate with the same
   * BigDecimal arithmetic. The window forms and the unquoted approximate forms
   * are covered by rejectsExtremeApproximateLiterals: a character operand in a
   * window function fails the window's numeric input check, and an approximate
   * literal is rejected at the literal itself (#607).
   *
   * @param sql
   *          the aggregate projection
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT SUM('1e999999999') FROM optimized WHERE id = 1", "SELECT AVG('1e999999999') FROM optimized WHERE id = 1",
      "SELECT SUM('1e20000000') FROM optimized WHERE id = 1",
  })
  void rejectsExtremeAggregateOperands(String sql) throws Exception {
    assertDecimalBoundFailure(sql);
  }

  /**
   * Rejects extreme operands and rounding scales in the exact decimal functions.
   * Their pow, setScale, and remainder steps expand extreme exponents the same
   * way binary arithmetic does, and a rounding scale beyond int narrowing would
   * wrap into a small scale and silently change the result, so the bound is
   * checked on the unnarrowed scale argument (#362 review). The unquoted
   * approximate forms are rejected at the literal instead (#607), covered by
   * rejectsExtremeApproximateLiterals.
   *
   * @param sql
   *          the function projection
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT TRUNC(1, -999999999)", "SELECT ROUND(1.5, 999999999)", "SELECT MOD('1e20000000', 3)",
      "SELECT FLOOR('1e20000000')", "SELECT CEIL('1e999999999')", "SELECT ABS('1e999999999')",
      "SELECT ROUND(1.55, 4294967297)", "SELECT TRUNC(1.55, 4294967296)",
      "SELECT ROUND(1.55, CAST(4294967297 AS BIGINT))", "SELECT ROUND(1.55, '1e20000000')",
      "SELECT ROUND(1.55, 2147483648)",
  })
  void rejectsExtremeFunctionOperands(String sql) throws Exception {
    assertDecimalBoundFailure(sql);
  }

  /**
   * Rejects approximate numeric literals that overflow the approximate range
   * (#607): the 5.3 SR 23 Syntax Rule constrains the value of the literal to the
   * representable approximate range and NOTE 111 makes that overflow its only
   * syntax error, so it is classified 42000 at prepare time — independently of
   * rows — instead of leaking an infinity into arithmetic, a confusing parse
   * failure downstream, or a silent division by zero. Underflow is not a syntax
   * error (NOTE 111): the literal keeps the rounded zero value (5.3 GR 5) and
   * stays valid, covered by keepsNormalArithmeticAndStandaloneLiterals. Zero and
   * in-range literals stay valid approximate values.
   *
   * @param sql
   *          the projection with an overflowing approximate numeric literal
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT 1e999999999", "SELECT 1e400", "SELECT 1e999999999 + 1", "SELECT 1 + 1e999999999",
      "SELECT 1 - 1e999999999", "SELECT 1e999999999 * 2", "SELECT 1e999999999 / 2", "SELECT 1e999999999 % 2",
      "SELECT SUM(1e999999999) FROM optimized WHERE id = 1", "SELECT AVG(1e999999999) FROM optimized WHERE id = 1",
      "SELECT SUM(1e999999999) OVER () AS v FROM optimized WHERE id = 1",
      "SELECT AVG(1e999999999) OVER () AS v FROM optimized WHERE id = 1", "SELECT CEIL(1e999999999)",
      "SELECT ABS(1e999999999)", "SELECT MOD(1e20000000, 3)", "SELECT ROUND(1.55, 1e20000000)", "SELECT 1e2000 / 0",
      "SELECT MOD(1e999999999, 0)", "SELECT 1e999 + 1e-1000",
  })
  void rejectsExtremeApproximateLiterals(String sql) throws Exception {
    assertApproximateLiteralOutOfRange(sql);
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
   * Keeps normal decimal arithmetic exact and keeps in-range literals valid
   * values on their own, so the digit bound rejects operations rather than
   * values. An approximate numeric literal that overflows the approximate range
   * is the exception: prepare-time syntax validation rejects it with 42000
   * because its value cannot be represented (5.3 SR 23, NOTE 111, #607), covered
   * by rejectsExtremeApproximateLiterals. An underflowing literal is not an
   * error: it keeps the rounded zero value (5.3 GR 5) as a valid DOUBLE.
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
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(3));
        assertEquals(Double.valueOf(200000.0), result.getObject(3));
      }
      try (var result = statement.executeQuery("SELECT 3.5e0, 1e308, 1e-320, 0e2000, 1e-400, 1e-999999999")) {
        assertTrue(result.next());
        for (int column = 1; column <= 6; column++) {
          assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(column));
        }
        assertEquals(Double.valueOf(3.5), result.getObject(1));
        assertEquals(Double.valueOf(1e308), result.getObject(2));
        assertEquals(Double.valueOf(1e-320), result.getObject(3));
        assertEquals(Double.valueOf(0.0), result.getObject(4));
        assertEquals(Double.valueOf(0.0), result.getObject(5));
        assertEquals(Double.valueOf(0.0), result.getObject(6));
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
   * Keeps a signed zero approximate zero single-valued: an explicitly negated or
   * underflowed zero literal converts to Java positive zero, so grouping,
   * DISTINCT, and UNION do not split on the sign of a zero that compares equal —
   * Java's -0.0 would (#696 tracks signed zeros in grouping keys; #607 review).
   * The text rendering stays "0.0" as well.
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void normalizesSignedZeroApproximateLiterals() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT -0e0, -0e2000, -1e-400")) {
        assertTrue(result.next());
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertEquals(Double.valueOf(0.0), result.getObject(1));
        assertEquals(Double.valueOf(0.0), result.getObject(2));
        assertEquals(Double.valueOf(0.0), result.getObject(3));
        assertEquals("0.0", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT x, COUNT(*) FROM (VALUES (0e0),(-0e0)) v(x) GROUP BY x")) {
        assertTrue(result.next());
        assertEquals(Double.valueOf(0.0), result.getObject(1));
        assertEquals(Long.valueOf(2), result.getObject(2));
        assertFalse(result.next());
      }
      try (var result = statement.executeQuery("SELECT DISTINCT x FROM (VALUES (0e0),(-0e0)) v(x)")) {
        assertTrue(result.next());
        assertEquals(Double.valueOf(0.0), result.getObject(1));
        assertFalse(result.next());
      }
      try (var result = statement.executeQuery("SELECT 0e0 UNION SELECT -0e0")) {
        assertTrue(result.next());
        assertEquals(Double.valueOf(0.0), result.getObject(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Keeps zero operands working at any exponent: an approximate numeric zero is
   * an approximate zero value at any exponent (#607), and an exact zero whose
   * exponent exceeds the bound is replaced with plain zero so its exponent cannot
   * expand results (#362 review). In-bound zeros keep their scale, so normal zero
   * arithmetic is unchanged.
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void keepsZeroOperandsCheap() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT 0e2000 + 1, 0e-2000 + 1, 0e-20000000 + 1, 0e2000 * 2")) {
        assertTrue(result.next());
        assertEquals(Double.valueOf(1.0), result.getObject(1));
        assertEquals(Double.valueOf(1.0), result.getObject(2));
        assertEquals(Double.valueOf(1.0), result.getObject(3));
        assertEquals(Double.valueOf(0.0), result.getObject(4));
      }
      try (var result = statement.executeQuery("SELECT SUM(0e2000) FROM optimized WHERE id = 1")) {
        assertTrue(result.next());
        assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1));
        assertEquals(Double.valueOf(0.0), result.getObject(1));
      }
      try (var result = statement.executeQuery("SELECT CEIL(0e2000), FLOOR(0e2000), MOD(0e-2000, 3)")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("0"), result.getObject(1));
        assertEquals(new BigDecimal("0"), result.getObject(2));
        assertEquals(new BigDecimal("0.0"), result.getObject(3));
      }
      try (var result = statement.executeQuery("SELECT '0e2000' + 1")) {
        assertTrue(result.next());
        assertEquals(new BigDecimal("1"), result.getObject(1));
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
   * DOUBLE and BIGINT branches (#362 review). The extreme operands are exact
   * character literals because an approximate literal beyond the approximate
   * range is rejected at the literal before the zero-divisor rule applies (#607),
   * covered by rejectsExtremeApproximateLiterals.
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void keepsZeroDivisorNullForAnyOperandSize() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(
          "SELECT 1 / 0, '1e2000' / 0, '1e999999999' / 0, 1 % 0, MOD('1e2000', 0), MOD('1e999999999', 0)")) {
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
   * of the next operation (#362 review). The operands are exact character
   * literals because the approximate forms are rejected at the literal (#607).
   *
   * @throws Exception
   *           if opening a connection or execution fails
   */
  @Test
  void allowsIntermediateResultsBeyondBoundThenFailsAsNextOperand() throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT '1e999' + '1e-1000'")) {
        assertTrue(result.next());
        BigDecimal intermediate = (BigDecimal) result.getObject(1);
        long digits = Math.max((long) intermediate.precision() - intermediate.scale(), 0)
            + Math.max(intermediate.scale(), 0);
        assertTrue(digits > 1000, "intermediate result should exceed the 1000-digit bound, got " + digits);
      }
    }
    assertDecimalBoundFailure("SELECT '1e999' + '1e-1000' + 1");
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
   * Asserts the approximate-literal failure classification for one projection:
   * SQLState 42000 naming the overflowing approximate numeric literal, raised at
   * prepare time because the 5.3 SR 23 Syntax Rule makes the overflow a syntax
   * error independent of rows (#607).
   *
   * @param sql
   *          the projection that must fail with SQLState 42000
   * @throws Exception
   *           if opening a connection or execution fails
   */
  private void assertApproximateLiteralOutOfRange(String sql) throws Exception {
    try (var connection = DriverManager.getConnection(jdbcUrl); var statement = connection.createStatement()) {
      SQLException failure = assertThrows(SQLException.class, () -> {
        try (var result = statement.executeQuery(sql)) {
          while (result.next()) {
            result.getObject(1);
          }
        }
      }, sql);
      assertInstanceOf(SQLSyntaxErrorException.class, failure, sql);
      assertEquals("42000", failure.getSQLState(), sql);
      assertTrue(failure.getMessage().contains("approximate numeric literal out of range"), failure.getMessage());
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