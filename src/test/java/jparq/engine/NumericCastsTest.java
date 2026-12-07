package jparq.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.math.BigInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import se.alipsa.jparq.engine.NumericCastTarget;
import se.alipsa.jparq.engine.NumericCasts;
import se.alipsa.jparq.engine.SqlExceptions;

/**
 * Verifies the shared numeric conversion helper's null contract and its exact
 * decimal arithmetic bounds.
 */
class NumericCastsTest {
  /**
   * Preserves null values through both numeric conversion entry points.
   *
   * @param target
   *          the requested numeric target
   */
  @ParameterizedTest
  @EnumSource(NumericCastTarget.class)
  void preservesNull(NumericCastTarget target) {
    assertNull(NumericCasts.convert(null, target, target.name()));
    assertNull(NumericCasts.toBigDecimal(null));
  }

  /**
   * Bounds exact decimal operands and rounding scales at the shared digit
   * maximum, classifying values beyond it as 22003 in both exponent directions
   * (#362). Operands come back bounded, zeros beyond the bound are replaced with
   * plain zero, and rounding scales are checked before any int narrowing, so a
   * wrapping scale argument cannot pass silently (#362 review).
   */
  @Test
  void boundsDecimalOperandsAndScales() {
    BigDecimal thousandDigits = new BigDecimal("9".repeat(NumericCasts.MAX_DECIMAL_DIGITS));
    assertEquals(thousandDigits, NumericCasts.toBoundedDecimal(thousandDigits));
    assertEquals(BigDecimal.ONE.movePointLeft(NumericCasts.MAX_DECIMAL_DIGITS),
        NumericCasts.toBoundedDecimal(BigDecimal.ONE.movePointLeft(NumericCasts.MAX_DECIMAL_DIGITS)));
    assertEquals("22003",
        SqlExceptions
            .findSqlStateFailure(assertThrows(IllegalArgumentException.class,
                () -> NumericCasts.toBoundedDecimal(new BigDecimal("9".repeat(NumericCasts.MAX_DECIMAL_DIGITS + 1)))))
            .getSQLState());
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.toBoundedDecimal(new BigDecimal(BigInteger.ONE, -999999999)))).getSQLState());
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.toBoundedDecimal(new BigDecimal(BigInteger.ONE, 999999999)))).getSQLState());
    assertEquals(BigDecimal.ZERO, NumericCasts.toBoundedDecimal(new BigDecimal(BigInteger.ZERO, -2000)));
    assertEquals(BigDecimal.ZERO, NumericCasts.toBoundedDecimal(new BigDecimal(BigInteger.ZERO, 999999999)));
    assertEquals(new BigDecimal("0.00"), NumericCasts.toBoundedDecimal(new BigDecimal("0.00")));
    NumericCasts.checkDecimalScale(null);
    NumericCasts.checkDecimalScale("2");
    NumericCasts.checkDecimalScale(2.5);
    NumericCasts.checkDecimalScale(NumericCasts.MAX_DECIMAL_DIGITS);
    NumericCasts.checkDecimalScale(-NumericCasts.MAX_DECIMAL_DIGITS);
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.checkDecimalScale(NumericCasts.MAX_DECIMAL_DIGITS + 1))).getSQLState());
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.checkDecimalScale(-NumericCasts.MAX_DECIMAL_DIGITS - 1))).getSQLState());
    assertEquals("22003",
        SqlExceptions
            .findSqlStateFailure(
                assertThrows(IllegalArgumentException.class, () -> NumericCasts.checkDecimalScale(4294967297L)))
            .getSQLState());
    assertEquals("22003",
        SqlExceptions
            .findSqlStateFailure(
                assertThrows(IllegalArgumentException.class, () -> NumericCasts.checkDecimalScale(2147483648L)))
            .getSQLState());
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.checkDecimalScale(new BigDecimal("1e20000000")))).getSQLState());
    assertEquals("22003",
        SqlExceptions
            .findSqlStateFailure(
                assertThrows(IllegalArgumentException.class, () -> NumericCasts.checkDecimalScale("4294967297")))
            .getSQLState());
  }
}
