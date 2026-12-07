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
   * (#362).
   */
  @Test
  void boundsDecimalOperandsAndScales() {
    NumericCasts.checkDecimalDigits(new BigDecimal("9".repeat(NumericCasts.MAX_DECIMAL_DIGITS)));
    NumericCasts.checkDecimalDigits(BigDecimal.ONE.movePointLeft(NumericCasts.MAX_DECIMAL_DIGITS));
    assertEquals("22003",
        SqlExceptions
            .findSqlStateFailure(assertThrows(IllegalArgumentException.class,
                () -> NumericCasts.checkDecimalDigits(new BigDecimal("9".repeat(NumericCasts.MAX_DECIMAL_DIGITS + 1)))))
            .getSQLState());
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.checkDecimalDigits(new BigDecimal(BigInteger.ONE, -999999999)))).getSQLState());
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.checkDecimalDigits(new BigDecimal(BigInteger.ONE, 999999999)))).getSQLState());
    NumericCasts.checkDecimalScale(NumericCasts.MAX_DECIMAL_DIGITS);
    NumericCasts.checkDecimalScale(-NumericCasts.MAX_DECIMAL_DIGITS);
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.checkDecimalScale(NumericCasts.MAX_DECIMAL_DIGITS + 1))).getSQLState());
    assertEquals("22003", SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
        () -> NumericCasts.checkDecimalScale(-NumericCasts.MAX_DECIMAL_DIGITS - 1))).getSQLState());
  }
}
