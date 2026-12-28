package jparq.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.util.List;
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
   * plain zero, an operand beyond the bound that fits once its trailing zeros are
   * stripped is compacted instead of rejected (#382 review), and rounding scales
   * are bounded, made finite, and converted in one parse, so a wrapping or
   * non-finite scale argument cannot pass silently; non-numeric arguments are
   * rejected as 42000 and fractional scales as 22023 instead of being coerced
   * (#362 review, #664).
   */
  @Test
  void boundsDecimalOperandsAndScales() {
    BigDecimal thousandDigits = new BigDecimal("9".repeat(NumericCasts.MAX_DECIMAL_DIGITS));
    assertEquals(thousandDigits, NumericCasts.toBoundedDecimal(thousandDigits));
    assertEquals(BigDecimal.ONE.movePointLeft(NumericCasts.MAX_DECIMAL_DIGITS),
        NumericCasts.toBoundedDecimal(BigDecimal.ONE.movePointLeft(NumericCasts.MAX_DECIMAL_DIGITS)));
    // Trailing zeros carry no exact digits, so the padded quotient of #382 is
    // compacted to its significant digits instead of being rejected; the
    // compacted scale is clamped at zero, so the value reads as 2000 rather
    // than 2E+3 (#382 review).
    assertEquals(new BigDecimal("2000"),
        NumericCasts.toBoundedDecimal(new BigDecimal("2000").setScale(NumericCasts.MAX_DECIMAL_DIGITS)));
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
    assertNull(NumericCasts.toBoundedScale(null));
    assertEquals(Integer.valueOf(2), NumericCasts.toBoundedScale("2"));
    assertEquals(Integer.valueOf(1), NumericCasts.toBoundedScale(" 1 "));
    assertEquals(Integer.valueOf(2), NumericCasts.toBoundedScale(2.0));
    assertEquals(Integer.valueOf(NumericCasts.MAX_DECIMAL_DIGITS),
        NumericCasts.toBoundedScale(NumericCasts.MAX_DECIMAL_DIGITS));
    assertEquals(Integer.valueOf(-NumericCasts.MAX_DECIMAL_DIGITS),
        NumericCasts.toBoundedScale(-NumericCasts.MAX_DECIMAL_DIGITS));
    for (Object beyond : List.of(NumericCasts.MAX_DECIMAL_DIGITS + 1, -NumericCasts.MAX_DECIMAL_DIGITS - 1, 4294967297L,
        2147483648L, new BigDecimal("1e20000000"), "4294967297", Double.NaN, Float.NaN, Double.POSITIVE_INFINITY,
        Double.NEGATIVE_INFINITY)) {
      assertEquals("22003",
          SqlExceptions
              .findSqlStateFailure(
                  assertThrows(IllegalArgumentException.class, () -> NumericCasts.toBoundedScale(beyond)))
              .getSQLState(),
          String.valueOf(beyond));
    }
    for (Object fractional : List.of(2.5, 2.7, 1.5f, new BigDecimal("2.7"), "2.5")) {
      var classified = SqlExceptions.findSqlStateFailure(
          assertThrows(IllegalArgumentException.class, () -> NumericCasts.toBoundedScale(fractional)));
      assertEquals("22023", classified.getSQLState(), String.valueOf(fractional));
      assertTrue(classified.getMessage().contains("whole number"), classified.getMessage());
    }
    for (Object[] nonNumeric : List.of(new Object[]{
        Boolean.TRUE, "BOOLEAN"
    }, new Object[]{
        Boolean.FALSE, "BOOLEAN"
    }, new Object[]{
        new byte[]{
            1
        }, "VARBINARY"
    }, new Object[]{
        LocalDate.of(2024, 1, 1), "DATE"
    }, new Object[]{
        List.of(1), "ARRAY"
    })) {
      var classified = SqlExceptions.findSqlStateFailure(assertThrows(IllegalArgumentException.class,
          () -> NumericCasts.toBoundedScale(nonNumeric[0]), (String) nonNumeric[1]));
      assertEquals("42000", classified.getSQLState(), (String) nonNumeric[1]);
      assertTrue(classified.getMessage().contains(nonNumeric[1] + " is not a numeric operand"),
          classified.getMessage());
    }
    assertEquals("22018",
        SqlExceptions
            .findSqlStateFailure(assertThrows(IllegalArgumentException.class, () -> NumericCasts.toBoundedScale("x")))
            .getSQLState());
  }

  /**
   * Shares the narrow integer range checks while keeping CAST truncation and
   * out-of-range diagnostics.
   */
  @Test
  void convertsNarrowIntegersThroughSharedRangeCheck() {
    assertEquals((byte) 127, NumericCasts.convert(new BigDecimal("127.9"), NumericCastTarget.TINYINT, "TINYINT"));
    assertEquals((byte) -128, NumericCasts.convert(new BigDecimal("-128.9"), NumericCastTarget.TINYINT, "TINYINT"));
    assertEquals((short) 32767,
        NumericCasts.convert(new BigDecimal("32767.9"), NumericCastTarget.SMALLINT, "SMALLINT"));
    assertEquals(2147483647, NumericCasts.convert("2147483647.9", NumericCastTarget.INTEGER, "INTEGER"));
    for (Object[] example : List.of(new Object[]{
        NumericCastTarget.TINYINT, "128"
    }, new Object[]{
        NumericCastTarget.TINYINT, "-129"
    }, new Object[]{
        NumericCastTarget.SMALLINT, "32768"
    }, new Object[]{
        NumericCastTarget.SMALLINT, "-32769"
    }, new Object[]{
        NumericCastTarget.INTEGER, "2147483648"
    }, new Object[]{
        NumericCastTarget.INTEGER, "-2147483649"
    })) {
      var target = (NumericCastTarget) example[0];
      var failure = assertThrows(IllegalArgumentException.class,
          () -> NumericCasts.convert(example[1], target, target.name()));
      assertTrue(failure.getMessage().contains("value out of range"), failure.getMessage());
      assertEquals("22003", SqlExceptions.findSqlStateFailure(failure).getSQLState());
    }
  }

  /**
   * Converts arithmetic operands under the numeric-operand rule: numbers of any
   * magnitude convert exactly, non-finite approximate values are 22003, numeric
   * text follows the CAST rules, and BOOLEAN and other non-numeric types are
   * rejected as 42000 instead of being coerced (#664, #362 review).
   */
  @Test
  void convertsNumericOperandsForArithmetic() {
    assertEquals(new BigDecimal("1.50"), NumericCasts.toNumericOperand(new BigDecimal("1.50")));
    assertEquals(new BigDecimal("1234567890123456789"),
        NumericCasts.toNumericOperand(new BigInteger("1234567890123456789")));
    assertEquals(BigDecimal.valueOf(7), NumericCasts.toNumericOperand((byte) 7));
    assertEquals(BigDecimal.valueOf(7), NumericCasts.toNumericOperand(7));
    assertEquals(BigDecimal.valueOf(1.5), NumericCasts.toNumericOperand(1.5));
    assertEquals(BigDecimal.valueOf(1.5), NumericCasts.toNumericOperand(1.5f));
    assertEquals(new BigDecimal("2"), NumericCasts.toNumericOperand(" 2 "));
    for (Object nonFinite : List.of(Double.NaN, Double.POSITIVE_INFINITY, Float.NaN)) {
      var classified = SqlExceptions.findSqlStateFailure(
          assertThrows(IllegalArgumentException.class, () -> NumericCasts.toNumericOperand(nonFinite)));
      assertEquals("22003", classified.getSQLState(), String.valueOf(nonFinite));
      assertTrue(classified.getMessage().contains("out of range"), classified.getMessage());
    }
    assertEquals("22018",
        SqlExceptions
            .findSqlStateFailure(assertThrows(IllegalArgumentException.class, () -> NumericCasts.toNumericOperand("x")))
            .getSQLState());
    for (Object[] nonNumeric : List.of(new Object[]{
        Boolean.TRUE, "BOOLEAN"
    }, new Object[]{
        new byte[]{
            1
        }, "VARBINARY"
    })) {
      var classified = SqlExceptions.findSqlStateFailure(
          assertThrows(IllegalArgumentException.class, () -> NumericCasts.toNumericOperand(nonNumeric[0])));
      assertEquals("42000", classified.getSQLState(), (String) nonNumeric[1]);
      assertTrue(classified.getMessage().contains(nonNumeric[1] + " is not a numeric operand"),
          classified.getMessage());
    }
  }
}
