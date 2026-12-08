package se.alipsa.jparq.engine.window;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import se.alipsa.jparq.engine.NumericCasts;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.helper.TemporalInterval;

final class AvgComputationState {

  private BigDecimal sum = BigDecimal.ZERO;
  private long count;

  void add(Object value) {
    if (value == null) {
      return;
    }
    if (value instanceof TemporalInterval) {
      throw SqlExceptions.unsupportedFeature("AVG window functions over INTERVAL values are not supported");
    }
    // Bound each input so the accumulation stays cheap (#362); the running
    // sum only grows by bounded operands.
    sum = sum.add(NumericCasts.toBoundedDecimal(toBigDecimal(value)));
    count++;
  }

  Object result() {
    if (count == 0L) {
      return null;
    }
    return sum.divide(BigDecimal.valueOf(count), MathContext.DECIMAL64).doubleValue();
  }

  private BigDecimal toBigDecimal(Object value) {
    if (value instanceof BigDecimal bd) {
      return bd;
    }
    if (value instanceof BigInteger bi) {
      return new BigDecimal(bi);
    }
    if (value instanceof Number number) {
      if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
        return BigDecimal.valueOf(number.longValue());
      }
      return BigDecimal.valueOf(number.doubleValue());
    }
    throw new IllegalArgumentException(
        "AVG window functions require numeric inputs but received " + value.getClass().getName());
  }
}
