package jparq.hf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.MathContext;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.sql.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Verifies that SUM and AVG carry the NaN and infinities of FLOAT and DOUBLE
 * operands through as IEEE results, the way binary double arithmetic does,
 * while finite operands keep their exact accumulation (#664 review). The
 * fixtures are written by PyArrow and contain NaN, +Infinity, and -Infinity
 * rows.
 *
 * <p>
 * The fixtures are {@code float_special} (ids 1..6, d = f = -0.0, 0.0, NaN,
 * +Inf, -Inf, 1.0) and {@code float_pages} (ids 1..2048, d = f = NaN when (id -
 * 1) is a multiple of five, otherwise id - 1).
 * </p>
 */
class NonFiniteAggregateTest {

  /**
   * Carries NaN and the infinities through SUM and AVG, in both the DOUBLE and
   * FLOAT columns, including infinities that cancel and NaN that dominates a
   * whole column.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void carriesNonFiniteOperands(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      assertAggregate(statement, "SELECT SUM(d) FROM float_special WHERE id = 3", Double.NaN);
      assertAggregate(statement, "SELECT AVG(f) FROM float_special WHERE id = 3", Double.NaN);
      assertAggregate(statement, "SELECT SUM(ACOS(2)) FROM float_special WHERE id = 1", Double.NaN);
      assertAggregate(statement, "SELECT SUM(d) FROM float_special WHERE id = 4", Double.POSITIVE_INFINITY);
      assertAggregate(statement, "SELECT SUM(f) FROM float_special WHERE id = 5", Double.NEGATIVE_INFINITY);
      assertAggregate(statement, "SELECT AVG(d) FROM float_special WHERE id = 4", Double.POSITIVE_INFINITY);
      assertAggregate(statement, "SELECT AVG(f) FROM float_special WHERE id IN (3, 4)", Double.NaN);
      assertAggregate(statement, "SELECT SUM(d) FROM float_special WHERE id IN (4, 5)", Double.NaN);
      assertAggregate(statement, "SELECT SUM(d) FROM float_special WHERE id <= 4", Double.NaN);
      assertAggregate(statement, "SELECT SUM(d) FROM float_special", Double.NaN);
    }
  }

  /**
   * Keeps finite sums and averages exact, including across many rows, and returns
   * NULL for empty inputs.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if fixture lookup or JDBC execution fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void keepsFiniteAndEmptyResultsUnchanged(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    try (var connection = openConnection(predicatePushdown, projectionPushdown);
        var statement = connection.createStatement()) {
      assertAggregate(statement, "SELECT SUM(d) FROM float_special WHERE id = 6", 1.0);
      assertAggregate(statement, "SELECT AVG(d) FROM float_special WHERE id = 6", 1.0);
      assertAggregate(statement, "SELECT SUM(f) FROM float_special WHERE id = 6", 1.0);
      assertAggregate(statement, "SELECT AVG(f) FROM float_special WHERE id IN (1, 2)", 0.0);
      // The finite rows of float_pages hold the exact integers 1..2047 without
      // the multiples of five; the average divides by the 1638 remaining rows.
      assertAggregate(statement, "SELECT SUM(d) FROM float_pages WHERE id % 5 != 1", 1676903.0);
      BigDecimal average = new BigDecimal(1676903).divide(new BigDecimal(1638), MathContext.DECIMAL64);
      assertAggregate(statement, "SELECT AVG(d) FROM float_pages WHERE id % 5 != 1", average.doubleValue());
      assertAggregate(statement, "SELECT SUM(d) FROM float_special WHERE id > 100", null);
      assertAggregate(statement, "SELECT AVG(d) FROM float_special WHERE id > 100", null);
    }
  }

  /**
   * Asserts one single-row aggregate result with its DOUBLE metadata.
   *
   * @param statement
   *          the JDBC statement
   * @param sql
   *          the aggregate query
   * @param expected
   *          the expected value, null for SQL NULL
   * @throws Exception
   *           if JDBC execution fails
   */
  private void assertAggregate(Statement statement, String sql, Double expected) throws Exception {
    try (var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), sql);
      assertEquals(Types.DOUBLE, result.getMetaData().getColumnType(1), sql);
      Object value = result.getObject(1);
      if (expected == null) {
        assertNull(value, sql);
        assertTrue(result.wasNull(), sql);
      } else if (Double.isNaN(expected)) {
        assertTrue(Double.isNaN((Double) value), sql + ": " + value);
      } else {
        assertEquals(expected, assertInstanceOf(Double.class, value, sql), sql);
      }
      assertFalse(result.next(), sql);
    }
  }

  /**
   * Opens a connection to the fixtures with the given pushdown settings.
   *
   * @param predicatePushdown
   *          whether predicate pushdown is enabled
   * @param projectionPushdown
   *          whether projection pushdown is enabled
   * @return a new JDBC connection
   * @throws Exception
   *           if fixture lookup or connection setup fails
   */
  private Connection openConnection(boolean predicatePushdown, boolean projectionPushdown) throws Exception {
    Path directory = Path.of(getClass().getResource("/hf/float_special.parquet").toURI()).getParent();
    return DriverManager.getConnection("jdbc:jparq:" + directory + "?predicatePushdown=" + predicatePushdown
        + "&projectionPushdown=" + projectionPushdown);
  }
}