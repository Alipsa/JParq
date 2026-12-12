package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies that numeric SQL comparisons preserve and reject interval operands.
 */
class NumericIntervalComparisonTest {

  /**
   * Single-field intervals cannot be implicitly parsed as numeric column values,
   * including predicates and joins with either operand order.
   *
   * @param sql
   *          query comparing a numeric column with an interval
   * @throws Exception
   *           if connection creation fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT COUNT(*) FROM mtcars WHERE cyl = INTERVAL '6' DAY",
      "SELECT COUNT(*) FROM mtcars WHERE cyl < INTERVAL '6' DAY",
      "SELECT COUNT(*) FROM mtcars WHERE mpg = INTERVAL '21' SECOND",
      "SELECT COUNT(*) FROM mtcars WHERE cyl IN (INTERVAL '6' DAY)",
      "SELECT COUNT(*) FROM mtcars WHERE cyl BETWEEN INTERVAL '4' DAY AND INTERVAL '6' DAY",
      "SELECT COUNT(*) FROM mtcars a JOIN mtcars b ON a.cyl = INTERVAL '6' DAY",
      "SELECT COUNT(*) FROM mtcars WHERE INTERVAL '6' DAY = cyl",
      "SELECT COUNT(*) FROM mtcars WHERE INTERVAL '21' SECOND = mpg",
      "SELECT COUNT(*) FROM mtcars WHERE cyl NOT IN (INTERVAL '6' DAY)",
      "SELECT COUNT(*) FROM mtcars WHERE cyl NOT BETWEEN INTERVAL '4' DAY AND INTERVAL '6' DAY"
  })
  void rejectsNumericIntervalComparisons(String sql) throws Exception {
    String database = "jdbc:jparq:" + Path.of("src/test/resources").toAbsolutePath();
    for (boolean pushdown : List.of(true, false)) {
      try (var connection = DriverManager.getConnection(database + "?predicatePushdown=" + pushdown);
          var statement = connection.createStatement()) {
        SQLException failure = assertThrows(SQLException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            while (result.next()) {
              result.getObject(1);
            }
          }
        }, sql + "; predicatePushdown=" + pushdown);
        assertEquals("42000", failure.getSQLState(), sql + "; predicatePushdown=" + pushdown);
      }
    }
  }
}
