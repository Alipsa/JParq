package jparq.parser;

import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * Verifies that preparing deeply nested function calls stays linear in the
 * nesting depth. The Manticore expression adapter re-walks a function's
 * positional and named argument lists, so the expression normalizer normalizes
 * each argument list directly instead of delegating to the adapter, which would
 * normalize every nested argument twice per nesting level and double the
 * prepare time at each level.
 */
class DeepFunctionNestingTest {

  /**
   * Opens the shared Parquet fixtures.
   *
   * @return a JDBC connection
   * @throws SQLException
   *           if connection setup fails
   */
  private Connection connect() throws SQLException {
    return DriverManager.getConnection("jdbc:jparq:" + Path.of("src/test/resources").toAbsolutePath());
  }

  /**
   * Prepares the query on the timeout thread within the budget.
   *
   * @param sql
   *          query to prepare
   * @throws SQLException
   *           if preparation fails or exceeds the budget
   */
  private void prepareWithinTimeout(String sql) throws SQLException {
    assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
      try (Connection connection = connect()) {
        connection.prepareStatement(sql).close();
      }
    });
  }

  /**
   * Prepares thirty levels of nested positional arguments without the prepare
   * time doubling per nesting level.
   *
   * @throws SQLException
   *           if preparation fails
   */
  @Test
  void preparesDeeplyNestedPositionalArgumentsInLinearTime() throws SQLException {
    prepareWithinTimeout("SELECT " + "SQRT(".repeat(30) + "carb" + ")".repeat(30) + " FROM mtcars");
  }

  /**
   * Prepares thirty levels of nested named SUBSTRING arguments without the
   * prepare time doubling per nesting level; the named-argument form is the shape
   * the Manticore adapter's named-argument walk made exponential.
   *
   * @throws SQLException
   *           if preparation fails
   */
  @Test
  void preparesDeeplyNestedNamedArgumentsInLinearTime() throws SQLException {
    prepareWithinTimeout("SELECT " + "SUBSTRING(".repeat(30) + "carb" + " FROM 1)".repeat(30) + " FROM mtcars");
  }
}