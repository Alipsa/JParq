package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.Timestamp;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** JDBC regression tests for nested {fn ...} escapes (issue #344). */
class NestedFunctionEscapeTest {

  @TempDir
  Path directory;

  /**
   * Executes statement reproductions of the issue and pins their resolved values.
   */
  @Test
  void nestedFunctionEscapesExecute() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory.toAbsolutePath());
        var statement = connection.createStatement()) {
      try (var result = statement.executeQuery("SELECT {fn UCASE({fn LCASE('Ab')})}")) {
        assertTrue(result.next());
        assertEquals("AB", result.getString(1));
      }
      try (var result = statement.executeQuery("SELECT {fn UCASE({fn CONCAT({fn LCASE('ab')}, 'C')})}")) {
        assertTrue(result.next());
        assertEquals("ABC", result.getString(1));
      }
      try (
          var result = statement.executeQuery("SELECT {fn TIMESTAMPADD(SQL_TSI_DAY, 1, {ts '2024-01-01 00:00:00'})}")) {
        assertTrue(result.next());
        assertEquals(Timestamp.valueOf("2024-01-02 00:00:00"), result.getTimestamp(1));
      }
      try (var result = statement.executeQuery("SELECT {fn CONVERT({d '2024-02-29'}, VARCHAR)}")) {
        assertTrue(result.next());
        assertEquals("2024-02-29", result.getString(1));
      }
      try (
          var result = statement.executeQuery("SELECT {fn UCASE({fn CONVERT({ts '2024-02-29 10:00:00'}, VARCHAR)})}")) {
        assertTrue(result.next());
        assertEquals("2024-02-29 10:00:00.0", result.getString(1));
      }
    }
  }

  /**
   * The time-dependent issue reproduction still executes, comparing its own
   * timestamps inside the statement so the result holds across midnight.
   */
  @Test
  void nestedNowEscapeExecutesOneDayAhead() throws Exception {
    String sql = "SELECT {fn TIMESTAMPDIFF(SQL_TSI_DAY, {fn NOW()}, {fn TIMESTAMPADD(SQL_TSI_DAY, 1, {fn NOW()})})}";
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory.toAbsolutePath());
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals(1L, result.getLong(1));
    }
  }

  /** Nested escapes also resolve in prepared statements. */
  @Test
  void nestedFunctionEscapesExecuteInPreparedStatements() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory.toAbsolutePath());
        var statement = connection.prepareStatement("SELECT {fn UCASE({fn LCASE(?)})}")) {
      statement.setString(1, "Ab");
      try (var result = statement.executeQuery()) {
        assertTrue(result.next());
        assertEquals("AB", result.getString(1));
      }
    }
  }
}
