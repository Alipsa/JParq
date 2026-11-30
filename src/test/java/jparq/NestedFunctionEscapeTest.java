package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.LocalDate;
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
        assertEquals("2024-01-02 00:00:00.0", String.valueOf(result.getObject(1)));
      }
    }
  }

  /**
   * The time-dependent issue reproduction executes and lands one day past the
   * current timestamp.
   */
  @Test
  void nestedNowEscapeExecutesOneDayAhead() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory.toAbsolutePath());
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT {fn TIMESTAMPADD(SQL_TSI_DAY, 1, {fn NOW()})}")) {
      assertTrue(result.next());
      String actual = String.valueOf(result.getObject(1));
      assertEquals(LocalDate.now().plusDays(1).toString(), actual.substring(0, 10));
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
