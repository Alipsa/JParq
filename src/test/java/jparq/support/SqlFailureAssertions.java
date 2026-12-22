package jparq.support;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Asserts the SQLState and message of queries that must fail. */
public final class SqlFailureAssertions {

  /** Prevents utility class instantiation. */
  private SqlFailureAssertions() {
  }

  /**
   * Runs a query against the database at the given URL and asserts that it fails
   * with the expected SQLState and a message containing the expected fragment,
   * wherever the failure surfaces between connect, prepare, execute and row
   * fetch; derived tables, for example, fail during prepare because they are
   * materialized at prepare time (#407). Connect and prepare run inside the
   * guarded block, so a connection failure surfaces as a SQLState mismatch rather
   * than as an error of its own, and only the PreparedStatement path is covered,
   * not Statement.executeQuery. A query that does not fail fails the assertion
   * with an AssertionFailedError.
   *
   * @param url
   *          the JDBC URL of the database to query
   * @param query
   *          the SQL to run
   * @param expectedState
   *          the expected SQLState
   * @param expectedMessagePart
   *          a fragment the failure message must contain
   */
  public static void assertQueryFailsWith(String url, String query, String expectedState, String expectedMessagePart) {
    SQLException failure = assertThrows(SQLException.class, () -> {
      try (Connection connection = DriverManager.getConnection(url);
          PreparedStatement statement = connection.prepareStatement(query);
          ResultSet results = statement.executeQuery()) {
        while (results.next()) {
          results.getString(1);
        }
      }
    });
    assertEquals(expectedState, failure.getSQLState(), "SQLState for: " + query);
    String message = String.valueOf(failure.getMessage());
    assertTrue(message.contains(expectedMessagePart), "Message for '" + query + "' was: " + message);
  }
}
