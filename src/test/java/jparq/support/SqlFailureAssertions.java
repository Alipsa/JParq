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
   * fetch; derived tables, for example, fail during prepare.
   *
   * @param url
   *          the JDBC URL of the database to query
   * @param query
   *          the SQL to run
   * @param expectedState
   *          the expected SQLState
   * @param expectedMessagePart
   *          a fragment the failure message must contain
   * @throws SQLException
   *           if connecting fails, or the query does not fail as expected
   */
  public static void assertQueryFailsWith(String url, String query, String expectedState, String expectedMessagePart)
      throws SQLException {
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
    assertTrue(failure.getMessage().contains(expectedMessagePart),
        "Message for '" + query + "' was: " + failure.getMessage());
  }
}