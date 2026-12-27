package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies the DISTINCT ORDER BY select-list rule (#380). Per 7.13 SR 28 d) i),
 * a sort key that references a column outside the result table T is rewritten
 * against the select list, and any reference to the input table that remains
 * afterwards violates 7.13 SR 28 d) 9) B) II) when the query specification
 * declares DISTINCT (7.12 SR 5 and 6 make T's degree the select list
 * cardinality and turn its columns into grouping operands). Such keys must be
 * rejected with SQLState 42000 in plain, grouped, derived-table, CTE-body, and
 * set-operation-branch queries alike, while in-range ordinals, output-name
 * keys, expression matches against the select list, and expressions over result
 * columns remain allowed. Keys hiding input columns behind a window
 * specification, a correlated reference inside a nested query, or a set
 * function specification the select list does not expose are rejected as well
 * (7.13 SR 28 b); window keys and nested queries whose references denote only
 * result columns remain allowed. Ungrouped input columns in grouped queries
 * keep their existing 42803 diagnostics.
 */
class DistinctOrderByTest {

  private static Path mtcarsDirectory;

  /**
   * Locate the shared mtcars fixture directory once for every test.
   *
   * @throws Exception
   *           if the fixture is missing from the test classpath
   */
  @BeforeAll
  static void locateFixture() throws Exception {
    mtcarsDirectory = Path.of(DistinctOrderByTest.class.getResource("/mtcars.parquet").toURI()).getParent();
  }

  /**
   * Reject ORDER BY keys that reference input columns the select list does not
   * expose, in both pushdown modes.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query preparation fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsSortKeysOutsideTheSelectList(boolean pushdown) throws Exception {
    List<String> queries = List.of("SELECT DISTINCT cyl FROM mtcars ORDER BY gear",
        "SELECT DISTINCT cyl FROM mtcars GROUP BY cyl, gear ORDER BY gear",
        "SELECT DISTINCT cyl FROM mtcars ORDER BY carb", "SELECT DISTINCT cyl FROM mtcars ORDER BY cyl DESC, gear",
        "SELECT DISTINCT cyl, model FROM mtcars ORDER BY gear", "SELECT DISTINCT cyl FROM mtcars ORDER BY carb + 1",
        "SELECT DISTINCT cyl FROM mtcars ORDER BY UPPER(gear)", "SELECT DISTINCT cyl FROM mtcars ORDER BY mtcars.gear",
        "SELECT DISTINCT cyl FROM mtcars ORDER BY MTCARS.gear",
        // A qualified reference inside a larger key is an input reference, so
        // the key must match a select-list expression as a whole.
        "SELECT DISTINCT m.cyl FROM mtcars m ORDER BY m.cyl + 1",
        "SELECT DISTINCT cyl FROM mtcars ORDER BY gear FETCH FIRST 2 ROWS ONLY",
        "SELECT DISTINCT cyl FROM mtcars WHERE 1 = 0 ORDER BY gear");
    for (String sql : queries) {
      assertRejectedAtPreparation(pushdown, sql, "must appear in the select list of a DISTINCT query");
    }
  }

  /**
   * Keep wildcard projections exposing every input column, so ORDER BY keys over
   * those columns stay allowed under DISTINCT. A qualified wildcard exposes only
   * its own table's columns, and keys over other join inputs are rejected.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void allowsWildcardExpansionColumns(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      assertEquals(32, rowCount(connection, "SELECT DISTINCT * FROM mtcars ORDER BY gear"));
      assertEquals(32, rowCount(connection, "SELECT DISTINCT * FROM mtcars ORDER BY gear DESC"));
      assertEquals(32, rowCount(connection, "SELECT DISTINCT model, * FROM mtcars ORDER BY gear"));
      assertEquals(List.of("Hornet 4 Drive"), rows(connection, "SELECT DISTINCT * FROM mtcars ORDER BY gear", 1)
          .stream().map(row -> row.split(",")[0]).toList());
    }
    assertRejectedAtExecution(pushdown,
        "SELECT DISTINCT t.* FROM mtcars t JOIN mtcars u ON t.cyl = u.cyl ORDER BY u.cyl",
        "must appear in the select list of a DISTINCT query");
    try (Connection connection = connection(pushdown)) {
      assertFalse(rows(connection, "SELECT DISTINCT t.* FROM mtcars t JOIN mtcars u ON t.cyl = u.cyl ORDER BY t.cyl", 1)
          .isEmpty(), "the qualified wildcard must expose its own table's columns");
    }
  }

  /**
   * Report every offending key of one ORDER BY clause in a single diagnostic.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query preparation fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void reportsEveryOffendingKey(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT DISTINCT cyl FROM mtcars ORDER BY gear, carb",
        "ORDER BY keys 'gear', 'carb' must appear in the select list of a DISTINCT query");
    assertRejectedAtPreparation(pushdown, "SELECT DISTINCT cyl FROM mtcars ORDER BY carb, gear",
        "ORDER BY keys 'carb', 'gear' must appear in the select list of a DISTINCT query");
  }

  /**
   * Keep ordinals, output names, expression matches, and expressions over result
   * columns allowed under DISTINCT.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void allowsResultColumnsOrdinalsAliasesAndExpressionMatches(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      List<Integer> expected = List.of(4, 6, 8);
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY cyl"));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY 1"));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl AS c FROM mtcars ORDER BY c"));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl AS c FROM mtcars ORDER BY cyl"));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl AS c FROM mtcars ORDER BY c + 1"));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY cyl + 1"));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY \"cyl\""));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY mtcars.cyl"));
      assertEquals(expected, columns(connection, "SELECT DISTINCT cyl FROM mtcars GROUP BY cyl ORDER BY cyl"));
      assertEquals(List.of(5, 7, 9), columns(connection, "SELECT DISTINCT cyl + 1 AS e FROM mtcars ORDER BY cyl + 1"));
    }
  }

  /**
   * Keep expressions whose column references denote result columns allowed under
   * DISTINCT.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void allowsExpressionsOverResultColumns(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      List<String> models = rows(connection, "SELECT DISTINCT model FROM mtcars ORDER BY UPPER(model)", 3);
      assertEquals(List.of("AMC Javelin", "Cadillac Fleetwood", "Camaro Z28"), models);
    }
  }

  /**
   * Keep window-function sort keys whose references denote result columns allowed
   * under DISTINCT.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void allowsWindowOrderingKeys(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      assertEquals(List.of(4, 6, 8),
          columns(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER (ORDER BY cyl)"));
      // The partitioned key ties across partitions, so only the result set is
      // deterministic.
      assertEquals(3, rowCount(connection,
          "SELECT DISTINCT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER (PARTITION BY cyl ORDER BY cyl)"));
    }
  }

  /**
   * Reject sort keys that hide input columns behind a window specification, a
   * correlated reference inside a nested query, or a set function specification
   * the select list does not expose.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query preparation fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsSortKeysHidingInputColumns(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT DISTINCT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER (ORDER BY gear)",
        "must appear in the select list of a DISTINCT query");
    assertRejectedAtPreparation(pushdown,
        "SELECT DISTINCT cyl FROM mtcars ORDER BY ROW_NUMBER() OVER (ORDER BY gear DESC)",
        "must appear in the select list of a DISTINCT query");
    assertRejectedAtPreparation(pushdown,
        "SELECT DISTINCT cyl FROM mtcars ORDER BY (SELECT MAX(m2.mpg) FROM mtcars m2 WHERE m2.gear = mtcars.gear)",
        "must appear in the select list of a DISTINCT query");
    assertRejectedAtPreparation(pushdown,
        "SELECT DISTINCT cyl FROM mtcars ORDER BY (SELECT MAX(m2.mpg) FROM mtcars m2 WHERE m2.gear = mtcars.gear) DESC",
        "must appear in the select list of a DISTINCT query");
    assertRejectedAtPreparation(pushdown,
        "SELECT DISTINCT cyl FROM mtcars GROUP BY cyl, gear ORDER BY COUNT(*) DESC, cyl",
        "ORDER BY key 'COUNT(*)' must appear in the select list of a DISTINCT query");
  }

  /**
   * Keep nested queries and windowed aggregates whose references denote only
   * result columns, or that reference no input column, allowed under DISTINCT.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void allowsNestedQueryAndAggregateKeysOverResultColumns(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      // An uncorrelated nested query references no input column of the
      // enclosing query; its constant key leaves the row order arbitrary.
      assertEquals(3,
          rowCount(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY (SELECT MAX(m2.mpg) FROM mtcars m2)"));
      // The nested query's own unaliased table is referenced by its name, so
      // the reference belongs to the nested query, not the enclosing one.
      assertEquals(3,
          rowCount(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY (SELECT MAX(mtcars.mpg) FROM mtcars)"));
      // A windowed aggregate whose references denote result columns is a window
      // function over result columns.
      assertEquals(3, rowCount(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY SUM(cyl) OVER (ORDER BY cyl)"));
      // COUNT(*) OVER () references no column at all.
      assertEquals(3, rowCount(connection, "SELECT DISTINCT cyl FROM mtcars ORDER BY COUNT(*) OVER ()"));
      // A set function specification the select list exposes as a whole matches
      // a derived column.
      assertEquals(3, rowCount(connection, "SELECT DISTINCT cyl, COUNT(*) FROM mtcars GROUP BY cyl ORDER BY COUNT(*)"));
    }
  }

  /**
   * Reject grouped input columns that the select list does not expose, including
   * grouped aggregate queries where the 42803 rule does not fire.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query preparation fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsGroupedKeysOutsideTheSelectList(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT DISTINCT cyl, COUNT(*) FROM mtcars GROUP BY cyl, gear ORDER BY gear",
        "must appear in the select list of a DISTINCT query");
  }

  /**
   * Keep the existing 42803 diagnostics for ungrouped input columns in grouped
   * queries, with and without DISTINCT.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query preparation fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void keepsUngroupedOrderByDiagnostics(boolean pushdown) throws Exception {
    assertRejectedAtPreparationState(pushdown, "SELECT DISTINCT cyl, COUNT(*) FROM mtcars GROUP BY cyl ORDER BY gear",
        "42803", "Ungrouped input column in ORDER BY: gear");
    assertRejectedAtPreparationState(pushdown, "SELECT DISTINCT cyl, COUNT(*) FROM mtcars ORDER BY gear", "42803",
        "must appear in the GROUP BY clause");
    assertRejectedAtPreparationState(pushdown, "SELECT cyl, COUNT(*) FROM mtcars GROUP BY cyl ORDER BY gear", "42803",
        "Ungrouped input column in ORDER BY: gear");
    // The grouping diagnostic keeps priority over the aggregate sort-key rule:
    // an ungrouped query with an aggregate sort key reports 42803 first.
    assertRejectedAtPreparationState(pushdown, "SELECT DISTINCT cyl FROM mtcars ORDER BY COUNT(*)", "42803",
        "must appear in the GROUP BY clause");
  }

  /**
   * Keep unknown columns and invalid ordinals on their existing diagnostics
   * instead of the DISTINCT select-list message.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query preparation fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void keepsSchemaBindingDiagnostics(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT DISTINCT cyl FROM mtcars ORDER BY nonexistent",
        "Missing columns for table 'mtcars': nonexistent");
    assertRejectedAtPreparation(pushdown, "SELECT DISTINCT cyl FROM mtcars ORDER BY \"CYL\"",
        "Missing columns for table 'mtcars': \"CYL\"");
    assertRejectedAtPreparation(pushdown, "SELECT DISTINCT cyl FROM mtcars ORDER BY 2",
        "ORDER BY position is outside the select list: 2");
  }

  /**
   * Reject the same violation inside derived tables and CTE bodies, which are
   * prepared as nested queries.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query preparation fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsInsideDerivedTablesAndCteBodies(boolean pushdown) throws Exception {
    assertRejectedAtPreparation(pushdown, "SELECT * FROM (SELECT DISTINCT cyl FROM mtcars ORDER BY gear) x",
        "must appear in the select list of a DISTINCT query");
    assertRejectedAtPreparation(pushdown, "WITH c AS (SELECT DISTINCT cyl FROM mtcars ORDER BY gear) SELECT * FROM c",
        "must appear in the select list of a DISTINCT query");
  }

  /**
   * Reject the violation inside set-operation branches, which are prepared as
   * nested queries while the set operation executes.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void rejectsInsideSetOperationBranches(boolean pushdown) throws Exception {
    assertRejectedAtExecution(pushdown,
        "(SELECT DISTINCT cyl FROM mtcars ORDER BY gear) UNION ALL (SELECT cyl FROM mtcars)",
        "must appear in the select list of a DISTINCT query");
  }

  /**
   * Validate join ORDER BY keys against the joined schema when the join reader is
   * built, while qualified result-column keys stay allowed.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void validatesJoinOrderingKeysAtExecution(boolean pushdown) throws Exception {
    assertRejectedAtExecution(pushdown,
        "SELECT DISTINCT t.cyl, u.gear FROM mtcars t JOIN mtcars u ON t.cyl = u.cyl ORDER BY u.cyl",
        "must appear in the select list of a DISTINCT query");
    // A qualified reference inside a larger key is an input reference, so the
    // key must match a select-list expression as a whole.
    assertRejectedAtExecution(pushdown,
        "SELECT DISTINCT a.cyl FROM mtcars a JOIN mtcars b ON a.model = b.model ORDER BY a.cyl + 1",
        "must appear in the select list of a DISTINCT query");
    try (Connection connection = connection(pushdown)) {
      List<String> rows = rows(connection,
          "SELECT DISTINCT t.cyl, u.gear FROM mtcars t JOIN mtcars u ON t.cyl = u.cyl ORDER BY t.cyl", 2);
      assertFalse(rows.isEmpty(), "the qualified result-column key must stay allowed");
      assertEquals("4,4", rows.get(0));
      // The bare qualified key matches the select list as a whole.
      assertFalse(
          rows(connection, "SELECT DISTINCT a.cyl FROM mtcars a JOIN mtcars b ON a.model = b.model ORDER BY a.cyl", 1)
              .isEmpty(),
          "the bare qualified result-column key must stay allowed");
      // The qualified expression matches the select list as a whole.
      assertEquals(List.of("5", "7"), rows(connection,
          "SELECT DISTINCT a.cyl + 1 FROM mtcars a JOIN mtcars b ON a.model = b.model ORDER BY a.cyl + 1", 2));
    }
  }

  /**
   * Keep plain queries unrestricted: without DISTINCT, ORDER BY may reference any
   * input column.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void keepsPlainOrderByUnrestricted(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      assertEquals(32, rowCount(connection, "SELECT cyl FROM mtcars ORDER BY gear"));
      assertEquals(8, rowCount(connection, "SELECT cyl FROM mtcars GROUP BY cyl, gear ORDER BY gear"));
      assertEquals(8, rowCount(connection, "SELECT cyl, gear, COUNT(*) FROM mtcars GROUP BY cyl, gear ORDER BY gear"));
    }
  }

  /**
   * Keep the DISTINCT ON extension working when its ORDER BY key appears in the
   * select list.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void allowsDistinctOnKeysFromTheSelectList(boolean pushdown) throws Exception {
    try (Connection connection = connection(pushdown)) {
      assertEquals(8, rowCount(connection, "SELECT DISTINCT ON (cyl) cyl, gear FROM mtcars ORDER BY cyl"));
      assertEquals("4,4", rows(connection, "SELECT DISTINCT ON (cyl) cyl, gear FROM mtcars ORDER BY cyl", 1).get(0));
    }
  }

  /**
   * Assert that a statement is rejected while it is being prepared, before any
   * execution, with SQLState 42000 and the expected diagnostic fragment.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @param sql
   *          query to prepare
   * @param messageFragment
   *          diagnostic fragment that must be reported
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  private static void assertRejectedAtPreparation(boolean pushdown, String sql, String messageFragment)
      throws Exception {
    assertRejectedAtPreparationState(pushdown, sql, "42000", messageFragment);
  }

  /**
   * Assert that a statement is rejected while it is being prepared, before any
   * execution, with the expected SQLState and diagnostic fragment.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @param sql
   *          query to prepare
   * @param state
   *          expected SQLState
   * @param messageFragment
   *          diagnostic fragment that must be reported
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  private static void assertRejectedAtPreparationState(boolean pushdown, String sql, String state,
      String messageFragment) throws Exception {
    try (Connection connection = connection(pushdown)) {
      SQLException failure = assertThrowsSyntax(() -> connection.prepareStatement(sql));
      assertEquals(state, failure.getSQLState(), sql);
      assertTrue(rootMessage(failure).contains(messageFragment),
          "expected '" + messageFragment + "' in: " + rootMessage(failure));
    }
  }

  /**
   * Assert that a prepared statement fails during execution with SQLState 42000
   * and the expected diagnostic fragment.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @param sql
   *          query to prepare and execute
   * @param messageFragment
   *          diagnostic fragment that must be reported
   * @throws Exception
   *           if fixture setup or query execution fails
   */
  private static void assertRejectedAtExecution(boolean pushdown, String sql, String messageFragment) throws Exception {
    try (Connection connection = connection(pushdown); PreparedStatement statement = connection.prepareStatement(sql)) {
      SQLException failure = assertThrowsSyntax(statement::executeQuery);
      assertEquals("42000", failure.getSQLState(), sql);
      assertTrue(rootMessage(failure).contains(messageFragment),
          "expected '" + messageFragment + "' in: " + rootMessage(failure));
    }
  }

  /**
   * Assert that the supplied action raises a classified syntax failure.
   *
   * @param action
   *          JDBC action to attempt
   * @return the syntax failure for message and state inspection
   * @throws SQLException
   *           if the action does not fail with a syntax classification
   */
  private static SQLException assertThrowsSyntax(SqlExecution action) throws SQLException {
    return assertThrows(SQLSyntaxErrorException.class, action::run);
  }

  /**
   * Open a connection to the mtcars fixture with the requested pushdown settings.
   *
   * @param pushdown
   *          whether predicate and projection pushdown are enabled
   * @return an open connection to the fixture directory
   * @throws Exception
   *           if the connection cannot be opened
   */
  private static Connection connection(boolean pushdown) throws Exception {
    return DriverManager.getConnection(
        "jdbc:jparq:" + mtcarsDirectory + "?predicatePushdown=" + pushdown + "&projectionPushdown=" + pushdown);
  }

  /**
   * Read the first column of a query.
   *
   * @param connection
   *          open fixture connection
   * @param sql
   *          query to read
   * @return the column values in result order
   * @throws Exception
   *           if the query fails
   */
  private static List<Integer> columns(Connection connection, String sql) throws Exception {
    List<Integer> values = new ArrayList<>();
    try (PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet resultSet = statement.executeQuery()) {
      while (resultSet.next()) {
        values.add(resultSet.getInt(1));
      }
    }
    return values;
  }

  /**
   * Read up to the first {@code max} rows as comma-joined text.
   *
   * @param connection
   *          open fixture connection
   * @param sql
   *          query to read
   * @param max
   *          maximum number of rows to read
   * @return the row texts in result order
   * @throws Exception
   *           if the query fails
   */
  private static List<String> rows(Connection connection, String sql, int max) throws Exception {
    List<String> values = new ArrayList<>();
    try (PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet resultSet = statement.executeQuery()) {
      int columnCount = resultSet.getMetaData().getColumnCount();
      while (resultSet.next() && values.size() < max) {
        StringBuilder row = new StringBuilder();
        for (int column = 1; column <= columnCount; column++) {
          if (column > 1) {
            row.append(',');
          }
          row.append(resultSet.getString(column));
        }
        values.add(row.toString());
      }
    }
    return values;
  }

  /**
   * Count the rows returned by a query.
   *
   * @param connection
   *          open fixture connection
   * @param sql
   *          query to read
   * @return the row count
   * @throws Exception
   *           if the query fails
   */
  private static int rowCount(Connection connection, String sql) throws Exception {
    try (PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet resultSet = statement.executeQuery()) {
      int count = 0;
      while (resultSet.next()) {
        count++;
      }
      return count;
    }
  }

  /**
   * Unwraps the deepest cause message of a failure for fragment inspection.
   *
   * @param failure
   *          the failure to unwrap
   * @return the root cause message
   */
  private static String rootMessage(SQLException failure) {
    Throwable cause = failure;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause.getMessage();
  }

  /**
   * A JDBC action that may fail.
   */
  @FunctionalInterface
  private interface SqlExecution {
    /**
     * Run the JDBC action.
     *
     * @throws SQLException
     *           if the action fails
     */
    void run() throws SQLException;
  }
}