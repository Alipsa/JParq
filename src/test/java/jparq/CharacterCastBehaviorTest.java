package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies SQL character CAST padding and Boolean character representations.
 */
class CharacterCastBehaviorTest {

  /**
   * Pads every fixed-width spelling by SQL characters, including supplementary
   * characters.
   *
   * @param target
   *          fixed-width target name
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "CHAR", "CHARACTER", "NCHAR", "NATIONAL CHARACTER", "NATIONAL CHAR"
  })
  void fixedCharacterCastsPad(String target) throws Exception {
    assertCast("'a'", target + "(3)", "a  ");
    assertCast("''", target + "(3)", "   ");
    assertCast("'😀'", target + "(3)", "😀  ");
    assertCast("'😀abc'", target + "(3)", "😀ab");
    assertCast("1", target + "(3)", "1  ");
    assertCast("DATE '2024-01-02'", target + "(12)", "2024-01-02  ");
    assertCast("TRUE", target + "(6)", "TRUE  ");
    assertCast("FALSE", target + "(6)", "FALSE ");
    assertCast("TRUE", target + "(4)", "TRUE");
    assertCast("FALSE", target + "(5)", "FALSE");
    assertCast("'abc'", target + "(3)", "abc");
    assertCast("'abcd'", target + "(3)", "abc");
    assertCast("''", target, " ");
    assertCast("NULL", target + "(3)", null);
  }

  /**
   * Variable-width casts preserve short character text and use uppercase Boolean
   * text.
   *
   * @param target
   *          variable-width target name
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "VARCHAR", "CHARACTER VARYING", "NVARCHAR", "NATIONAL CHARACTER VARYING", "STRING"
  })
  void varyingCharacterCastsDoNotPad(String target) throws Exception {
    assertCast("'a'", target + "(6)", "a");
    assertCast("TRUE", target + "(6)", "TRUE");
    assertCast("FALSE", target + "(5)", "FALSE");
    assertCast("TRUE", target + "(4)", "TRUE");
    assertCast("TRUE", target, "TRUE");
    assertCast("FALSE", target, "FALSE");
    assertCast("CAST(NULL AS BOOLEAN)", target + "(2)", null);
  }

  /**
   * Unbounded text casts share the SQL Boolean spelling.
   *
   * @param target
   *          text target name
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "TEXT", "CLOB", "CHARACTER LARGE OBJECT", "NCLOB", "NATIONAL CHARACTER LARGE OBJECT"
  })
  void unboundedBooleanText(String target) throws Exception {
    assertCast("TRUE", target, "TRUE");
    assertCast("FALSE", target, "FALSE");
  }

  /**
   * Rejects Boolean truncation with the SQL invalid-character-cast
   * classification.
   *
   * @param target
   *          character target declaration
   * @throws Exception
   *           if connection creation fails
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "CHAR", "CHARACTER", "NCHAR", "NATIONAL CHARACTER", "NATIONAL CHAR", "CHAR(3)", "CHAR(4)", "VARCHAR(2)",
      "VARCHAR(4)", "NVARCHAR(4)", "CHARACTER VARYING(4)", "NATIONAL CHARACTER VARYING(4)", "STRING(4)"
  })
  void booleanTruncationIsRejected(String target) throws Exception {
    assertCastFailure("FALSE", target, "22018");
    if (!target.endsWith("(4)")) {
      assertCastFailure("TRUE", target, "22018");
    }
  }

  /**
   * Preserves default-width numeric rejection and exposes padding to SQL
   * operations.
   *
   * @throws Exception
   *           if querying fails
   */
  @Test
  void paddingParticipatesInSqlOperations() throws Exception {
    assertCastFailure("12345", "CHAR", "22001");
    try (var connection = DriverManager.getConnection(url());
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CHAR_LENGTH(CAST('a' AS CHAR(3))), "
            + "CAST(1 AS CHAR(3)) || '|', CHAR_LENGTH(CAST('😀' AS CHAR(3)))")) {
      assertTrue(result.next());
      assertEquals(3, result.getInt(1));
      assertEquals("1  |", result.getString(2));
      assertEquals(3, result.getInt(3));
      assertFalse(result.next());
    }
  }

  /**
   * Uses the same Boolean rules for bound parameters and preserves Boolean
   * UNKNOWN as NULL.
   *
   * @throws Exception
   *           if querying fails
   */
  @Test
  void preparedBooleanCasts() throws Exception {
    try (var connection = DriverManager.getConnection(url());
        var fixed = connection.prepareStatement("SELECT CAST(? AS CHAR(6))");
        var varying = connection.prepareStatement("SELECT CAST(? AS VARCHAR(4))")) {
      fixed.setBoolean(1, false);
      try (var result = fixed.executeQuery()) {
        assertTrue(result.next());
        assertEquals("FALSE ", result.getString(1));
      }
      varying.setBoolean(1, true);
      try (var result = varying.executeQuery()) {
        assertTrue(result.next());
        assertEquals("TRUE", result.getString(1));
      }
      varying.setBoolean(1, false);
      var failure = assertThrows(SQLException.class, () -> {
        try (var result = varying.executeQuery()) {
          while (result.next()) {
            result.getString(1);
          }
        }
      });
      assertEquals("22018", failure.getSQLState());
      varying.setNull(1, java.sql.Types.BOOLEAN);
      try (var result = varying.executeQuery()) {
        assertTrue(result.next());
        assertNull(result.getString(1));
        assertTrue(result.wasNull());
      }
    }
  }

  /**
   * Checks literal, derived-column, and literal projection over a physical input.
   *
   * @param operand
   *          SQL input expression
   * @param target
   *          target declaration
   * @param expected
   *          converted text, or null
   * @throws Exception
   *           if querying fails
   */
  private void assertCast(String operand, String target, String expected) throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      for (String sql : queries(operand, target)) {
        try (var result = statement.executeQuery(sql)) {
          assertTrue(result.next(), sql);
          assertEquals(expected, result.getString(1), sql);
          assertEquals(expected == null, result.wasNull(), sql);
          assertFalse(result.next(), sql);
        }
      }
    }
  }

  /**
   * Checks SQLState during execution or row retrieval.
   *
   * @param operand
   *          SQL input expression
   * @param target
   *          target declaration
   * @param state
   *          expected SQLState
   * @throws Exception
   *           if connection creation fails
   */
  private void assertCastFailure(String operand, String target, String state) throws Exception {
    try (var connection = DriverManager.getConnection(url()); var statement = connection.createStatement()) {
      for (String sql : queries(operand, target)) {
        var failure = assertThrows(SQLException.class, () -> {
          try (var result = statement.executeQuery(sql)) {
            while (result.next()) {
              result.getString(1);
            }
          }
        }, sql);
        assertEquals(state, failure.getSQLState(), sql);
      }
    }
  }

  /**
   * Builds equivalent queries over the supported execution paths.
   *
   * @param operand
   *          SQL input expression
   * @param target
   *          target declaration
   * @return equivalent queries
   */
  private List<String> queries(String operand, String target) {
    return List.of("SELECT CAST(" + operand + " AS " + target + ")",
        "SELECT CAST(x AS " + target + ") FROM (SELECT " + operand + " AS x) d",
        "SELECT CAST(x AS " + target + ") FROM (SELECT " + operand + " AS x FROM mtcars LIMIT 1) d");
  }

  /**
   * Locates the fixture database.
   *
   * @return JDBC URL for the fixture directory
   */
  private String url() {
    return "jdbc:jparq:" + Path.of("src/test/resources").toAbsolutePath();
  }
}
