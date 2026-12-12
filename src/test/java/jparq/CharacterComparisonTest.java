package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.engine.PadSpaceCollation;
import se.alipsa.jparq.engine.RelationalKeys;
import se.alipsa.jparq.engine.SqlComparisons;

/**
 * Verifies PAD SPACE equality across SQL operations and physical Parquet
 * columns.
 */
class CharacterComparisonTest {
  @TempDir
  Path directory;

  /**
   * Writes actual nullable Parquet Boolean and character columns.
   *
   * @throws Exception
   *           if fixture creation fails
   */
  @BeforeEach
  void createFixture() throws Exception {
    var schema = SchemaBuilder.record("characters").fields().requiredInt("id").optionalBoolean("flag")
        .optionalString("txt").endRecord();
    var file = new org.apache.hadoop.fs.Path(directory.resolve("characters.parquet").toUri());
    List<Boolean> flags = Arrays.asList(true, false, null, true);
    List<String> texts = Arrays.asList("a", "a  ", "b", null);
    try (var writer = AvroParquetWriter
        .<GenericRecord>builder(HadoopOutputFile.fromPath(file, new Configuration(false))).withSchema(schema).build()) {
      for (int index = 0; index < flags.size(); index++) {
        var row = new GenericData.Record(schema);
        row.put("id", index);
        row.put("flag", flags.get(index));
        row.put("txt", texts.get(index));
        writer.write(row);
      }
    }
  }

  /**
   * Uses padded comparison for predicates, IN, joins, and NULLIF, while LIKE
   * retains spaces.
   *
   * @param pushdown
   *          whether Parquet pushdown is enabled
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void paddedPredicatesAndJoins(boolean pushdown) throws Exception {
    try (var connection = DriverManager.getConnection(url(Path.of("src/test/resources"), pushdown));
        var statement = connection.createStatement()) {
      assertCount(statement, "SELECT COUNT(*) FROM mtcars WHERE CAST(cyl AS CHAR(3)) = '6'", 7);
      assertCount(statement, "SELECT COUNT(*) FROM mtcars WHERE CAST(cyl AS CHAR(3)) IN ('6','8')", 21);
      assertCount(statement, "SELECT COUNT(*) FROM mtcars WHERE CAST(model AS CHAR(30)) = 'Mazda RX4'", 1);
      assertCount(statement,
          "SELECT COUNT(*) FROM mtcars a JOIN mtcars b " + "ON CAST(a.cyl AS CHAR(3)) = CAST(b.cyl AS VARCHAR(3))",
          366);
      for (String expression : List.of("CAST('abc' AS CHAR(5)) = CAST('abc' AS CHAR(3))", "CAST('a' AS CHAR(3)) = 'a'",
          "NOT (CAST('a' AS CHAR(3)) <> 'a')", "CAST('a' AS CHAR(3)) <= 'a'", "CAST('a' AS CHAR(3)) >= 'a'",
          "CAST('a' AS CHAR(3)) BETWEEN 'a' AND 'a'", "CAST('a' AS CHAR(3)) IS NOT DISTINCT FROM 'a'",
          "NULLIF(CAST('a' AS CHAR(3)), 'a') IS NULL", "CAST('ab' AS CHAR(4)) NOT LIKE 'ab'")) {
        try (var result = statement.executeQuery("SELECT " + expression)) {
          assertTrue(result.next(), expression);
          assertTrue(result.getBoolean(1), expression);
          assertFalse(result.wasNull(), expression);
        }
      }
    }
  }

  /**
   * Uses the same equality for duplicate elimination, grouping, and window
   * partitions.
   *
   * @param pushdown
   *          whether Parquet pushdown is enabled
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void paddedRelationalKeys(boolean pushdown) throws Exception {
    String pair = "SELECT CAST('a' AS CHAR(3)) AS x UNION ALL SELECT CAST('a' AS VARCHAR(3)) AS x";
    try (var connection = DriverManager.getConnection(url(Path.of("src/test/resources"), pushdown));
        var statement = connection.createStatement()) {
      assertCount(statement, "SELECT COUNT(*) FROM (SELECT CAST('a' AS CHAR(3)) x UNION SELECT 'a') t", 1);
      assertCount(statement, "SELECT COUNT(*) FROM (SELECT DISTINCT x FROM (" + pair + ") p) t", 1);
      assertCount(statement, "SELECT COUNT(*) FROM (SELECT x FROM (" + pair + ") p GROUP BY x) t", 1);
      assertCount(statement, "SELECT COUNT(DISTINCT x) FROM (SELECT CAST(model AS CHAR(40)) AS x "
          + "FROM mtcars UNION ALL SELECT model AS x FROM mtcars) t", 32);
      for (String operation : List.of("INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL")) {
        assertCount(statement, "SELECT COUNT(*) FROM (SELECT CAST('a' AS CHAR(3)) x " + operation + " SELECT 'a') t",
            operation.startsWith("INTERSECT") ? 1 : 0);
      }
      try (var result = statement.executeQuery(
          "SELECT x, COUNT(*) OVER (PARTITION BY x), " + "DENSE_RANK() OVER (ORDER BY x) FROM (" + pair + ") t")) {
        assertTrue(result.next());
        assertEquals("a  ", result.getString(1));
        assertEquals(2, result.getInt(2));
        assertEquals(1, result.getInt(3));
        assertTrue(result.next());
        assertEquals("a", result.getString(1));
        assertEquals(2, result.getInt(2));
        assertEquals(1, result.getInt(3));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Compares stored text consistently with or without pushdown and casts stored
   * Booleans.
   *
   * @param pushdown
   *          whether Parquet pushdown is enabled
   * @throws Exception
   *           if querying fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void physicalCharacterAndBooleanColumns(boolean pushdown) throws Exception {
    try (var connection = DriverManager.getConnection(url(directory, pushdown));
        var statement = connection.createStatement()) {
      for (String predicate : List.of("txt = 'a'", "txt = 'a   '", "txt IN ('a ')", "txt BETWEEN 'a' AND 'a '",
          "NOT (txt <> 'a')", "txt <= 'a'", "'a ' >= txt")) {
        assertCount(statement, "SELECT COUNT(*) FROM characters WHERE " + predicate, 2);
      }
      assertCount(statement, "SELECT COUNT(*) FROM characters WHERE txt <> 'a'", 1);
      assertCount(statement, "SELECT COUNT(*) FROM characters WHERE txt > 'a'", 1);
      assertCount(statement, "SELECT COUNT(*) FROM characters WHERE txt < 'b'", 2);
      assertCount(statement, "SELECT COUNT(*) FROM characters WHERE txt LIKE 'a'", 1);
      assertCount(statement, "SELECT COUNT(*) FROM characters a JOIN characters b USING(txt)", 5);
      try (var result = statement
          .executeQuery("SELECT CAST(flag AS CHAR(6)), CAST(flag AS VARCHAR(5)) " + "FROM characters ORDER BY id")) {
        for (String expected : Arrays.asList("TRUE", "FALSE", null, "TRUE")) {
          assertTrue(result.next());
          assertEquals(expected == null ? null : expected + " ".repeat(6 - expected.length()), result.getString(1));
          assertEquals(expected, result.getString(2));
        }
        assertFalse(result.next());
      }
      var failure = assertThrows(java.sql.SQLException.class, () -> {
        try (var result = statement.executeQuery("SELECT CAST(flag AS VARCHAR(4)) FROM characters WHERE id = 1")) {
          while (result.next()) {
            result.getString(1);
          }
        }
      });
      assertEquals("22018", failure.getSQLState());
    }
  }

  /**
   * Keeps JDBC Boolean rendering stable for scalars and arrays while explicit
   * casts use SQL spelling.
   *
   * @throws Exception
   *           if querying fails
   */
  @Test
  void booleanJdbcRenderingIsUnchanged() throws Exception {
    try (var connection = DriverManager.getConnection(url(directory, true));
        var statement = connection.createStatement();
        var result = statement.executeQuery(
            "SELECT TRUE, ARRAY[TRUE,FALSE], CAST(TRUE AS VARCHAR), " + "CAST(FALSE AS CLOB), CAST(TRUE AS CHAR(6))")) {
      assertTrue(result.next());
      assertEquals("true", result.getString(1));
      assertEquals("[true, false]", result.getString(2));
      assertEquals("TRUE", result.getString(3));
      assertEquals("FALSE", result.getString(4));
      assertEquals("TRUE  ", result.getString(5));
    }
  }

  /**
   * Orders set-operation results using virtual spaces, including control
   * characters below U+0020.
   *
   * @throws Exception
   *           if querying fails
   */
  @Test
  void setOrderingUsesPadSpace() throws Exception {
    try (var connection = DriverManager.getConnection(url(directory, true));
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT 'a' AS x UNION ALL SELECT 'a\u0001' AS x ORDER BY x")) {
      assertTrue(result.next());
      assertEquals("a\u0001", result.getString(1));
      assertTrue(result.next());
      assertEquals("a", result.getString(1));
      assertFalse(result.next());
    }
  }

  /**
   * Tests U+0020-only equality keys, nested keys, and virtual-space ordering of
   * control characters.
   */
  @Test
  void comparisonAndKeysAgree() {
    for (String text : List.of("", "a", "😀", "a\t", "a\u00a0")) {
      assertEquals(0, SqlComparisons.typedCompare(text, text + "  "));
      Object first = RelationalKeys.value(List.of(text));
      Object second = RelationalKeys.value(List.of(text + "  "));
      assertEquals(first, second);
      assertEquals(first.hashCode(), second.hashCode());
    }
    assertNotEquals(RelationalKeys.value("a"), RelationalKeys.value("a\t"));
    assertNotEquals(RelationalKeys.value("a"), RelationalKeys.value("a\u00a0"));
    assertTrue(PadSpaceCollation.compare("a", "a\u0001") > 0);
    assertTrue(PadSpaceCollation.compare("a\u0001", "a") < 0);
    assertSame("abc", PadSpaceCollation.key("abc"));
  }

  /**
   * Uses SQL equality to terminate recursive UNION while preserving UNION ALL
   * duplicates.
   *
   * @throws Exception
   *           if querying fails
   */
  @Test
  void recursiveUnionUsesPadSpace() throws Exception {
    try (var connection = DriverManager.getConnection(url(directory, true));
        var statement = connection.createStatement()) {
      for (String body : List.of(
          "SELECT CAST('a' AS VARCHAR(10)) UNION SELECT CAST(s || ' ' AS VARCHAR(10)) FROM t WHERE CHAR_LENGTH(s) < 5",
          "SELECT CAST('a' AS CHAR(3)) UNION SELECT 'a' FROM t",
          "SELECT s FROM (VALUES (CAST('a' AS VARCHAR(10))), ('a  ')) v(s) UNION SELECT s FROM t",
          "SELECT CAST(NULL AS VARCHAR(10)) UNION SELECT s FROM t")) {
        assertCount(statement, "WITH RECURSIVE t(s) AS (" + body + ") SELECT COUNT(*) FROM t", 1);
      }
      assertCount(statement, "WITH RECURSIVE t(s) AS (SELECT CAST('a' AS VARCHAR(10)) UNION ALL "
          + "SELECT CAST(s || ' ' AS VARCHAR(10)) FROM t WHERE CHAR_LENGTH(s) < 5) SELECT COUNT(*) FROM t", 5);
      try (var result = statement.executeQuery(
          "WITH RECURSIVE t(s) AS " + "(SELECT CAST('a' AS CHAR(3)) UNION SELECT 'a' FROM t) SELECT s FROM t")) {
        assertTrue(result.next());
        assertEquals("a  ", result.getString(1));
        assertFalse(result.next());
      }
    }
  }

  /**
   * Checks a single aggregate result.
   *
   * @param statement
   *          query statement
   * @param sql
   *          SQL to run
   * @param expected
   *          expected count
   * @throws Exception
   *           if querying fails
   */
  private void assertCount(Statement statement, String sql, int expected) throws Exception {
    try (var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), sql);
      assertEquals(expected, result.getInt(1), sql);
      assertFalse(result.next(), sql);
    }
  }

  /**
   * Builds a JDBC URL with an explicit pushdown setting.
   *
   * @param path
   *          fixture database directory
   * @param pushdown
   *          whether pushdown is enabled
   * @return JDBC URL
   */
  private String url(Path path, boolean pushdown) {
    return "jdbc:jparq:" + path.toAbsolutePath() + "?predicatePushdown=" + pushdown;
  }
}
