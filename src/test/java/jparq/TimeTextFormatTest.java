package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Time;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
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
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Verifies that TIME values render as valid SQL TIME text: explicit casts carry
 * the fractional-second precision of the source declaration while getString and
 * native-precision values use the shortest valid literal form (
 * <a href="https://github.com/Alipsa/JParq/issues/374">issue 374</a>).
 */
class TimeTextFormatTest {
  @TempDir
  Path directory;

  /**
   * Writes both TIME logical types with zero, 250 and 500 millisecond fractions;
   * the microsecond column stores an extra 999 microseconds that the JDBC time
   * value model truncates to whole milliseconds.
   *
   * @throws Exception
   *           if a fixture cannot be written
   */
  @BeforeEach
  void createFixture() throws Exception {
    Schema clocks = SchemaBuilder.record("clocks").fields().requiredInt("id").name("t")
        .type(LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT))).noDefault().name("u")
        .type(LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().endRecord();
    write(clocks, List.of(List.of(1, 36_000_000, 36_000_000_999L), List.of(2, 36_000_500, 36_000_500_999L),
        List.of(3, 36_000_250, 36_000_250_999L)));
  }

  /**
   * Explicit casts render the issue 374 acceptance cases: an unknown source
   * precision keeps the shortest valid literal form while a declared precision
   * prints exactly that many fraction digits, zero included.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void literalCastsCarryDeclaredPrecision(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT CAST(TIME '12:00:00.5' AS VARCHAR)," + " CAST(CAST(TIME '12:00:00.5' AS TIME(3)) AS VARCHAR),"
        + " CAST(CAST(TIME '12:00:00.5' AS TIME(6)) AS VARCHAR),"
        + " CAST(CAST(TIME '12:00:00.5' AS TIME(0)) AS VARCHAR)," + " CAST(TIME '12:00:00' AS VARCHAR),"
        + " CAST(CAST(TIME '12:00:00' AS TIME(3)) AS VARCHAR)";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertEquals("12:00:00.5", result.getString(1));
      assertEquals("12:00:00.500", result.getString(2));
      assertEquals("12:00:00.500000", result.getString(3));
      assertEquals("12:00:00", result.getString(4));
      assertEquals("12:00:00", result.getString(5));
      assertEquals("12:00:00.000", result.getString(6));
      assertFalse(result.next());
    }
  }

  /**
   * getString on projected TIME literals keeps the stored fraction and omits a
   * zero fraction instead of padding it.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void getStringKeepsLiteralFractions(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT TIME '12:00:00.5', TIME '12:00:00.123', TIME '10:15:00'")) {
      assertTrue(result.next());
      assertEquals("12:00:00.5", result.getString(1));
      assertEquals("12:00:00.123", result.getString(2));
      assertEquals("10:15:00", result.getString(3));
      assertInstanceOf(Time.class, result.getObject(1));
      assertFalse(result.wasNull());
      assertFalse(result.next());
    }
  }

  /**
   * Fixed character targets pad the rendered TIME text to the declared length.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void charTargetsPadTimeText(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT CAST(TIME '12:00:00.5' AS CHAR(20)), CAST(t AS CHAR(20)) FROM clocks WHERE id = 2")) {
      assertTrue(result.next());
      assertEquals("12:00:00.5" + " ".repeat(10), result.getString(1));
      assertEquals("10:00:00.500" + " ".repeat(8), result.getString(2));
      assertFalse(result.next());
    }
  }

  /**
   * Stored TIME columns cast with their storage precision while getString keeps
   * the shortest form; re-casting a column to another precision follows the new
   * declaration.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if a query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void storedColumnsCarryStoragePrecision(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT CAST(t AS VARCHAR), CAST(u AS VARCHAR), CAST(CAST(t AS TIME(6)) AS VARCHAR), t, u"
        + " FROM clocks ORDER BY id";
    String[][] expected = {
        {
            "10:00:00.000", "10:00:00.000000", "10:00:00.000000", "10:00:00", "10:00:00"
        }, {
            "10:00:00.500", "10:00:00.500000", "10:00:00.500000", "10:00:00.5", "10:00:00.5"
        }, {
            "10:00:00.250", "10:00:00.250000", "10:00:00.250000", "10:00:00.25", "10:00:00.25"
        }
    };
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      for (String[] texts : expected) {
        assertTrue(result.next());
        for (int column = 0; column < texts.length; column++) {
          assertEquals(texts[column], result.getString(column + 1));
        }
      }
      assertFalse(result.next());
    }
  }

  /**
   * TIMESTAMP text rendering is untouched by the TIME fraction fix.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void timestampTextStaysUnchanged() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CAST(TIMESTAMP '2024-01-01 12:00:00.5' AS VARCHAR),"
            + " CAST(CAST(TIMESTAMP '2024-01-01 12:00:00' AS TIMESTAMP(3)) AS VARCHAR)")) {
      assertTrue(result.next());
      assertEquals("2024-01-01 12:00:00.5", result.getString(1));
      assertEquals("2024-01-01 12:00:00.0", result.getString(2));
      assertFalse(result.next());
    }
  }

  /**
   * Native-precision time values keep the shortest valid form: LOCALTIME prints
   * seconds and a significant fraction, CURRENT_TIME keeps its UTC offset.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void nativePrecisionTextKeepsSeconds() throws Exception {
    Pattern local = Pattern.compile("\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?");
    Pattern offset = Pattern.compile("\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?[+-]\\d{2}:\\d{2}");
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT CAST(LOCALTIME AS VARCHAR), LOCALTIME, CAST(CURRENT_TIME AS VARCHAR)")) {
      assertTrue(result.next());
      assertTrue(local.matcher(result.getString(1)).matches(), result.getString(1));
      assertTrue(local.matcher(result.getString(2)).matches(), result.getString(2));
      assertTrue(offset.matcher(result.getString(3)).matches(), result.getString(3));
      assertFalse(result.next());
    }
  }

  /**
   * Writes the fixture rows as a Parquet file.
   *
   * @param schema
   *          table schema
   * @param rows
   *          stored field values
   * @throws Exception
   *           if writing fails
   */
  private void write(Schema schema, List<? extends List<?>> rows) throws Exception {
    var path = new org.apache.hadoop.fs.Path(directory.resolve("clocks.parquet").toUri());
    try (
        var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(path, new Configuration(false)))
            .withSchema(schema).withConf(new Configuration(false)).build()) {
      for (List<?> values : rows) {
        var row = new GenericData.Record(schema);
        for (int i = 0; i < values.size(); i++) {
          row.put(i, values.get(i));
        }
        writer.write(row);
      }
    }
  }

  /**
   * Opens a test connection with explicit pushdown settings.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @return the test connection
   * @throws Exception
   *           if opening fails
   */
  private Connection connection(boolean predicate, boolean projection) throws Exception {
    return DriverManager.getConnection(
        "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection);
  }
}