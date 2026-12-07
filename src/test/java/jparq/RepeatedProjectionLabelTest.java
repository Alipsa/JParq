package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.Properties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import se.alipsa.jparq.JParqConnection;

/**
 * Verifies that repeated projection labels do not corrupt column resolution for
 * residual WHERE filtering, computed projection values or correlated subqueries
 * (#353).
 */
class RepeatedProjectionLabelTest {
  @TempDir
  Path directory;

  private static final Date DATE = Date.valueOf("2024-01-01");
  private static final Time TIME = Time.valueOf("10:20:30");
  private static final Timestamp TIMESTAMP = Timestamp.valueOf("2024-01-01 10:20:30.123456");
  private static final byte[] BYTES = {
      0, 65, (byte) 255
  };

  /**
   * Writes the typed and strings fixture rows with ids 1 to 3; row 3 keeps the
   * typed table's nullable columns null and row 1 holds the binary, date, time
   * and timestamp values, while the strings rows carry 's1' to 's3' with
   * consecutive dates.
   *
   * @throws Exception
   *           if the fixture cannot be written
   */
  @BeforeEach
  void createFixture() throws Exception {
    Schema binary = Schema.create(Schema.Type.BYTES);
    binary.addProp("jparq.binary", true);
    Schema schema = SchemaBuilder.record("typed").fields().requiredInt("id").name("b")
        .type(Schema.createUnion(Schema.create(Schema.Type.NULL), binary)).noDefault().name("d")
        .type(Schema.createUnion(Schema.create(Schema.Type.NULL),
            LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))))
        .noDefault().name("t")
        .type(Schema.createUnion(Schema.create(Schema.Type.NULL),
            LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT))))
        .noDefault().name("ts").type(Schema.createUnion(Schema.create(Schema.Type.NULL),
            LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG))))
        .noDefault().endRecord();
    var file = new org.apache.hadoop.fs.Path(directory.resolve("typed.parquet").toUri());
    try (
        var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, new Configuration(false)))
            .withSchema(schema).withConf(new Configuration(false)).build()) {
      for (int id = 1; id <= 3; id++) {
        var row = new GenericData.Record(schema);
        row.put("id", id);
        if (id < 3) {
          row.put("b", ByteBuffer.wrap(id == 1 ? BYTES : new byte[]{
              66
          }));
          row.put("d", (int) DATE.toLocalDate().toEpochDay() + id - 1);
          row.put("t", (int) (TIME.toLocalTime().toNanoOfDay() / 1_000_000) + (id - 1) * 1000);
          row.put("ts",
              TIMESTAMP.toInstant().getEpochSecond() * 1_000_000 + TIMESTAMP.getNanos() / 1000 + (id - 1) * 1_000_000);
        }
        writer.write(row);
      }
    }
    Schema stringsSchema = SchemaBuilder.record("strings").fields().requiredInt("id").name("v")
        .type(Schema.create(Schema.Type.STRING)).noDefault().name("d")
        .type(LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT))).noDefault().endRecord();
    var stringsFile = new org.apache.hadoop.fs.Path(directory.resolve("strings.parquet").toUri());
    try (var writer = AvroParquetWriter
        .<GenericRecord>builder(HadoopOutputFile.fromPath(stringsFile, new Configuration(false)))
        .withSchema(stringsSchema).withConf(new Configuration(false)).build()) {
      for (int id = 1; id <= 3; id++) {
        var row = new GenericData.Record(stringsSchema);
        row.put("id", id);
        row.put("v", "s" + id);
        row.put("d", (int) DATE.toLocalDate().toEpochDay() + id - 1);
        writer.write(row);
      }
    }
  }

  /**
   * Repeated string and DATE labels still return the row that matches
   * {@code WHERE id = 1}.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedStringAndDateLabelsKeepRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT 'X0041FF', 'X0041FF', DATE '2024-01-01'," + " '10:20:30', '2024-01-01 10:20:30.123456',"
        + " DATE '2024-01-01', '10:20:30', '2024-01-01 10:20:30.123456'" + " FROM typed WHERE id = 1";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 1 must survive the residual WHERE filter");
      assertEquals("X0041FF", result.getObject(1));
      assertEquals("X0041FF", result.getObject(2));
      assertEquals(DATE, result.getObject(3));
      assertEquals("10:20:30", result.getObject(4));
      assertEquals("2024-01-01 10:20:30.123456", result.getObject(5));
      assertEquals(DATE, result.getObject(6));
      assertEquals("10:20:30", result.getObject(7));
      assertEquals("2024-01-01 10:20:30.123456", result.getObject(8));
      assertFalse(result.next());
    }
  }

  /**
   * Repeated typed hex, TIME and TIMESTAMP labels still return the row that
   * matches {@code WHERE id = 1}.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedTypedLabelsKeepRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT X'0041FF', X'0041FF', DATE '2024-01-01',"
        + " TIME '10:20:30', TIMESTAMP '2024-01-01 10:20:30.123456',"
        + " DATE '2024-01-01', TIME '10:20:30', TIMESTAMP '2024-01-01 10:20:30.123456'" + " FROM typed WHERE id = 1";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 1 must survive the residual WHERE filter");
      assertArrayEquals(BYTES, assertInstanceOf(byte[].class, result.getObject(1)));
      assertArrayEquals(BYTES, assertInstanceOf(byte[].class, result.getObject(2)));
      assertEquals(DATE, result.getObject(3));
      assertEquals(TIME, result.getObject(4));
      assertEquals(TIMESTAMP, result.getObject(5));
      assertEquals(DATE, result.getObject(6));
      assertEquals(TIME, result.getObject(7));
      assertEquals(TIMESTAMP, result.getObject(8));
      assertFalse(result.next());
    }
  }

  /**
   * Repeated labels keep source WHERE name binding independent of the projection:
   * a physical column missing from the projection still filters correctly (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedLabelsKeepPhysicalFilterIndependent(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT 'X', 'X', id FROM typed WHERE b = X'0041FF'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 1 must survive the residual WHERE filter on b");
      assertEquals("X", result.getObject(1));
      assertEquals("X", result.getObject(2));
      assertEquals(1, ((Number) result.getObject(3)).intValue());
      assertFalse(result.next());
    }
  }

  /**
   * Repeated physical columns in the projection keep the residual filter on a
   * binary column working (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedPhysicalColumnKeepsRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT id, id FROM typed WHERE b = X'0041FF'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 1 must survive the residual WHERE filter on b");
      assertEquals(1, ((Number) result.getObject(1)).intValue());
      assertEquals(1, ((Number) result.getObject(2)).intValue());
      assertFalse(result.next());
    }
  }

  /**
   * Repeated non-literal expression labels keep the WHERE filter on a time column
   * working, pushed down or residual (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedExpressionLabelsKeepRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT id + 0, id + 0, id FROM typed WHERE t = TIME '10:20:31'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 2 must survive the WHERE filter on t");
      for (int i = 1; i <= 3; i++) {
        assertEquals(2, ((Number) result.getObject(i)).intValue(), "column " + i);
      }
      assertFalse(result.next());
    }
  }

  /**
   * DISTINCT over repeated labels keeps the matching row (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedLabelsDistinctKeepsRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT DISTINCT 'X', 'X' FROM typed WHERE id = 1";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 1 must survive the residual WHERE filter");
      assertEquals("X", result.getObject(1));
      assertEquals("X", result.getObject(2));
      assertFalse(result.next());
    }
  }

  /**
   * A correlated EXISTS subquery keeps repeated labels in the outer projection
   * while every outer row still matches (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedLabelsCorrelatedExistsKeepsRows(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT 'X', 'X' FROM typed o WHERE EXISTS (SELECT 1 FROM typed i WHERE i.id = o.id)";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      int rows = 0;
      while (result.next()) {
        rows++;
        assertEquals("X", result.getObject(1));
        assertEquals("X", result.getObject(2));
      }
      assertEquals(3, rows, "every row has a matching id in the subquery table");
    }
  }

  /**
   * Repeated computed labels over a non-first column keep resolving to the source
   * column: the projection values come from {@code v}, not from another schema
   * field, even with both pushdowns enabled (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedComputedLabelsKeepSourceColumnValues(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT v || '', v || '', id FROM strings WHERE d = DATE '2024-01-02'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 2 must survive the WHERE filter on d");
      assertEquals("s2", result.getObject(1));
      assertEquals("s2", result.getObject(2));
      assertEquals(2, ((Number) result.getObject(3)).intValue());
      assertFalse(result.next());
    }
  }

  /**
   * A correlated scalar subquery in the SELECT list next to repeated labels still
   * resolves its outer references (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void correlatedScalarSubqueryWithRepeatedLabelsKeepsValue(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT 'X', 'X', (SELECT MAX(i.id) FROM strings i WHERE i.id = o.id) FROM strings o"
        + " WHERE o.v = 's2'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 2 must survive the WHERE filter on v");
      assertEquals("X", result.getObject(1));
      assertEquals("X", result.getObject(2));
      Object scalar = result.getObject(3);
      assertNotNull(scalar, "the correlated scalar subquery must resolve against the bound outer row");
      assertEquals(2, ((Number) scalar).intValue());
      assertFalse(result.next());
    }
  }

  /**
   * Repeated alias labels over a string column keep both the projection and the
   * WHERE filter working (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedAliasLabelsKeepRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT id + 0 AS q, id + 0 AS q FROM strings WHERE v = 's3'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 3 must survive the WHERE filter on v");
      assertEquals(3, ((Number) result.getObject(1)).intValue());
      assertEquals(3, ((Number) result.getObject(2)).intValue());
      assertFalse(result.next());
    }
  }

  /**
   * A NOT EXISTS correlated subquery whose result depends on the outer binding
   * keeps the matching row: only id 3 has no successor, while an unbound
   * {@code o.id} would make the subquery empty for every row (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedLabelsNotExistsSubqueryKeepsRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT 'X', 'X' FROM strings o"
        + " WHERE NOT EXISTS (SELECT 1 FROM strings i WHERE i.id = o.id + 1) AND v <> 's9'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 3 must survive: only id 3 has no successor");
      assertEquals("X", result.getObject(1));
      assertEquals("X", result.getObject(2));
      assertFalse(result.next(), "an unbound o.id would return every row");
    }
  }

  /**
   * The sorted and limited paths keep repeated labels: ORDER BY on a column
   * outside the projection and OFFSET/FETCH both return the matching row (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedLabelsSortedPathKeepsRow(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT 'X', 'X' FROM strings WHERE id = 1 ORDER BY v DESC")) {
        assertTrue(result.next(), "row 1 must survive the WHERE filter with ORDER BY");
        assertEquals("X", result.getObject(1));
        assertEquals("X", result.getObject(2));
        assertFalse(result.next());
      }
      try (var statement = connection.createStatement();
          var result = statement.executeQuery(
              "SELECT 'X', 'X' FROM strings WHERE v = 's1' AND id = 1 OFFSET 0 ROWS FETCH FIRST 1 ROWS ONLY")) {
        assertTrue(result.next(), "row 1 must survive the WHERE filter with OFFSET/FETCH");
        assertEquals("X", result.getObject(1));
        assertEquals("X", result.getObject(2));
        assertFalse(result.next());
      }
    }
  }

  /**
   * The window function path keeps repeated labels: a row number computed next to
   * repeated literal labels returns the matching row (#353).
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void repeatedLabelsWindowFunctionKeepsRow(boolean predicate, boolean projection) throws Exception {
    String sql = "SELECT 'X', 'X', ROW_NUMBER() OVER (ORDER BY id) FROM strings WHERE v = 's1'";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(sql)) {
      assertTrue(result.next(), "row 1 must survive the WHERE filter with a window function");
      assertEquals("X", result.getObject(1));
      assertEquals("X", result.getObject(2));
      assertEquals(1, ((Number) result.getObject(3)).intValue());
      assertFalse(result.next());
    }
  }

  /**
   * Control projections that were not affected by #353 still return the matching
   * row: a bare physical column, a single computed label, eight distinct integer
   * labels and eight repeated integer labels.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @throws Exception
   *           if the query fails
   */
  @ParameterizedTest
  @CsvSource({
      "true,true", "true,false", "false,true", "false,false"
  })
  void controlProjectionsKeepRow(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT id FROM typed WHERE id = 1")) {
        assertTrue(result.next());
        assertEquals(1, result.getInt(1));
        assertFalse(result.next());
      }
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT 'X' FROM typed WHERE id = 1")) {
        assertTrue(result.next());
        assertEquals("X", result.getObject(1));
        assertFalse(result.next());
      }
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT 1,2,3,4,5,6,7,8 FROM typed WHERE id = 1")) {
        assertTrue(result.next());
        for (int i = 1; i <= 8; i++) {
          assertEquals(i, ((Number) result.getObject(i)).intValue(), "column " + i);
        }
        assertFalse(result.next());
      }
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT 1,1,1,1,1,1,1,1 FROM typed WHERE id = 1")) {
        assertTrue(result.next());
        for (int i = 1; i <= 8; i++) {
          assertEquals(1, ((Number) result.getObject(i)).intValue(), "column " + i);
        }
        assertFalse(result.next());
      }
    }
  }

  /**
   * Opens a connection with explicit optimizer settings.
   *
   * @param predicate
   *          whether predicate pushdown is enabled
   * @param projection
   *          whether projection pushdown is enabled
   * @return the test connection
   * @throws SQLException
   *           if the connection cannot be opened
   */
  private JParqConnection connection(boolean predicate, boolean projection) throws SQLException {
    return new JParqConnection(
        "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection,
        new Properties());
  }
}
