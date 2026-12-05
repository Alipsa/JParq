package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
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
 * Verifies that repeated projection labels do not hide rows from residual WHERE
 * filtering (#353).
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
   * Writes the typed fixture rows with ids 1 to 3; row 3 keeps the nullable
   * columns null and row 1 holds the binary, date, time and timestamp values.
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
   * Repeated non-literal expression labels keep the residual filter on a time
   * column working (#353).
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
      assertTrue(result.next(), "row 2 must survive the residual WHERE filter on t");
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
   * Control projections without repeated labels are unaffected: a bare physical
   * column, a single computed label, eight distinct integer labels and eight
   * repeated integer labels all return the matching row.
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
   * @throws java.sql.SQLException
   *           if the connection cannot be opened
   */
  private JParqConnection connection(boolean predicate, boolean projection) throws java.sql.SQLException {
    return new JParqConnection(
        "jdbc:jparq:" + directory + "?predicatePushdown=" + predicate + "&projectionPushdown=" + projection,
        new java.util.Properties());
  }
}
