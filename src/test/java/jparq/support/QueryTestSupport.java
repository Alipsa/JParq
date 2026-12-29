package jparq.support;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;

/** Shared Parquet fixture creation and JDBC row collection for query tests. */
public final class QueryTestSupport {

  /** Prevents utility class instantiation. */
  private QueryTestSupport() {
  }

  /**
   * Finds the original failure without depending on the number of wrapping
   * layers.
   *
   * @param failure
   *          the failure to inspect
   * @return the innermost cause, or the supplied failure if it has no cause
   */
  public static Throwable rootCause(Throwable failure) {
    Throwable cause = failure;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  /**
   * Writes table {@code o(n)} with nullable INTEGER values 1, 1, 2, 3, and NULL.
   *
   * @param directory
   *          existing directory in which to create {@code o.parquet}
   * @throws IOException
   *           if fixture creation fails
   */
  public static void writeIntegerFixture(Path directory) throws IOException {
    writeIntegerTable(directory, "o", Arrays.asList(1, 1, 2, 3, null));
  }

  /**
   * Writes table {@code e(n)} with the integer fixture schema and zero rows, so
   * readers can discover the schema only from the file metadata.
   *
   * @param directory
   *          existing directory in which to create {@code e.parquet}
   * @throws IOException
   *           if fixture creation fails
   */
  public static void writeEmptyIntegerFixture(Path directory) throws IOException {
    writeIntegerTable(directory, "e", List.of());
  }

  /**
   * Writes table {@code t(a, b)} with the nullable INTEGER pairs (1, 1), (2, 2),
   * and (3, 3): a multirow two-column source for wildcard degree checks.
   *
   * @param directory
   *          existing directory in which to create {@code t.parquet}
   * @throws IOException
   *           if fixture creation fails
   */
  public static void writePairFixture(Path directory) throws IOException {
    Schema schema = SchemaBuilder.record("Pair").fields().optionalInt("a").optionalInt("b").endRecord();
    var configuration = new Configuration(false);
    var file = new org.apache.hadoop.fs.Path(directory.resolve("t.parquet").toUri());
    try (var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, configuration))
        .withSchema(schema).withConf(configuration).build()) {
      for (int i = 1; i <= 3; i++) {
        var row = new GenericData.Record(schema);
        row.put("a", i);
        row.put("b", i);
        writer.write(row);
      }
    }
  }

  /**
   * Writes tables {@code a(id, recs)} with rows (1, 2, 3) whose {@code recs} hold
   * one two-field row each, and {@code b(id, recs)} with rows (1, 2) whose
   * {@code recs} hold one integer each: a subquery UNNEST over one table's
   * {@code recs} sees a different declared width than the same column name
   * declared outside it.
   *
   * @param directory
   *          existing directory in which to create {@code a.parquet} and
   *          {@code b.parquet}
   * @throws IOException
   *           if fixture creation fails
   */
  public static void writeNestedArrayFixture(Path directory) throws IOException {
    Schema.Parser parser = new Schema.Parser();
    Schema aSchema = parser.parse("{\"type\":\"record\",\"name\":\"A\",\"fields\":["
        + "{\"name\":\"id\",\"type\":[\"null\",\"int\"],\"default\":null},{\"name\":\"recs\","
        + "\"type\":[\"null\",{\"type\":\"array\",\"items\":{\"type\":\"record\",\"name\":\"Point\","
        + "\"fields\":[{\"name\":\"x\",\"type\":[\"null\",\"int\"],\"default\":null},"
        + "{\"name\":\"y\",\"type\":[\"null\",\"int\"],\"default\":null}]}}],\"default\":null}]}");
    Schema bSchema = parser.parse("{\"type\":\"record\",\"name\":\"B\",\"fields\":["
        + "{\"name\":\"id\",\"type\":[\"null\",\"int\"],\"default\":null},{\"name\":\"recs\","
        + "\"type\":[\"null\",{\"type\":\"array\",\"items\":\"int\"}],\"default\":null}]}");
    Schema rows = aSchema.getField("recs").schema().getTypes().stream()
        .filter(type -> type.getType() == Schema.Type.ARRAY).findFirst().orElseThrow();
    Schema point = rows.getElementType();
    List<GenericRecord> aRows = new ArrayList<>();
    for (int[] fields : List.of(new int[]{
        1, 2
    }, new int[]{
        3, 4
    }, new int[]{
        5, 6
    })) {
      var element = new GenericData.Record(point);
      element.put("x", fields[0]);
      element.put("y", fields[1]);
      var row = new GenericData.Record(aSchema);
      row.put("id", aRows.size() + 1);
      row.put("recs", List.of(element));
      aRows.add(row);
    }
    List<GenericRecord> bRows = new ArrayList<>();
    for (int value : List.of(1, 2)) {
      var row = new GenericData.Record(bSchema);
      row.put("id", bRows.size() + 1);
      row.put("recs", List.of(value));
      bRows.add(row);
    }
    writeParquet(directory, "a", aSchema, aRows);
    writeParquet(directory, "b", bSchema, bRows);
  }

  /**
   * Writes a single-column nullable INTEGER table to the given directory.
   *
   * @param directory
   *          existing directory in which to create {@code <table>.parquet}
   * @param table
   *          table name, which also names the parquet file
   * @param values
   *          row values, possibly containing {@code null}
   * @throws IOException
   *           if fixture creation fails
   */
  private static void writeIntegerTable(Path directory, String table, List<Integer> values) throws IOException {
    Schema schema = SchemaBuilder.record("Row").fields().optionalInt("n").endRecord();
    var configuration = new Configuration(false);
    var file = new org.apache.hadoop.fs.Path(directory.resolve(table + ".parquet").toUri());
    try (var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, configuration))
        .withSchema(schema).withConf(configuration).build()) {
      for (Integer value : values) {
        var row = new GenericData.Record(schema);
        row.put("n", value);
        writer.write(row);
      }
    }
  }

  /**
   * Writes one Parquet fixture file from prebuilt rows.
   *
   * @param directory
   *          existing directory holding the fixture file
   * @param table
   *          table name, which also names the parquet file
   * @param schema
   *          record schema of the fixture
   * @param rows
   *          rows to write, in file order
   * @throws IOException
   *           if fixture creation fails
   */
  private static void writeParquet(Path directory, String table, Schema schema, List<GenericRecord> rows)
      throws IOException {
    var configuration = new Configuration(false);
    var file = new org.apache.hadoop.fs.Path(directory.resolve(table + ".parquet").toUri());
    try (var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(file, configuration))
        .withSchema(schema).withConf(configuration).build()) {
      for (GenericRecord row : rows) {
        writer.write(row);
      }
    }
  }

  /**
   * Collects projected values through either JDBC statement API without value
   * conversion, preserving NULLs and duplicate column positions.
   *
   * @param connection
   *          fixture connection, which remains open
   * @param sql
   *          query to execute
   * @param prepared
   *          whether to use a prepared statement
   * @return all projected row values
   * @throws SQLException
   *           if preparation, execution, or value access fails
   */
  public static List<List<Object>> rows(Connection connection, String sql, boolean prepared) throws SQLException {
    try (var statement = prepared ? connection.prepareStatement(sql) : connection.createStatement();
        ResultSet result = prepared ? ((PreparedStatement) statement).executeQuery() : statement.executeQuery(sql)) {
      List<List<Object>> rows = new ArrayList<>();
      while (result.next()) {
        List<Object> row = new ArrayList<>();
        for (int column = 1; column <= result.getMetaData().getColumnCount(); column++) {
          row.add(result.getObject(column));
        }
        rows.add(row);
      }
      return rows;
    }
  }
}
