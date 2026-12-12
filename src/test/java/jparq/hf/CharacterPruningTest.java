package jparq.hf;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.Locale;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import se.alipsa.jparq.JParqPreparedStatement;
import se.alipsa.jparq.engine.ParquetFilterBuilder;
import se.alipsa.jparq.engine.ParquetSchemas;

/**
 * Proves character equality uses statistics and page indexes without losing
 * padded matches.
 */
class CharacterPruningTest {
  @TempDir
  Path directory;

  /**
   * Isolates row-group statistics and page-index pruning with dictionaries and
   * bloom filters disabled.
   *
   * @param statistics
   *          whether to test row groups rather than pages
   * @throws Exception
   *           if fixture creation or filtering fails
   */
  @ParameterizedTest
  @ValueSource(booleans = {
      true, false
  })
  void equalityPrunesPhysicalRanges(boolean statistics) throws Exception {
    final var path = write(statistics ? 128 : 100_000);
    var configuration = new Configuration(false);
    JParqPreparedStatement.configureParquetFiltering(configuration);
    configuration.setBoolean(ParquetInputFormat.STATS_FILTERING_ENABLED, statistics);
    configuration.setBoolean(ParquetInputFormat.COLUMN_INDEX_FILTERING_ENABLED, !statistics);
    configuration.setBoolean(ParquetInputFormat.DICTIONARY_FILTERING_ENABLED, false);
    configuration.setBoolean(ParquetInputFormat.BLOOM_FILTERING_ENABLED, false);
    var schema = ParquetSchemas.readAvroSchema(path, configuration);
    var predicate = ParquetFilterBuilder.build(schema, CCJSqlParserUtil.parseCondExpression("txt = '0500  '"))
        .orElseThrow();
    var options = HadoopReadOptions.builder(configuration, path).withRecordFilter(FilterCompat.get(predicate)).build();
    try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, configuration), options)) {
      if (statistics) {
        assertTrue(reader.getFooter().getBlocks().size() > 1);
      } else {
        assertEquals(1, reader.getFooter().getBlocks().size());
      }
      long total = reader.getFooter().getBlocks().stream().mapToLong(BlockMetaData::getRowCount).sum();
      long retained = reader.getFilteredRecordCount();
      assertEquals(2048, total);
      assertTrue(retained >= 2, "Both padded variants must remain available");
      assertTrue(retained < total, "Equality must prune physical ranges: retained=" + retained + ", total=" + total);
    }
    for (boolean pushdown : new boolean[]{
        true, false
    }) {
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory + "?predicatePushdown=" + pushdown);
          var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT COUNT(*) FROM strings WHERE txt = '0500  '")) {
        assertTrue(result.next());
        assertEquals(2, result.getInt(1));
      }
    }
  }

  /**
   * Exposes stable, readable diagnostics without promising unsupported pruning
   * mechanisms.
   *
   * @throws Exception
   *           if fixture creation or planning fails
   */
  @Test
  void diagnosticsAreDeterministic() throws Exception {
    write(128);
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var first = connection.prepareStatement("SELECT txt FROM strings WHERE txt = '0500 '");
        var second = connection.prepareStatement("SELECT txt FROM strings WHERE txt = '0500'")) {
      var info = ((JParqPreparedStatement) first).getPushdownInfo();
      var other = ((JParqPreparedStatement) second).getPushdownInfo();
      assertTrue(info.parquetPredicateAttached());
      assertEquals(info.parquetPredicateSummary(), other.parquetPredicateSummary());
      assertTrue(info.parquetPredicateSummary().contains("character = '0500'"));
      assertTrue(info.parquetPredicateSummary().contains("gteq("));
      assertTrue(info.parquetPredicateSummary().contains("lt("));
      assertFalse(info.parquetPredicateSummary().matches(".*CharacterPredicate@[0-9a-f]+.*"));
      assertEquals("Parquet predicate attached; pruning depends on predicate support and file metadata.",
          info.message());
    }
  }

  /**
   * Writes sorted, high-cardinality text with two padding variants per equality
   * key.
   *
   * @param groupRows
   *          maximum rows in each row group
   * @return written Parquet path
   * @throws Exception
   *           if writing fails
   */
  private org.apache.hadoop.fs.Path write(int groupRows) throws Exception {
    var schema = SchemaBuilder.record("string_rows").fields().requiredString("txt").endRecord();
    var path = new org.apache.hadoop.fs.Path(directory.resolve("strings.parquet").toUri());
    var configuration = new Configuration(false);
    try (var writer = AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(path, configuration))
        .withSchema(schema).withRowGroupSize(10_000_000L).withRowGroupRowCountLimit(groupRows).withPageRowCountLimit(16)
        .withMinRowCountForPageSizeCheck(1).withMaxRowCountForPageSizeCheck(16).withDictionaryEncoding(false)
        .withBloomFilterEnabled(true).build()) {
      for (int index = 0; index < 2048; index++) {
        var row = new GenericData.Record(schema);
        row.put("txt", String.format(Locale.ROOT, "%04d", index / 2) + (index % 2 == 0 ? "" : "  "));
        writer.write(row);
      }
    }
    return path;
  }
}
