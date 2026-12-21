package jparq;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Time;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.TimeZone;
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
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import se.alipsa.jparq.helper.TemporalValueType;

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
   * the microsecond column stores the same values without sub-millisecond digits,
   * which the JDBC time value model truncates (#658). The nullable column
   * exercises nullable TIME declarations in conditionals and set operations. The
   * text table stores the same clock values as character text for comparing
   * folded TIME-to-character predicates against row evaluation. The two
   * descriptor tables store lossless LOCAL_TIME and OFFSET_TIME character text
   * with fractions coarser and finer than the logical types (#732 review).
   *
   * @throws Exception
   *           if a fixture cannot be written
   */
  @BeforeEach
  void createFixture() throws Exception {
    Schema nullableTimeMillis = Schema.createUnion(Schema.create(Schema.Type.NULL),
        LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT)));
    Schema clocks = SchemaBuilder.record("clocks").fields().requiredInt("id").name("t")
        .type(LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT))).noDefault().name("u")
        .type(LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG))).noDefault().name("n")
        .type(nullableTimeMillis).noDefault().endRecord();
    write(clocks,
        List.of(Arrays.asList(1, 36_000_000, 36_000_000_000L, 36_000_500),
            Arrays.asList(2, 36_000_500, 36_000_500_000L, null),
            Arrays.asList(3, 36_000_250, 36_000_250_000L, 36_000_250)));
    Schema clockText = SchemaBuilder.record("clocktext").fields().requiredInt("id").name("s")
        .type(Schema.create(Schema.Type.STRING)).noDefault().endRecord();
    write(clockText, List.of(List.of(1, "10:00:00.000"), List.of(2, "10:00:00.500"), List.of(3, "10:00:00.250")),
        "clocktext.parquet");
    Schema locs = SchemaBuilder.record("locs").fields().requiredInt("id").name("l")
        .type(TemporalValueType.LOCAL_TIME.schema()).noDefault().endRecord();
    write(locs, List.of(List.of(1, "10:00:00.123456789"), List.of(2, "11:00:00")), "locs.parquet");
    Schema offs = SchemaBuilder.record("offs").fields().requiredInt("id").name("o")
        .type(TemporalValueType.OFFSET_TIME.schema()).noDefault().endRecord();
    write(offs, List.of(List.of(1, "10:00:00.123456+02:00")), "offs.parquet");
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
   * Precision digits lengthen TIME text, so a fixed target that fit the
   * whole-seconds form can reject the declared-precision text with 22001, while a
   * target wide enough for the precision text still fits.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void narrowCharTargetRejectsPrecisionTimeText() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement()) {
      var failure = assertThrows(java.sql.SQLDataException.class, () -> {
        try (var result = statement.executeQuery("SELECT CAST(t AS CHAR(8)) FROM clocks WHERE id = 1")) {
          assertTrue(result.next());
          result.getString(1);
        }
      });
      assertEquals("22001", failure.getSQLState());
      try (var result = statement.executeQuery("SELECT CAST(t AS CHAR(12)) FROM clocks WHERE id = 1")) {
        assertTrue(result.next());
        assertEquals("10:00:00.000", result.getString(1));
      }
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
   * TIME WITH TIME ZONE character text carries the declared precision of the
   * source cast: the offset evaluation truncates the value to the declared digits
   * and the text prints exactly that many, a zero precision printing no fraction.
   * The session offset varies with the machine zone, so only the fraction width
   * is asserted.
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
  void offsetTimeTextCarriesDeclaredPrecision(boolean predicate, boolean projection) throws Exception {
    Pattern precision = Pattern.compile("12:00:00\\.500[+-]\\d{2}:\\d{2}");
    Pattern whole = Pattern.compile("12:00:00[+-]\\d{2}:\\d{2}");
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CAST(CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE)"
            + " AS VARCHAR(40)),CAST(CAST(TIME '12:00:00.5' AS TIME(0) WITH TIME ZONE) AS VARCHAR(40)),"
            + " CAST(CAST(TIME '12:00:00.5' AS TIME WITH TIME ZONE) AS VARCHAR(40))")) {
      assertTrue(result.next());
      assertTrue(precision.matcher(result.getString(1)).matches(), result.getString(1));
      assertTrue(whole.matcher(result.getString(2)).matches(), result.getString(2));
      assertTrue(whole.matcher(result.getString(3)).matches(), result.getString(3));
      assertFalse(result.next());
    }
  }

  /**
   * TIME WITH TIME ZONE precision resolves from the operand's declared schema
   * rather than the expression shape, so derived tables, common table
   * expressions, conditionals, aggregates, window functions — including window
   * columns materialized through a derived table — and set operations, even with
   * mixed branch precisions, deliver the same digit counts as a direct cast. The
   * session offset varies with the machine zone, so only the fraction width is
   * asserted.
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
  void offsetTimeTextResolvesPrecisionThroughNestedRoutes(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection); var statement = connection.createStatement()) {
      try (var result = statement.executeQuery(
          "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE) AS x) d")) {
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "12:00:00.500"), result.getString(1));
      }
      try (var result = statement.executeQuery("WITH c AS (SELECT CAST(TIME '12:00:00' AS TIME(3) WITH TIME ZONE) AS x)"
          + " SELECT CAST(x AS VARCHAR(40)) FROM c")) {
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "12:00:00.000"), result.getString(1));
      }
      try (var result = statement.executeQuery(
          "SELECT CAST(CASE WHEN id = 1 THEN CAST(TIME '12:00:00' AS TIME(3) WITH TIME ZONE) END AS VARCHAR(40)),"
              + " CAST(COALESCE(CAST(TIME '12:00:00' AS TIME(3) WITH TIME ZONE),"
              + " CAST(TIME '12:00:01' AS TIME(3) WITH TIME ZONE)) AS VARCHAR(40))" + " FROM clocks WHERE id = 1")) {
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "12:00:00.000"), result.getString(1));
        assertTrue(offsetText(result.getString(2), "12:00:00.000"), result.getString(2));
      }
      try (var result = statement
          .executeQuery("SELECT CAST(MAX(CAST(t AS TIME(3) WITH TIME ZONE)) AS VARCHAR(40)) FROM clocks")) {
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "10:00:00.500"), result.getString(1));
      }
      try (var result = statement.executeQuery(
          "SELECT CAST(LAG(CAST(t AS TIME(3) WITH TIME ZONE)) OVER (ORDER BY id) AS VARCHAR(40)) FROM clocks"
              + " ORDER BY id")) {
        assertTrue(result.next());
        assertNull(result.getString(1));
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "10:00:00.000"), result.getString(1));
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "10:00:00.500"), result.getString(1));
      }
      try (var result = statement.executeQuery(
          "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT id, LAG(CAST(t AS TIME(3) WITH TIME ZONE)) OVER (ORDER BY id)"
              + " AS x FROM clocks) d ORDER BY id")) {
        assertTrue(result.next());
        assertNull(result.getString(1));
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "10:00:00.000"), result.getString(1));
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "10:00:00.500"), result.getString(1));
      }
      try (var result = statement
          .executeQuery("SELECT CAST(x AS VARCHAR(40)) FROM (SELECT id, FIRST_VALUE(CAST(t AS TIME(3) WITH TIME ZONE))"
              + " OVER (ORDER BY id) AS x FROM clocks) d ORDER BY id")) {
        for (int row = 0; row < 3; row++) {
          assertTrue(result.next());
          assertTrue(offsetText(result.getString(1), "10:00:00.000"), result.getString(1));
        }
        assertFalse(result.next());
      }
      try (var result = statement.executeQuery(
          "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE) AS x"
              + " UNION ALL SELECT CAST(TIME '12:00:01' AS TIME(3) WITH TIME ZONE) AS x) d ORDER BY 1")) {
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "12:00:00.500"), result.getString(1));
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "12:00:01.000"), result.getString(1));
      }
      // A set operation's combined declaration keeps the widest branch
      // precision, so both rows print three digits although the second branch
      // casts to TIME(0) and truncates its value to whole seconds.
      try (var result = statement.executeQuery(
          "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '12:00:00' AS TIME(3) WITH TIME ZONE) AS x"
              + " UNION ALL SELECT CAST(TIME '13:00:00.5' AS TIME(0) WITH TIME ZONE) AS x) d ORDER BY 1")) {
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "12:00:00.000"), result.getString(1));
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "13:00:00.000"), result.getString(1));
      }
      // Branch order must not matter: the swapped union keeps the same three
      // digits and the TIME(3) branch value keeps its half-second fraction.
      try (var result = statement.executeQuery(
          "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '12:00:00' AS TIME(0) WITH TIME ZONE) AS x"
              + " UNION ALL SELECT CAST(TIME '13:00:00.5' AS TIME(3) WITH TIME ZONE) AS x) d ORDER BY 1")) {
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "12:00:00.000"), result.getString(1));
        assertTrue(result.next());
        assertTrue(offsetText(result.getString(1), "13:00:00.500"), result.getString(1));
      }
    }
  }

  /**
   * A conditional mixing wall-clock TIME with TIME WITH TIME ZONE takes the
   * offset family and the widest fractional-second precision of the branches
   * (ISO/IEC 9075-2 9.5 SR 3 e), so every row prints the same digit count. The
   * session offset varies with the machine zone, so only the fraction width is
   * asserted.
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
  void caseMixingWallClockTimeWithOffsetTimeKeepsWidestPrecision(boolean predicate, boolean projection)
      throws Exception {
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(
            "SELECT CAST(CASE WHEN id = 1 THEN CAST(t AS TIME(3) WITH TIME ZONE) ELSE t END AS VARCHAR(40))"
                + " FROM clocks ORDER BY id")) {
      assertTrue(result.next());
      assertTrue(offsetText(result.getString(1), "10:00:00.000"), result.getString(1));
      assertTrue(result.next());
      assertTrue(offsetText(result.getString(1), "10:00:00.500"), result.getString(1));
      assertTrue(result.next());
      assertTrue(offsetText(result.getString(1), "10:00:00.250"), result.getString(1));
      assertFalse(result.next());
    }
  }

  /**
   * A set operation mixing wall-clock TIME with TIME WITH TIME ZONE keeps the
   * widest branch precision in the combined offset declaration (ISO/IEC 9075-2
   * 9.5 SR 3 e), and a NULL branch value survives the combination. The nullable
   * time-millis branch contributes its storage precision, so every fraction row
   * prints three digits.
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
  void setOperationMixingWallClockTimeWithOffsetTimeKeepsWidestPrecision(boolean predicate, boolean projection)
      throws Exception {
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(
            "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(t AS TIME(3) WITH TIME ZONE) AS x FROM clocks"
                + " UNION ALL SELECT n FROM clocks) d")) {
      List<String> texts = new ArrayList<>();
      while (result.next()) {
        texts.add(result.getString(1));
      }
      assertEquals(6, texts.size());
      assertEquals(1, texts.stream().filter(Objects::isNull).count(), texts.toString());
      for (String text : texts) {
        if (text != null) {
          assertTrue(text.matches("10:00:00\\.\\d{3}[+-]\\d{2}:\\d{2}"), text);
        }
      }
      List<String> fractions = texts.stream().filter(Objects::nonNull).map(text -> text.substring(8, 12)).sorted()
          .toList();
      assertEquals(List.of(".000", ".250", ".250", ".500", ".500"), fractions);
    }
  }

  /**
   * A UNION of time-millis and time-micros columns prints the widest storage
   * precision in either branch order, matching the conditional route: the
   * combined declaration keeps the microsecond storage, so every row prints six
   * fraction digits.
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
  void unionOfTimeMillisAndTimeMicrosPrintsStoragePrecision(boolean predicate, boolean projection) throws Exception {
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR) FROM (SELECT t AS x FROM clocks UNION ALL SELECT u FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT u AS x FROM clocks UNION ALL SELECT t FROM clocks) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(6, texts.size());
        assertTrue(texts.stream().allMatch(text -> text != null && text.matches("10:00:00\\.\\d{6}")),
            texts.toString());
        assertEquals(List.of("10:00:00.000000", "10:00:00.000000", "10:00:00.250000", "10:00:00.250000",
            "10:00:00.500000", "10:00:00.500000"), texts.stream().sorted().toList());
      }
    }
  }

  /**
   * A set operation mixing a stored millisecond TIME column with the native
   * precision LOCALTIME keyword keeps the stored branch's declared precision:
   * LOCALTIME is TIME(0) (ISO/IEC 9075-2 6.32 SR 2 b defines it as a CAST of
   * CURRENT_TIME to TIME without time zone; 6.1 SR 34 gives the implicit
   * precision 0), so it contributes no digits and the combined declaration prints
   * exactly three fraction digits in either branch order. The wall-clock
   * LOCALTIME row is asserted only by its digit count because its value depends
   * on the execution instant; rows are separated by a tag column instead of a
   * value prefix, so a wall-clock row reading 10:00:00 cannot collide with the
   * stored rows.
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
  void setOperationWithLocaltimeKeepsStoredTimePrecision(boolean predicate, boolean projection) throws Exception {
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR), tag FROM (SELECT t AS x, 'stored' AS tag FROM clocks"
            + " UNION ALL SELECT LOCALTIME, 'local') d",
        "SELECT CAST(x AS VARCHAR), tag FROM (SELECT LOCALTIME AS x, 'local' AS tag"
            + " UNION ALL SELECT t AS x, 'stored' AS tag FROM clocks) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> stored = new ArrayList<>();
        List<String> wall = new ArrayList<>();
        while (result.next()) {
          if (Objects.equals("stored", result.getString(2))) {
            stored.add(result.getString(1));
          } else {
            wall.add(result.getString(1));
          }
        }
        assertEquals(List.of("10:00:00.000", "10:00:00.250", "10:00:00.500"), stored.stream().sorted().toList(), sql);
        assertEquals(1, wall.size(), sql);
        assertTrue(wall.get(0) != null && wall.get(0).matches("\\d{2}:\\d{2}:\\d{2}\\.\\d{3}"), sql + " => " + wall);
      }
    }
  }

  /**
   * A set operation mixing a stored millisecond TIME column with CURRENT_TIME
   * keeps the stored branch's logical precision in the combined offset
   * declaration even though neither branch declares a precision explicitly
   * (ISO/IEC 9075-2 9.5 SR 3 e), so the wall-clock rows print three fraction
   * digits with the session offset. CURRENT_TIME is native precision and keeps
   * the same three-digit width. Rows are separated by a tag column instead of a
   * value prefix, so a CURRENT_TIME row reading 10:00:00 cannot collide with the
   * stored rows.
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
  void setOperationWithCurrentTimeKeepsStoredTimePrecision(boolean predicate, boolean projection) throws Exception {
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR(40)), tag FROM (SELECT t AS x, 'stored' AS tag FROM clocks"
            + " UNION ALL SELECT CURRENT_TIME, 'current') d",
        "SELECT CAST(x AS VARCHAR(40)), tag FROM (SELECT CURRENT_TIME AS x, 'current' AS tag"
            + " UNION ALL SELECT t AS x, 'stored' AS tag FROM clocks) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> stored = new ArrayList<>();
        List<String> wall = new ArrayList<>();
        while (result.next()) {
          if (Objects.equals("stored", result.getString(2))) {
            stored.add(result.getString(1));
          } else {
            wall.add(result.getString(1));
          }
        }
        assertEquals(3, stored.size(), sql);
        assertTrue(
            stored.stream()
                .allMatch(text -> text != null && text.matches("10:00:00\\.(?:000|250|500)[+-]\\d{2}:\\d{2}")),
            sql + " => " + stored);
        assertEquals(1, wall.size(), sql);
        assertTrue(wall.get(0) != null && wall.get(0).matches("\\d{2}:\\d{2}:\\d{2}\\.\\d{3}[+-]\\d{2}:\\d{2}"),
            sql + " => " + wall);
      }
    }
  }

  /**
   * LOCALTIME arithmetic keeps the value's own fractional precision: datetime
   * subtraction declares the greater operand precision (ISO/IEC 9075-2 6.31 SR
   * 5b) and LOCALTIME's wall-clock value keeps microseconds (#537), so the result
   * prints the nine-digit fraction exactly like the other current-time keywords
   * instead of dropping the fraction.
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
  void localtimeArithmeticKeepsItsFraction(boolean predicate, boolean projection) throws Exception {
    Pattern fraction = Pattern.compile("-?\\d{1,2}:\\d{2}:\\d{2}\\.\\d{9}");
    for (String sql : List.of("SELECT LOCALTIME - TIME '00:00:00' FROM clocks",
        "SELECT CAST((LOCALTIME - TIME '00:00:00') * 1 AS VARCHAR(40)) FROM clocks",
        "SELECT JSON_OBJECT('a' VALUE LOCALTIME - TIME '00:00:00') FROM clocks", "SELECT LOCALTIME - t FROM clocks")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(3, texts.size());
        for (String text : texts) {
          assertTrue(text != null && (sql.startsWith("SELECT JSON_OBJECT")
              ? text.matches("\\{\"a\":\"" + fraction.pattern() + "\"\\}")
              : fraction.matcher(text).matches()), sql + " => " + texts);
        }
      }
    }
  }

  /**
   * A derived CASE or COALESCE mixing LOCALTIME with a stored millisecond TIME
   * column declares TIME(max(0, 3)) (ISO/IEC 9075-2 9.5 SR 3 e; LOCALTIME is
   * TIME(0) per 6.32 SR 2 b and 6.1 SR 34), so the value-inferred column keeps
   * the stored precision and prints exactly three fraction digits in every branch
   * order instead of dropping the stored fraction.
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
  void derivedConditionalWithLocaltimeKeepsStoredPrecision(boolean predicate, boolean projection) throws Exception {
    Pattern three = Pattern.compile("\\d{1,2}:\\d{2}:\\d{2}\\.\\d{3}");
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR) FROM (SELECT CASE WHEN id = 1 THEN LOCALTIME ELSE t END AS x FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT CASE WHEN id = 1 THEN t ELSE LOCALTIME END AS x FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT COALESCE(LOCALTIME, t) AS x FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT COALESCE(t, LOCALTIME) AS x FROM clocks) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(3, texts.size());
        assertTrue(texts.stream().allMatch(text -> text != null && three.matcher(text).matches()),
            sql + " => " + texts);
      }
    }
  }

  /**
   * A direct CASE or COALESCE mixing LOCALTIME with a stored millisecond TIME
   * column prints the same uniform three-digit width in every branch order: the
   * common declaration keeps the stored precision (ISO/IEC 9075-2 9.5 SR 3 e) and
   * the native-precision LOCALTIME marker must not survive into it.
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
  void directConditionalWithLocaltimeKeepsStoredPrecision(boolean predicate, boolean projection) throws Exception {
    Pattern three = Pattern.compile("\\d{1,2}:\\d{2}:\\d{2}\\.\\d{3}");
    for (String sql : List.of("SELECT CAST(CASE WHEN id = 1 THEN LOCALTIME ELSE t END AS VARCHAR) FROM clocks",
        "SELECT CAST(CASE WHEN id = 1 THEN t ELSE LOCALTIME END AS VARCHAR) FROM clocks",
        "SELECT CAST(COALESCE(LOCALTIME, t) AS VARCHAR) FROM clocks",
        "SELECT CAST(COALESCE(t, LOCALTIME) AS VARCHAR) FROM clocks")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(3, texts.size());
        assertTrue(texts.stream().allMatch(text -> text != null && three.matcher(text).matches()),
            sql + " => " + texts);
      }
    }
  }

  /**
   * Derived LOCALTIME forms keep the value-driven native shortest form: the
   * wall-clock keyword declaration carries the native-precision marker instead of
   * an explicit digit count (#537), so a derived column prints the same text as
   * its direct cast in every shape - plain LOCALTIME, LAG(LOCALTIME),
   * MAX(LOCALTIME) and LOCALTIME + INTERVAL. The wall-clock value is
   * statement-stable, so the two columns of one query are compared exactly; the
   * first LAG row is SQL NULL, the MAX comparison groups by the derived column so
   * the direct aggregate stays valid SQL next to it, and JSON_OBJECT over a
   * derived LAG(LOCALTIME) keeps the same width as the direct form.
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
  void derivedLocaltimeFormsMatchTheirDirectCasts(boolean predicate, boolean projection) throws Exception {
    for (String sql : List.of(
        "SELECT CAST(LOCALTIME AS VARCHAR), CAST(x AS VARCHAR) FROM (SELECT LOCALTIME AS x FROM clocks) d",
        "SELECT CAST(LOCALTIME AS VARCHAR), CAST(x AS VARCHAR)"
            + " FROM (SELECT id, LAG(LOCALTIME) OVER (ORDER BY id) AS x FROM clocks) d ORDER BY id",
        "SELECT CAST(MAX(LOCALTIME) AS VARCHAR), CAST(x AS VARCHAR)"
            + " FROM (SELECT MAX(LOCALTIME) AS x FROM clocks) d GROUP BY x",
        "SELECT CAST(LOCALTIME + INTERVAL '1' SECOND AS VARCHAR(40)),"
            + " CAST(x AS VARCHAR(40)) FROM (SELECT LOCALTIME + INTERVAL '1' SECOND AS x FROM clocks) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        int compared = 0;
        while (result.next()) {
          String direct = result.getString(1);
          String derived = result.getString(2);
          if (derived != null) {
            assertEquals(direct, derived, sql);
            compared++;
          }
        }
        assertTrue(compared > 0, sql);
      }
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT JSON_OBJECT('a' VALUE LOCALTIME),"
            + " JSON_OBJECT('a' VALUE x) FROM (SELECT id, LAG(LOCALTIME) OVER (ORDER BY id) AS x FROM clocks) d"
            + " ORDER BY id")) {
      assertTrue(result.next());
      assertEquals("{\"a\":null}", result.getString(2));
      while (result.next()) {
        assertEquals(result.getString(1), result.getString(2));
      }
      assertFalse(result.next());
    }
  }

  /**
   * A zero-digit tie between LOCALTIME and a declared TIME(0) branch resolves to
   * the declared branch: the combined result type takes the widest branch
   * precision (ISO/IEC 9075-2 9.5 SR 3 e), and LOCALTIME counts as TIME(0) (6.32
   * SR 2 b, 6.1 SR 34), so the text prints no fraction like the direct cast (6.13
   * GR 11 d). The native-precision marker survives only when every branch is
   * native, so both branch orders agree. The wall-clock value is
   * statement-stable, so the two columns of one query are compared exactly; the
   * LAG form's first row is SQL NULL.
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
  void derivedConditionalZeroDigitTiesMatchTheirDirectCasts(boolean predicate, boolean projection) throws Exception {
    for (String sql : List.of(
        "SELECT CAST(CASE WHEN id = 1 THEN LOCALTIME ELSE TIME '10:00:00' END AS VARCHAR(40)),"
            + " CAST(x AS VARCHAR(40)) FROM (SELECT id, CASE WHEN id = 1 THEN LOCALTIME ELSE TIME '10:00:00'"
            + " END AS x FROM clocks) d ORDER BY id",
        "SELECT CAST(CASE WHEN id = 1 THEN TIME '10:00:00' ELSE LOCALTIME END AS VARCHAR(40)),"
            + " CAST(x AS VARCHAR(40)) FROM (SELECT id, CASE WHEN id = 1 THEN TIME '10:00:00' ELSE LOCALTIME"
            + " END AS x FROM clocks) d ORDER BY id",
        "SELECT CAST(COALESCE(LOCALTIME, CAST(t AS TIME(0))) AS VARCHAR(40)), CAST(x AS VARCHAR(40))"
            + " FROM (SELECT id, t, COALESCE(LOCALTIME, CAST(t AS TIME(0))) AS x FROM clocks) d ORDER BY id",
        "SELECT CAST(COALESCE(CAST(t AS TIME(0)), LOCALTIME) AS VARCHAR(40)), CAST(x AS VARCHAR(40))"
            + " FROM (SELECT id, t, COALESCE(CAST(t AS TIME(0)), LOCALTIME) AS x FROM clocks) d ORDER BY id",
        "SELECT CAST(LAG(CASE WHEN id = 1 THEN LOCALTIME ELSE TIME '10:00:00' END) OVER (ORDER BY id)"
            + " AS VARCHAR(40)), CAST(x AS VARCHAR(40)) FROM (SELECT id,"
            + " LAG(CASE WHEN id = 1 THEN LOCALTIME ELSE TIME '10:00:00' END) OVER (ORDER BY id) AS x"
            + " FROM clocks) d ORDER BY id")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        int compared = 0;
        while (result.next()) {
          String direct = result.getString(1);
          String derived = result.getString(2);
          if (derived != null) {
            assertEquals(direct, derived, sql);
            compared++;
          }
        }
        assertTrue(compared > 0, sql);
      }
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT JSON_OBJECT('a' VALUE CASE WHEN id = 1 THEN LOCALTIME"
            + " ELSE TIME '10:00:00' END), JSON_OBJECT('a' VALUE x)"
            + " FROM (SELECT id, CASE WHEN id = 1 THEN LOCALTIME ELSE TIME '10:00:00' END AS x FROM clocks) d"
            + " ORDER BY id")) {
      int compared = 0;
      while (result.next()) {
        assertEquals(result.getString(1), result.getString(2), "JSON tie");
        compared++;
      }
      assertTrue(compared > 0);
      assertFalse(result.next());
    }
  }

  /**
   * A conditional branch carrying datetime arithmetic keeps the storage precision
   * in the derived form exactly like the direct cast: a branch such as t +
   * INTERVAL '0' SECOND is a datetime value expression with the same primary
   * datetime fields as its datetime operand (ISO/IEC 9075-2 6.31 SR 5a-b), so the
   * conditional's branches combine and the result keeps the greater operand
   * precision (6.31 SR 5b) instead of a guessed digit count. The derived text
   * prints the stored three fraction digits like the direct cast (6.13 GR 11 d);
   * the nested CASE exercises an arithmetic branch inside a conditional branch.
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
  void conditionalArithmeticBranchesMatchTheirDirectCasts(boolean predicate, boolean projection) throws Exception {
    String[][] shapes = {
        {
            "(CASE WHEN id = 2 THEN t ELSE t + INTERVAL '0' SECOND END) + INTERVAL '0' SECOND", "10:00:00.000",
            "10:00:00.500", "10:00:00.250"
        }, {
            "COALESCE(n, t + INTERVAL '0' SECOND) + INTERVAL '0' SECOND", "10:00:00.500", "10:00:00.500", "10:00:00.250"
        }, {
            "(CASE WHEN id = 2 THEN n ELSE (CASE WHEN id = 1 THEN n ELSE t END) + INTERVAL '0' SECOND END)"
                + " + INTERVAL '0' SECOND",
            "10:00:00.500", null, "10:00:00.250"
        },
    };
    for (String[] shape : shapes) {
      String sql = "SELECT CAST(" + shape[0] + " AS VARCHAR(40)), CAST(x AS VARCHAR(40))" + " FROM (SELECT id, t, n, "
          + shape[0] + " AS x FROM clocks) d ORDER BY id";
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        int row = 0;
        while (result.next()) {
          String direct = result.getString(1);
          String derived = result.getString(2);
          assertEquals(direct, derived, sql);
          assertEquals(shape[row + 1], direct, sql);
          row++;
        }
        assertEquals(3, row, sql);
      }
    }
  }

  /**
   * The arithmetic-branch rule holds for the time-micros storage column and for
   * JSON text rendered from the derived declaration: the combined conditional
   * keeps the six stored fraction digits of the wider branch (ISO/IEC 9075-2 6.31
   * SR 5b) instead of a guessed digit count, and JSON_OBJECT over the derived
   * column prints the same text as its direct cast.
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
  void conditionalArithmeticMicrosAndJsonKeepStoragePrecision(boolean predicate, boolean projection) throws Exception {
    String[][] shapes = {
        {
            "(CASE WHEN id = 2 THEN u ELSE u + INTERVAL '0' SECOND END) + INTERVAL '0' SECOND", "10:00:00.000000",
            "10:00:00.500000", "10:00:00.250000"
        }, {
            "COALESCE(n, u + INTERVAL '0' SECOND) + INTERVAL '0' SECOND", "10:00:00.500000", "10:00:00.500000",
            "10:00:00.250000"
        },
    };
    for (String[] shape : shapes) {
      String sql = "SELECT CAST(" + shape[0] + " AS VARCHAR(40)), CAST(x AS VARCHAR(40))" + " FROM (SELECT id, u, n, "
          + shape[0] + " AS x FROM clocks) d ORDER BY id";
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        int row = 0;
        while (result.next()) {
          String direct = result.getString(1);
          String derived = result.getString(2);
          assertEquals(direct, derived, sql);
          assertEquals(shape[row + 1], direct, sql);
          row++;
        }
        assertEquals(3, row, sql);
      }
    }
    String coalesce = "COALESCE(n, t + INTERVAL '0' SECOND) + INTERVAL '0' SECOND";
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT JSON_OBJECT('v' VALUE " + coalesce
            + "), JSON_OBJECT('v' VALUE x) FROM (SELECT id, t, n, " + coalesce + " AS x FROM clocks) d ORDER BY id")) {
      assertTrue(result.next());
      assertEquals("{\"v\":\"10:00:00.500\"}", result.getString(1));
      assertEquals(result.getString(1), result.getString(2));
      while (result.next()) {
        assertEquals(result.getString(1), result.getString(2));
      }
      assertFalse(result.next());
    }
  }

  /**
   * A derived COALESCE nested fourteen levels deep resolves in bounded time and
   * prints the stored three-digit precision: the per-resolution memo makes each
   * nesting level's branches resolve once, so the resolution work stays linear in
   * the nesting depth instead of multiplying with every level. The row whose
   * nullable n is null falls through all fourteen levels to the innermost t.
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
  @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void deeplyNestedDerivedCoalesceResolvesInBoundedTime(boolean predicate, boolean projection) throws Exception {
    String nested = "t";
    for (int level = 0; level < 14; level++) {
      nested = "COALESCE(n, " + nested + ")";
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(
            "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT id, " + nested + " AS x FROM clocks) d ORDER BY id")) {
      assertTrue(result.next());
      assertEquals("10:00:00.500", result.getString(1));
      assertTrue(result.next());
      assertEquals("10:00:00.500", result.getString(1));
      assertTrue(result.next());
      assertEquals("10:00:00.250", result.getString(1));
      assertFalse(result.next());
    }
  }

  /**
   * A derived COALESCE chain whose every level ties a native-precision LOCALTIME
   * branch against a declared zero-digit branch resolves in bounded time and
   * prints no fraction: the tie check resolves the tied branch's declaration, and
   * the per-resolution memo keeps that nested re-entry from multiplying with
   * every level, so the declared TIME(0) width survives like the direct cast. The
   * value is the LOCALTIME instant, so the test pins the digit shape rather than
   * the clock text.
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
  @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void deeplyNestedLocalTimeTieChainResolvesInBoundedTime(boolean predicate, boolean projection) throws Exception {
    String nested = "CAST(t AS TIME(0))";
    for (int level = 0; level < 10; level++) {
      nested = "COALESCE(LOCALTIME, " + nested + ")";
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery(
            "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT id, " + nested + " AS x FROM clocks) d ORDER BY id")) {
      Pattern zeroDigits = Pattern.compile("\\d{2}:\\d{2}:\\d{2}");
      assertTrue(result.next());
      assertTrue(zeroDigits.matcher(result.getString(1)).matches());
      assertTrue(result.next());
      assertTrue(zeroDigits.matcher(result.getString(1)).matches());
      assertTrue(result.next());
      assertTrue(zeroDigits.matcher(result.getString(1)).matches());
      assertFalse(result.next());
    }
  }

  /**
   * A conditional over nullable TIME columns keeps the widest storage precision
   * and lets a NULL branch value through: the combined declaration stays nullable
   * and prints the microsecond digit count of the non-null branches.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void caseOverNullableTimeColumnsKeepsWidestPrecision() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT CAST(CASE WHEN id = 2 THEN n ELSE u END AS VARCHAR(40)) FROM clocks ORDER BY id")) {
      assertTrue(result.next());
      assertEquals("10:00:00.000000", result.getString(1));
      assertTrue(result.next());
      assertNull(result.getString(1));
      assertTrue(result.wasNull());
      assertTrue(result.next());
      assertEquals("10:00:00.250000", result.getString(1));
      assertFalse(result.next());
    }
  }

  /**
   * JSON_OBJECT renders TIME WITH TIME ZONE with the declared precision of the
   * source cast, matching the character text, while an undeclared cast keeps the
   * whole-seconds ISO form because the value truncates to zero digits. The offset
   * style follows the session: a UTC session prints Z, any other zone prints
   * ±HH:MM.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void jsonOffsetTimeCarriesDeclaredPrecision() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT JSON_OBJECT('a' VALUE CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE)),"
                + " JSON_OBJECT('b' VALUE CAST(TIME '12:00:00.5' AS TIME WITH TIME ZONE))")) {
      assertTrue(result.next());
      assertTrue(jsonOffsetText(result.getString(1), "12:00:00.500"), result.getString(1));
      assertTrue(jsonOffsetText(result.getString(2), "12:00:00"), result.getString(2));
    }
  }

  /**
   * A window column materialized through a derived table keeps its declared
   * precision in JSON: LAG over a TIME(3) WITH TIME ZONE cast prints the same
   * digit width as the character text, with the session's offset style.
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
  void jsonOverDerivedWindowColumnCarriesPrecision(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT JSON_OBJECT('a' VALUE x) FROM (SELECT id, LAG(CAST(t AS TIME(3) WITH TIME ZONE))"
                + " OVER (ORDER BY id) AS x FROM clocks) d ORDER BY id")) {
      assertTrue(result.next());
      assertEquals("{\"a\":null}", result.getString(1));
      assertTrue(result.next());
      assertTrue(jsonOffsetText(result.getString(1), "10:00:00.000"), result.getString(1));
      assertTrue(result.next());
      assertTrue(jsonOffsetText(result.getString(1), "10:00:00.500"), result.getString(1));
      assertFalse(result.next());
    }
  }

  /**
   * Derived window columns over CURRENT_TIME keep the native shortest form like
   * the direct cast: the keyword declaration carries the native-precision marker
   * instead of the nine-digit default, so LAG and FIRST_VALUE over CURRENT_TIME
   * print the value-driven digits with the session offset in one statement, and
   * JSON_OBJECT renders the same width as the character text (ISO/IEC 9075-2 6.13
   * GR 11 d). The first LAG row is SQL NULL in character text and a JSON null
   * value.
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
  void derivedWindowOverCurrentTimeMatchesDirectCast(boolean predicate, boolean projection) throws Exception {
    for (String sql : List.of(
        "SELECT CAST(CURRENT_TIME AS VARCHAR(40)), CAST(x AS VARCHAR(40))"
            + " FROM (SELECT id, LAG(CURRENT_TIME) OVER (ORDER BY id) AS x FROM clocks) d ORDER BY id",
        "SELECT CAST(CURRENT_TIME AS VARCHAR(40)), CAST(x AS VARCHAR(40))"
            + " FROM (SELECT id, FIRST_VALUE(CURRENT_TIME) OVER (ORDER BY id) AS x FROM clocks) d ORDER BY id")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        int compared = 0;
        while (result.next()) {
          String direct = result.getString(1);
          String derived = result.getString(2);
          if (derived != null) {
            assertEquals(direct, derived, sql);
            compared++;
          }
        }
        assertTrue(compared > 0, sql);
      }
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT JSON_OBJECT('a' VALUE CURRENT_TIME),"
            + " JSON_OBJECT('a' VALUE x) FROM (SELECT id, LAG(CURRENT_TIME) OVER (ORDER BY id) AS x FROM clocks) d"
            + " ORDER BY id")) {
      assertTrue(result.next());
      assertEquals("{\"a\":null}", result.getString(2));
      while (result.next()) {
        assertEquals(result.getString(1), result.getString(2));
      }
      assertFalse(result.next());
    }
  }

  /**
   * JSON uses one offset style for a whole document: in a UTC session a declared
   * TIME(3) WITH TIME ZONE cast and CURRENT_TIME both end in Z, while the
   * character text of the same cast keeps the SQL literal offset +00:00.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void jsonOffsetTimesShareOneStyleInUtcSession() throws Exception {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
          var statement = connection.createStatement();
          var result = statement
              .executeQuery("SELECT JSON_ARRAY(CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE), CURRENT_TIME),"
                  + " CAST(CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE) AS VARCHAR(40))")) {
        assertTrue(result.next());
        assertTrue(result.getString(1).matches("\\[\"12:00:00\\.500Z\",\"\\d{2}:\\d{2}:\\d{2}(\\.\\d+)?Z\"\\]"),
            result.getString(1));
        assertEquals("12:00:00.500+00:00", result.getString(2));
      }
    } finally {
      TimeZone.setDefault(original);
    }
  }

  /**
   * A set operation between TIME and TIME WITH TIME ZONE branches keeps the
   * widest declared precision of the two casts (ISO/IEC 9075-2 9.5 SR 3 e): the
   * merge reads each branch's declared schema, so a TIME(1) cast paired with a
   * TIME(0) WITH TIME ZONE cast prints one fraction digit in either branch order
   * and two TIME(0) casts print none.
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
  void setOperationOffsetTimeMergeKeepsDeclaredPrecisions(boolean predicate, boolean projection) throws Exception {
    Pattern one = Pattern.compile("\\d{2}:00:00\\.0[+-]\\d{2}:\\d{2}");
    Pattern zero = Pattern.compile("\\d{2}:00:00[+-]\\d{2}:\\d{2}");
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '10:00:00' AS TIME(1)) AS x"
            + " UNION ALL SELECT CAST(TIME '11:00:00' AS TIME(0) WITH TIME ZONE)) d",
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '11:00:00' AS TIME(0) WITH TIME ZONE) AS x"
            + " UNION ALL SELECT CAST(TIME '10:00:00' AS TIME(1))) d",
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '10:00:00' AS TIME(0)) AS x"
            + " UNION ALL SELECT CAST(TIME '11:00:00' AS TIME(0) WITH TIME ZONE)) d",
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '11:00:00' AS TIME(0) WITH TIME ZONE) AS x"
            + " UNION ALL SELECT CAST(TIME '10:00:00' AS TIME(0))) d")) {
      Pattern expected = sql.contains("TIME(1)") ? one : zero;
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(2, texts.size(), sql);
        assertTrue(texts.stream().allMatch(text -> text != null && expected.matcher(text).matches()),
            sql + " => " + texts);
        assertTrue(texts.stream().anyMatch(text -> text.startsWith("10:00:00")), sql + " => " + texts);
        assertTrue(texts.stream().anyMatch(text -> text.startsWith("11:00:00")), sql + " => " + texts);
      }
    }
  }

  /**
   * A time literal and CURRENT_TIME merge into the offset family without
   * inventing digits: the literal declares its text fraction (none here) and
   * CURRENT_TIME contributes no declaration, so both rows print whole seconds
   * with the session offset, and JSON_ARRAY renders the same width (ISO/IEC
   * 9075-2 9.5 SR 3 e; 6.13 GR 11 d).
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
  void setOperationLiteralWithCurrentTimePrintsWholeSeconds(boolean predicate, boolean projection) throws Exception {
    Pattern wholeSeconds = Pattern.compile("\\d{2}:\\d{2}:\\d{2}[+-]\\d{2}:\\d{2}");
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT TIME '10:00:00' AS x UNION ALL SELECT CURRENT_TIME) d",
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CURRENT_TIME AS x UNION ALL SELECT TIME '10:00:00') d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(2, texts.size(), sql);
        assertTrue(texts.stream().allMatch(text -> text != null && wholeSeconds.matcher(text).matches()),
            sql + " => " + texts);
        assertTrue(texts.stream().anyMatch(text -> text.startsWith("10:00:00")), sql + " => " + texts);
      }
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT JSON_ARRAY(x) FROM (SELECT TIME '10:00:00' AS x UNION ALL SELECT CURRENT_TIME) d")) {
      List<String> jsons = new ArrayList<>();
      while (result.next()) {
        jsons.add(result.getString(1));
      }
      assertEquals(2, jsons.size());
      assertTrue(jsons.stream().allMatch(json -> json.matches("\\[\"\\d{2}:\\d{2}:\\d{2}(Z|[+-]\\d{2}:\\d{2})\"\\]")),
          jsons.toString());
      assertTrue(jsons.stream().anyMatch(json -> json.matches("\\[\"10:00:00(Z|[+-]\\d{2}:\\d{2})\"\\]")),
          jsons.toString());
    }
  }

  /**
   * LOCALTIME merged with a known-precision TIME WITH TIME ZONE cast takes the
   * cast's declared precision: the native-precision side contributes no digits
   * (ISO/IEC 9075-2 6.32 SR 2 b; 6.1 SR 34), so a TIME(0) WITH TIME ZONE partner
   * prints whole seconds with the session offset in either branch order. With
   * CURRENT_TIME, which declares no precision either, both rows keep the shortest
   * valid native form like the set operation baseline.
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
  void setOperationWithLocaltimeFollowsKnownSidePrecision(boolean predicate, boolean projection) throws Exception {
    Pattern wholeSeconds = Pattern.compile("\\d{2}:\\d{2}:\\d{2}[+-]\\d{2}:\\d{2}");
    Pattern nativeForm = Pattern.compile("\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?[+-]\\d{2}:\\d{2}");
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT LOCALTIME AS x"
            + " UNION ALL SELECT CAST(TIME '10:00:00' AS TIME(0) WITH TIME ZONE)) d",
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CAST(TIME '10:00:00' AS TIME(0) WITH TIME ZONE) AS x"
            + " UNION ALL SELECT LOCALTIME) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(2, texts.size(), sql);
        assertTrue(texts.stream().allMatch(text -> text != null && wholeSeconds.matcher(text).matches()),
            sql + " => " + texts);
        assertTrue(texts.stream().anyMatch(text -> text.startsWith("10:00:00")), sql + " => " + texts);
      }
    }
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT LOCALTIME AS x UNION ALL SELECT CURRENT_TIME) d",
        "SELECT CAST(x AS VARCHAR(40)) FROM (SELECT CURRENT_TIME AS x UNION ALL SELECT LOCALTIME) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(2, texts.size(), sql);
        assertTrue(texts.stream().allMatch(text -> text != null && nativeForm.matcher(text).matches()),
            sql + " => " + texts);
      }
    }
  }

  /**
   * A conditional mixing LOCALTIME with a TIME WITH TIME ZONE branch follows the
   * same known-side rule as the set operations: a cast declaring a precision wins
   * and the native-precision LOCALTIME marker is dropped, so the character text
   * and JSON_ARRAY print exactly the declared digits in either branch order. With
   * CURRENT_TIME, which declares no precision, the conditional keeps the shortest
   * valid native form like the set operation baseline.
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
  void conditionalWithLocaltimeFollowsKnownSidePrecision(boolean predicate, boolean projection) throws Exception {
    Pattern wholeSeconds = Pattern.compile("\\d{2}:\\d{2}:\\d{2}[+-]\\d{2}:\\d{2}");
    Pattern three = Pattern.compile("\\d{2}:\\d{2}:\\d{2}\\.\\d{3}[+-]\\d{2}:\\d{2}");
    Pattern nativeForm = Pattern.compile("\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?[+-]\\d{2}:\\d{2}");
    for (String sql : List.of(
        "SELECT CAST(CASE WHEN id = 1 THEN LOCALTIME"
            + " ELSE CAST(TIME '10:00:00' AS TIME(0) WITH TIME ZONE) END AS VARCHAR(40)) FROM clocks",
        "SELECT CAST(CASE WHEN id = 1 THEN CAST(TIME '10:00:00' AS TIME(0) WITH TIME ZONE)"
            + " ELSE LOCALTIME END AS VARCHAR(40)) FROM clocks",
        "SELECT CAST(CASE WHEN id = 1 THEN LOCALTIME"
            + " ELSE CAST(TIME '10:00:00' AS TIME(3) WITH TIME ZONE) END AS VARCHAR(40)) FROM clocks",
        "SELECT CAST(CASE WHEN id = 1 THEN CAST(TIME '10:00:00' AS TIME(3) WITH TIME ZONE)"
            + " ELSE LOCALTIME END AS VARCHAR(40)) FROM clocks")) {
      Pattern expected = sql.contains("TIME(0)") ? wholeSeconds : three;
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(3, texts.size(), sql);
        assertTrue(texts.stream().allMatch(text -> text != null && expected.matcher(text).matches()),
            sql + " => " + texts);
      }
    }
    for (String sql : List.of(
        "SELECT CAST(CASE WHEN id = 1 THEN LOCALTIME ELSE CURRENT_TIME END AS VARCHAR(40)) FROM clocks",
        "SELECT CAST(CASE WHEN id = 1 THEN CURRENT_TIME ELSE LOCALTIME END AS VARCHAR(40)) FROM clocks")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(3, texts.size(), sql);
        assertTrue(texts.stream().allMatch(text -> text != null && nativeForm.matcher(text).matches()),
            sql + " => " + texts);
      }
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT JSON_ARRAY(CASE WHEN id = 1 THEN LOCALTIME"
            + " ELSE CAST(TIME '10:00:00' AS TIME(0) WITH TIME ZONE) END) FROM clocks")) {
      List<String> jsons = new ArrayList<>();
      while (result.next()) {
        jsons.add(result.getString(1));
      }
      assertEquals(3, jsons.size());
      assertTrue(jsons.stream().allMatch(json -> json.matches("\\[\"\\d{2}:\\d{2}:\\d{2}(Z|[+-]\\d{2}:\\d{2})\"\\]")),
          jsons.toString());
    }
  }

  /**
   * A WHERE predicate comparing a stored string with a folded TIME-to-character
   * cast agrees with the row-evaluation route in every pushdown setting: the fold
   * fixes the fraction digit count from the operand's declared schema (ISO/IEC
   * 9075-2 6.13 GR 11 d), so the folded text matches the same stored rows the
   * unfolded comparison finds.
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
  void foldedTimeCastPredicateMatchesStoredText(boolean predicate, boolean projection) throws Exception {
    String[] queries = {
        "SELECT id FROM clocktext WHERE s = CAST(TIME '10:00:00.500' AS VARCHAR)",
        "SELECT id FROM clocktext WHERE s = CAST(CAST(TIME '10:00:00' AS TIME(3)) AS VARCHAR)",
        "SELECT id FROM clocktext WHERE s IN (CAST(TIME '10:00:00.000' AS VARCHAR),"
            + " CAST(TIME '10:00:00.250' AS VARCHAR))"
    };
    List<List<Integer>> expected = List.of(List.of(2), List.of(1), List.of(1, 3));
    for (int i = 0; i < queries.length; i++) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(queries[i])) {
        List<Integer> ids = new ArrayList<>();
        while (result.next()) {
          ids.add(result.getInt(1));
        }
        ids.sort(Integer::compareTo);
        assertEquals(expected.get(i), ids, queries[i]);
      }
    }
  }

  /**
   * A set operation between a declared TIME cast and a conditional over a
   * time-micros column keeps the widest declared precision (ISO/IEC 9075-2 9.5 SR
   * 3 e; 6.13 GR 11 d): each branch's own statement resolves the conditional's
   * column, so the microsecond storage precision wins over the literal fraction
   * and every row prints six fraction digits. CURRENT_TIME keeps the same
   * six-digit width with the session offset; rows are separated by a tag column
   * so a wall-clock row cannot collide with the stored rows.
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
  void setOperationConditionalOverMicrosColumnKeepsStoragePrecision(boolean predicate, boolean projection)
      throws Exception {
    Pattern six = Pattern.compile("\\d{2}:00:00\\.\\d{6}");
    List<String> stored = List.of("10:00:00.000000", "10:00:00.250000", "10:00:00.500000");
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR) FROM (SELECT CAST(TIME '09:00:00' AS TIME(0)) AS x FROM clocks"
            + " UNION ALL SELECT COALESCE(u, TIME '10:00:00.1') FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT COALESCE(u, TIME '10:00:00.1') AS x FROM clocks"
            + " UNION ALL SELECT CAST(TIME '09:00:00' AS TIME(0)) FROM clocks) d")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(6, texts.size(), sql);
        assertTrue(texts.stream().allMatch(text -> text != null && six.matcher(text).matches()), sql + " => " + texts);
        assertEquals(3, texts.stream().filter("09:00:00.000000"::equals).count(), sql);
        assertEquals(stored, texts.stream().filter(text -> !"09:00:00.000000".equals(text)).sorted().toList(), sql);
      }
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CAST(x AS VARCHAR), tag FROM (SELECT CURRENT_TIME AS x,"
            + " 'current' AS tag UNION ALL SELECT COALESCE(u, TIME '10:00:00.1'), 'stored' FROM clocks) d")) {
      List<String> wall = new ArrayList<>();
      List<String> storedTexts = new ArrayList<>();
      while (result.next()) {
        if (Objects.equals("current", result.getString(2))) {
          wall.add(result.getString(1));
        } else {
          storedTexts.add(result.getString(1));
        }
      }
      assertEquals(1, wall.size());
      assertTrue(wall.get(0) != null && wall.get(0).matches("\\d{2}:\\d{2}:\\d{2}\\.\\d{6}[+-]\\d{2}:\\d{2}"),
          wall.toString());
      assertEquals(3, storedTexts.size());
      assertTrue(
          storedTexts.stream()
              .allMatch(text -> text != null && text.matches("10:00:00\\.(?:000000|250000|500000)[+-]\\d{2}:\\d{2}")),
          storedTexts.toString());
    }
    try (var connection = connection(predicate, projection);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT CAST(x AS VARCHAR) FROM (SELECT CASE WHEN id = 1 THEN u ELSE u END AS x FROM clocks"
                + " UNION ALL SELECT TIME '10:00:00.1') d")) {
      List<String> texts = new ArrayList<>();
      while (result.next()) {
        texts.add(result.getString(1));
      }
      assertEquals(4, texts.size());
      assertTrue(texts.stream().allMatch(text -> text != null && six.matcher(text).matches()), texts.toString());
      assertEquals(List.of("10:00:00.000000", "10:00:00.100000", "10:00:00.250000", "10:00:00.500000"),
          texts.stream().sorted().toList());
    }
  }

  /**
   * A derived conditional over a time-micros column keeps the column's storage
   * precision (ISO/IEC 9075-2 6.13 GR 11 d): value inference cannot recover the
   * microseconds, so the derived column carries the declaration's storage
   * precision and prints six fraction digits like the direct route, for COALESCE
   * and CASE conditionals and the plain column alike.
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
  void derivedConditionalOverMicrosColumnKeepsStoragePrecision(boolean predicate, boolean projection) throws Exception {
    List<String> stored = List.of("10:00:00.000000", "10:00:00.250000", "10:00:00.500000");
    for (String sql : List.of(
        "SELECT CAST(x AS VARCHAR) FROM (SELECT COALESCE(u, TIME '10:00:00.1') AS x FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT COALESCE(u, u) AS x FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT CASE WHEN id = 1 THEN u ELSE u END AS x FROM clocks) d",
        "SELECT CAST(x AS VARCHAR) FROM (SELECT u AS x FROM clocks) d",
        "SELECT CAST(COALESCE(u, TIME '10:00:00.1') AS VARCHAR) FROM clocks",
        "SELECT CAST(CASE WHEN id = 1 THEN u ELSE u END AS VARCHAR) FROM clocks")) {
      try (var connection = connection(predicate, projection);
          var statement = connection.createStatement();
          var result = statement.executeQuery(sql)) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(stored, texts.stream().sorted().toList(), sql);
      }
    }
  }

  /**
   * A stored LOCAL_TIME descriptor column fixes the value representation rather
   * than the text width, so its CAST text and derived conditionals keep the
   * value's own digits per ISO/IEC 9075-2 6.13 GR 11 d): the nine-digit fraction
   * survives a COALESCE or CASE against a TIME(0) cast, a whole-second value
   * stays unpadded when the descriptor branch wins, and a set operation keeps the
   * value-driven digits of both branches (#732 review).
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
  void localTimeDescriptorTextKeepsStoredDigits(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      assertTextRows(connection, "SELECT CAST(l AS VARCHAR(40)) FROM locs ORDER BY id",
          List.of("10:00:00.123456789", "11:00:00"));
      assertTextRows(connection,
          "SELECT CAST(COALESCE(l, CAST(TIME '12:00:00' AS TIME(0))) AS VARCHAR(40)) FROM locs WHERE id = 1",
          List.of("10:00:00.123456789"));
      assertTextRows(connection,
          "SELECT CAST(COALESCE(CAST(TIME '12:00:00' AS TIME(0)), l) AS VARCHAR(40)) FROM locs WHERE id = 1",
          List.of("12:00:00"));
      assertTextRows(connection,
          "SELECT CAST(CASE WHEN id = 1 THEN l ELSE CAST(TIME '12:00:00' AS TIME(0)) END AS VARCHAR(40))"
              + " FROM locs WHERE id = 1",
          List.of("10:00:00.123456789"));
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT CAST(x AS VARCHAR(40)) FROM (SELECT l AS x FROM locs"
              + " WHERE id = 1 UNION ALL SELECT CAST(TIME '12:00:00.5' AS TIME(3))) d")) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(List.of("10:00:00.123456789", "12:00:00.5"), texts.stream().sorted().toList());
      }
    }
  }

  /**
   * A stored OFFSET_TIME descriptor column keeps its stored digits through every
   * derived route - direct cast, COALESCE, CASE, JSON and set operation - because
   * a branch fixing no digit count makes the combined digit count unknown instead
   * of counting zero digits, per ISO/IEC 9075-2 6.13 GR 11 d) (#732 review). The
   * declared-precision literal branch prints its value's own digits with the
   * session offset.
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
  void offsetTimeDescriptorDerivedTextKeepsStoredDigits(boolean predicate, boolean projection) throws Exception {
    try (var connection = connection(predicate, projection)) {
      assertTextRows(connection, "SELECT CAST(o AS VARCHAR(40)) FROM offs", List.of("10:00:00.123456+02:00"));
      assertTextRows(connection, "SELECT CAST(COALESCE(o, TIME '12:00:00.5') AS VARCHAR(40)) FROM offs",
          List.of("10:00:00.123456+02:00"));
      assertTextRows(connection,
          "SELECT CAST(CASE WHEN id = 1 THEN o ELSE CAST(TIME '12:00:00' AS TIME WITH TIME ZONE) END"
              + " AS VARCHAR(40)) FROM offs",
          List.of("10:00:00.123456+02:00"));
      assertTextRows(connection,
          "SELECT JSON_ARRAY(COALESCE(o, CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE))) FROM offs",
          List.of("[\"10:00:00.123456+02:00\"]"));
      try (var statement = connection.createStatement();
          var result = statement.executeQuery("SELECT CAST(x AS VARCHAR(40)) FROM (SELECT o AS x FROM offs"
              + " UNION ALL SELECT CAST(TIME '12:00:00.5' AS TIME(3) WITH TIME ZONE)) d")) {
        List<String> texts = new ArrayList<>();
        while (result.next()) {
          texts.add(result.getString(1));
        }
        assertEquals(2, texts.size());
        assertTrue(texts.contains("10:00:00.123456+02:00"), texts.toString());
        assertTrue(texts.stream().anyMatch(text -> offsetText(text, "12:00:00.5")), texts.toString());
      }
    }
  }

  /**
   * A set operation between two native-precision LOCALTIME branches keeps one
   * text width: the merged declaration fixes no digits, so the raw column text,
   * the character cast and the JSON array all print the value's own digits
   * instead of padding to the merged physical unit's width (ISO/IEC 9075-2 6.13
   * GR 11 d), restoring the behavior a round-14 merge regression broke (#537,
   * #732 review). Window, aggregate and bare keyword branches are covered.
   * LOCALTIME has one value per statement and the padding regression only shows
   * when the clock value carries fewer than six fraction digits; each query here
   * runs as its own statement with its own value, so on a microsecond-resolution
   * clock the detection chance is about ten percent per statement (a
   * millisecond-resolution clock keeps every value at three digits or fewer and
   * always exposes the regression), making this end-to-end test a probabilistic
   * guard only (#732 review). The deterministic guard is
   * TemporalDeclarationMergeTest.nativeSidesMergeWithoutFixedDigits, which pins
   * the merged declaration directly; do not treat this test as sufficient
   * coverage of the merge rule.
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
  void nativeTimeUnionBranchesKeepOneTextWidth(boolean predicate, boolean projection) throws Exception {
    List<String> queries = List.of(
        "SELECT x, CAST(x AS VARCHAR(40)), JSON_ARRAY(x) FROM (SELECT LAG(LOCALTIME) OVER (ORDER BY id) AS x"
            + " FROM clocks UNION ALL SELECT LAG(LOCALTIME) OVER (ORDER BY id) FROM clocks) d WHERE x IS NOT NULL",
        "SELECT x, CAST(x AS VARCHAR(40)), JSON_ARRAY(x) FROM (SELECT MAX(LOCALTIME) AS x FROM clocks"
            + " UNION ALL SELECT MIN(LOCALTIME) FROM clocks) d",
        "SELECT x, CAST(x AS VARCHAR(40)), JSON_ARRAY(x) FROM (SELECT LOCALTIME AS x FROM clocks"
            + " UNION ALL SELECT LOCALTIME FROM clocks) d");
    try (var connection = connection(predicate, projection)) {
      for (String sql : queries) {
        try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
          int rows = 0;
          while (result.next()) {
            rows++;
            String raw = result.getString(1);
            assertEquals(raw, result.getString(2), sql);
            assertEquals("[\"" + raw + "\"]", result.getString(3), sql);
          }
          assertTrue(rows >= 2, sql + " => " + rows);
        }
      }
    }
  }

  /**
   * Runs one query and compares its first column with the expected text rows in
   * result order.
   *
   * @param connection
   *          open test connection
   * @param sql
   *          query whose first-column text is compared
   * @param expected
   *          expected text rows in result order
   * @throws Exception
   *           if a query fails
   */
  private void assertTextRows(Connection connection, String sql, List<String> expected) throws Exception {
    try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
      List<String> texts = new ArrayList<>();
      while (result.next()) {
        texts.add(result.getString(1));
      }
      assertEquals(expected, texts, sql);
    }
  }

  /**
   * Tests whether text is the expected TIME WITH TIME ZONE literal carrying any
   * session offset.
   *
   * @param text
   *          rendered text, possibly null
   * @param time
   *          expected clock and fraction, for example {@code 12:00:00.500}
   * @return whether the text matches the expected time followed by an offset
   */
  private static boolean offsetText(String text, String time) {
    return text != null && text.matches(Pattern.quote(time) + "[+-]\\d{2}:\\d{2}");
  }

  /**
   * Tests whether a one-key JSON object holds the expected TIME WITH TIME ZONE
   * text in the single JSON offset style: Z for a zero offset and ±HH:MM
   * otherwise, so the assertion works in any session zone.
   *
   * @param json
   *          rendered JSON object, possibly null
   * @param time
   *          expected clock and fraction, for example {@code 12:00:00.500}
   * @return whether the object matches the expected time with a JSON offset
   */
  private static boolean jsonOffsetText(String json, String time) {
    return json != null && json.matches("\\{\"[a-z]\":\"" + Pattern.quote(time) + "(Z|[+-]\\d{2}:\\d{2})\"\\}");
  }

  /**
   * TIMESTAMP literal text rendering is untouched by the TIME fraction fix.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  void timestampTextStaysUnchanged() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement.executeQuery("SELECT CAST(TIMESTAMP '2024-01-01 12:00:00.5' AS VARCHAR)")) {
      assertTrue(result.next());
      assertEquals("2024-01-01 12:00:00.5", result.getString(1));
      assertFalse(result.next());
    }
  }

  /**
   * A TIMESTAMP(3) source with a zero fraction must print three fraction digits
   * under ISO/IEC 9075-2 6.13 GR 11 d, but the text currently passes through
   * java.sql.Timestamp.toString(); tracked in #534.
   *
   * @throws Exception
   *           if a query fails
   */
  @Test
  @Disabled("#534")
  void timestampZeroFractionPrintsDeclaredPrecision() throws Exception {
    try (var connection = DriverManager.getConnection("jdbc:jparq:" + directory);
        var statement = connection.createStatement();
        var result = statement
            .executeQuery("SELECT CAST(CAST(TIMESTAMP '2024-01-01 12:00:00' AS TIMESTAMP(3)) AS VARCHAR)")) {
      assertTrue(result.next());
      assertEquals("2024-01-01 12:00:00.000", result.getString(1));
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
   * Writes the fixture rows as a Parquet file named clocks.parquet.
   *
   * @param schema
   *          table schema
   * @param rows
   *          stored field values
   * @throws Exception
   *           if writing fails
   */
  private void write(Schema schema, List<? extends List<?>> rows) throws Exception {
    write(schema, rows, "clocks.parquet");
  }

  /**
   * Writes the fixture rows as a Parquet file.
   *
   * @param schema
   *          table schema
   * @param rows
   *          stored field values
   * @param fileName
   *          file name inside the fixture directory
   * @throws Exception
   *           if writing fails
   */
  private void write(Schema schema, List<? extends List<?>> rows, String fileName) throws Exception {
    var path = new org.apache.hadoop.fs.Path(directory.resolve(fileName).toUri());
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