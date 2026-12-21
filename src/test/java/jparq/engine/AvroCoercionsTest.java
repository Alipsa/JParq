package jparq.engine;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.JDBCType;
import java.sql.SQLDataException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import se.alipsa.jparq.engine.AvroCoercions;
import se.alipsa.jparq.engine.Identifier;
import se.alipsa.jparq.engine.SqlComparisons;
import se.alipsa.jparq.engine.SqlExceptions;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;

/** Unit tests for {@link AvroCoercions}. */
class AvroCoercionsTest {

  /**
   * A single-field interval cannot become a number during comparison coercion.
   */
  @Test
  void numericCoercionPreservesIntervalTypes() {
    TemporalInterval interval = TemporalInterval.parse("7", "DAY");
    for (Schema schema : java.util.List.of(Schema.create(Schema.Type.INT), Schema.create(Schema.Type.LONG),
        Schema.create(Schema.Type.FLOAT), Schema.create(Schema.Type.DOUBLE),
        LogicalTypes.decimal(10, 0).addToSchema(Schema.create(Schema.Type.BYTES)))) {
      Object coerced = AvroCoercions.coerceLiteral(interval, schema);
      assertSame(interval, coerced);
      var failure = assertThrows(IllegalArgumentException.class, () -> SqlComparisons.typedCompare(29L, coerced));
      assertEquals("42000", SqlExceptions.findSqlStateFailure(failure).getSQLState());
    }
  }

  /**
   * Rejects text coercion and temporal fallback text without losing provenance.
   */
  @Test
  void coercionCannotStringifyTemporalDifferences() {
    TemporalInterval difference = TemporalInterval.between(LocalDateTime.of(2024, 1, 1, 0, 0),
        LocalDateTime.of(2024, 1, 2, 0, 0));
    Schema text = Schema.create(Schema.Type.STRING);
    Schema enumeration = Schema.createEnum("text_value", null, null, java.util.List.of("A"));
    Schema date = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    Schema timestamp = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    for (Schema schema : java.util.List.of(text, enumeration, date, timestamp,
        Schema.createUnion(Schema.create(Schema.Type.NULL), text))) {
      var failure = assertThrows(IllegalArgumentException.class, () -> AvroCoercions.coerceLiteral(difference, schema));
      var classified = SqlExceptions.findSqlStateFailure(failure);
      assertInstanceOf(java.sql.SQLSyntaxErrorException.class, classified);
      assertEquals("42000", classified.getSQLState());
      assertNull(AvroCoercions.coerceLiteral(null, schema));
    }
    assertEquals("42", AvroCoercions.coerceLiteral(42, text));
  }

  /**
   * Converts stored TIME logical values to JDBC Time retaining milliseconds.
   */
  @Test
  void unwrapsTimeLogicalTypes() {
    Schema millis = LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
    Schema micros = LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG));
    var expected = java.sql.Time.valueOf("23:59:59");
    expected.setTime(expected.getTime() + 999);
    assertEquals(expected, AvroCoercions.unwrap(86_399_999, millis));
    assertEquals(expected, AvroCoercions.unwrap(86_399_999_999L, micros));
    assertSame(expected, AvroCoercions.unwrap(expected, millis));
    assertSame(expected, AvroCoercions.unwrap(expected, micros));
    assertEquals(java.sql.Time.valueOf("00:00:00"), AvroCoercions.unwrap(0, millis));
    assertNull(AvroCoercions.unwrap(null, micros));
  }

  /**
   * Ensures negative epochs use floor division and local timestamps retain their
   * wall clock.
   */
  @Test
  void unwrapsAllTimestampPrecisionsBeforeTheEpoch() {
    var previous = java.util.TimeZone.getDefault();
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/New_York"));
    try {
      for (String precision : java.util.List.of("millis", "micros", "nanos")) {
        for (boolean local : new boolean[]{
            true, false
        }) {
          Schema timestamp = Schema.create(Schema.Type.LONG);
          timestamp.addProp("logicalType", (local ? "local-" : "") + "timestamp-" + precision);
          long nanos = precision.equals("millis") ? 1_000_000L : precision.equals("micros") ? 1000L : 1L;
          var instant = java.time.Instant.ofEpochSecond(0, -nanos);
          Timestamp expected = local
              ? Timestamp.valueOf(java.time.LocalDateTime.ofInstant(instant, java.time.ZoneOffset.UTC))
              : Timestamp.from(instant);
          assertEquals(expected, AvroCoercions.unwrap(-1L, timestamp));
          Schema arraySchema = Schema.createArray(timestamp);
          Object[] decoded = assertInstanceOf(Object[].class, AvroCoercions.unwrap(new Object[]{
              -1L, null
          }, arraySchema));
          assertArrayEquals(new Object[]{
              expected, null
          }, decoded);
          assertArrayEquals(decoded, assertInstanceOf(Object[].class, AvroCoercions.unwrap(decoded, arraySchema)));
          assertEquals(expected, AvroCoercions.coerceLiteral(expected.toString(), timestamp));
        }
      }
    } finally {
      java.util.TimeZone.setDefault(previous);
    }
  }

  /**
   * Tests the half-float decoder for signs, subnormal values, infinities, and
   * NaN.
   */
  @Test
  void unwrapsFloat16SpecialValues() {
    Schema half = SchemaBuilder.fixed("half").size(2);
    half.addProp("jparq.logicalType", "float16");
    for (short bits : new short[]{
        0, 1, (short) 0xbe00, 0x7c00, (short) 0xfc00, 0x7e00
    }) {
      var value = new GenericData.Fixed(half, new byte[]{
          (byte) bits, (byte) (bits >>> 8)
      });
      assertEquals(Float.float16ToFloat(bits), AvroCoercions.unwrap(value, half));
    }
  }

  @Test
  void coercesLiteralsForDatesAndTimestamps() {
    Schema dateSchema = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    Object date = AvroCoercions.coerceLiteral("2024-02-03", dateSchema);
    assertEquals(Date.valueOf(LocalDate.of(2024, 2, 3)), date);

    Schema tsSchema = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    Object timestamp = AvroCoercions.coerceLiteral("2024-02-03 10:11:12", tsSchema);
    assertEquals(Timestamp.valueOf("2024-02-03 10:11:12"), timestamp);
  }

  @Test
  void unwrapsBinaryValuesRespectingPreferences() {
    Schema utf8Bytes = Schema.create(Schema.Type.BYTES);
    utf8Bytes.addProp("convertedType", "UTF8");
    assertEquals("hello", AvroCoercions.unwrap("hello".getBytes(), utf8Bytes));

    Schema binaryPreferred = Schema.create(Schema.Type.BYTES);
    binaryPreferred.addProp("jparq.binary", true);
    Object binary = AvroCoercions.unwrap(ByteBuffer.wrap("hi".getBytes()), binaryPreferred);
    assertTrue(binary instanceof byte[]);
    assertEquals("hi", new String((byte[]) binary));
  }

  /** Keeps UTF-8 array elements binary when the element schema requests it. */
  @Test
  void unwrapsBinaryArrayElementsRespectingPreferences() {
    Schema element = Schema.create(Schema.Type.BYTES);
    element.addProp("jparq.binary", true);
    byte[] expected = "abc".getBytes(StandardCharsets.UTF_8);
    Object[] decoded = assertInstanceOf(Object[].class, AvroCoercions.unwrap(new Object[]{
        ByteBuffer.wrap(expected)
    }, Schema.createArray(element)));
    assertEquals(1, decoded.length);
    assertArrayEquals(expected, assertInstanceOf(byte[].class, decoded[0]));
  }

  @Test
  void unwrapsDecimalsFromBytesAndFixed() {
    Schema decimalBytes = LogicalTypes.decimal(4, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    byte[] value = new BigDecimal("12.34").unscaledValue().toByteArray();
    assertEquals(new BigDecimal("12.34"), AvroCoercions.unwrap(ByteBuffer.wrap(value), decimalBytes));

    Schema fixedSchema = SchemaBuilder.fixed("dec").size(4);
    LogicalTypes.decimal(4, 2).addToSchema(fixedSchema);
    GenericData.Fixed fixed = new GenericData.Fixed(fixedSchema, value);
    assertEquals(new BigDecimal("12.34"), AvroCoercions.unwrap(fixed, fixedSchema));
  }

  /**
   * Decodes logical array elements across containers without changing storage
   * values.
   */
  @Test
  void unwrapsLogicalArrayContainersWithoutMutatingStorage() {
    Schema date = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    Schema decimal = LogicalTypes.decimal(4, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    Schema fixed = LogicalTypes.decimal(4, 2).addToSchema(SchemaBuilder.fixed("array_decimal").size(4));
    ByteBuffer bytes = ByteBuffer.wrap(new BigDecimal("12.34").unscaledValue().toByteArray());
    Object[] stored = {
        1, bytes, new GenericData.Fixed(fixed, new byte[]{
            0, 0, 4, (byte) 210
        })
    };
    Object[] expected = {
        Date.valueOf("1970-01-02"), new BigDecimal("12.34"), new BigDecimal("12.34")
    };
    var schemas = java.util.List.of(date, decimal, fixed);
    for (int index = 0; index < schemas.size(); index++) {
      Schema array = Schema.createArray(Schema.createUnion(Schema.create(Schema.Type.NULL), schemas.get(index)));
      Object[] raw = {
          stored[index], null
      };
      var values = java.util.Arrays.asList(raw);
      Object[] typed = switch (index) {
        case 0 -> new Integer[]{
            1, null
          };
        case 1 -> new ByteBuffer[]{
            bytes, null
          };
        case 2 -> new GenericData.Fixed[]{
            (GenericData.Fixed) stored[index], null
          };
        default -> throw new IllegalArgumentException("Unexpected logical type index " + index);
      };
      for (Object container : java.util.List.of(raw, typed, values, new GenericData.Array<>(array, values))) {
        Object[] decoded = assertInstanceOf(Object[].class, AvroCoercions.unwrap(container, array));
        assertArrayEquals(new Object[]{
            expected[index], null
        }, decoded);
        assertArrayEquals(decoded, assertInstanceOf(Object[].class, AvroCoercions.unwrap(decoded, array)));
      }
      assertSame(stored[index], raw[0]);
    }
    assertEquals(0, bytes.position());
  }

  @Test
  void resolvesColumnsCaseInsensitively() {
    Schema recordSchema = SchemaBuilder.record("Rec").fields().name("Name").type().stringType().noDefault()
        .name("value").type().intType().noDefault().endRecord();
    GenericRecord record = new GenericData.Record(recordSchema);
    record.put("Name", "Ada");
    record.put("value", 7);

    Map<String, Schema> fieldSchemas = new HashMap<>();
    fieldSchemas.put("Name", Schema.create(Schema.Type.STRING));
    fieldSchemas.put("value", Schema.create(Schema.Type.INT));

    Map<String, String> caseInsensitive = new HashMap<>();
    caseInsensitive.put(Identifier.lookupKey("Name"), "Name");
    caseInsensitive.put(Identifier.lookupKey("value"), "value");

    assertEquals("Ada", AvroCoercions.resolveColumnValue("name", record, fieldSchemas, caseInsensitive));
    assertEquals(7, AvroCoercions.resolveColumnValue("value", record, fieldSchemas, caseInsensitive));
    assertNull(AvroCoercions.resolveColumnValue("missing", record, fieldSchemas, caseInsensitive));
  }

  @Test
  void unwrapsArraysAndRecords() {
    Schema arraySchema = Schema.createArray(Schema.create(Schema.Type.STRING));
    GenericData.Array<String> avroArray = new GenericData.Array<>(arraySchema, java.util.List.of("a", "b"));
    Object arrayResult = AvroCoercions.unwrap(avroArray, arraySchema);
    assertTrue(arrayResult instanceof Object[]);
    assertArrayEquals(new Object[]{
        "a", "b"
    }, (Object[]) arrayResult);

    Schema recordSchema = SchemaBuilder.record("R").fields().name("x").type().stringType().noDefault().endRecord();
    GenericRecord record = new GenericData.Record(recordSchema);
    record.put("x", "value");
    assertTrue(AvroCoercions.unwrap(record, recordSchema).toString().toLowerCase(Locale.ROOT).contains("value"));
  }

  /**
   * Decodes logical map values without mutating the input map, preserving string
   * keys, NULL values, nested records, and nested containers.
   */
  @Test
  void unwrapsLogicalMapValuesWithoutMutatingStorage() {
    final Schema date = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    final Schema decimal = LogicalTypes.decimal(4, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    final Schema integer = Schema.create(Schema.Type.INT);
    Schema recordSchema = SchemaBuilder.record("mapEntry").fields().requiredInt("n").endRecord();
    GenericRecord entry = new GenericData.Record(recordSchema);
    entry.put("n", 7);

    Map<String, Object> dates = new HashMap<>();
    dates.put("d", 1);
    dates.put("z", null);
    Object decoded = AvroCoercions.unwrap(dates, Schema.createMap(date));
    Map<?, ?> dateMap = assertInstanceOf(Map.class, decoded);
    assertEquals(Date.valueOf("1970-01-02"), dateMap.get("d"));
    assertTrue(dateMap.containsKey("z"));
    assertNull(dateMap.get("z"));
    // The input map is unchanged and decoded values are retained when
    // materialized maps are read again.
    assertEquals(1, dates.get("d"));
    assertEquals(dateMap, AvroCoercions.unwrap(dateMap, Schema.createMap(date)));

    ByteBuffer bytes = ByteBuffer.wrap(new BigDecimal("12.34").unscaledValue().toByteArray());
    Map<?, ?> decimalMap = assertInstanceOf(Map.class,
        AvroCoercions.unwrap(Map.of("p", bytes), Schema.createMap(decimal)));
    assertEquals(new BigDecimal("12.34"), decimalMap.get("p"));
    assertEquals(0, bytes.position());

    Map<?, ?> recordMap = assertInstanceOf(Map.class,
        AvroCoercions.unwrap(Map.of("r", entry), Schema.createMap(recordSchema)));
    assertSame(entry, recordMap.get("r"));

    Schema array = Schema.createArray(Schema.createUnion(Schema.create(Schema.Type.NULL), integer));
    Map<?, ?> arrayMap = assertInstanceOf(Map.class,
        AvroCoercions.unwrap(Map.of("a", Arrays.asList(1, null, 2)), Schema.createMap(array)));
    assertArrayEquals(new Object[]{
        1, null, 2
    }, assertInstanceOf(Object[].class, arrayMap.get("a")));

    Map<?, ?> nested = assertInstanceOf(Map.class,
        AvroCoercions.unwrap(Map.of("n", Map.of("x", 2)), Schema.createMap(Schema.createMap(date))));
    Object inner = nested.get("n");
    assertInstanceOf(Map.class, inner);
    assertEquals(Date.valueOf("1970-01-03"), ((Map<?, ?>) inner).get("x"));
  }

  /**
   * Stored narrow integer overflows raise an engine failure carrying a
   * SQLDataException with SQLState 22003.
   */
  @Test
  void narrowIntegerOverflowCarriesDataException() {
    Schema tinyint = JdbcTypeMapper.declaredSchema(JDBCType.TINYINT);
    Schema smallint = JdbcTypeMapper.declaredSchema(JDBCType.SMALLINT);
    assertEquals((byte) 127, AvroCoercions.unwrap(127, tinyint));
    assertEquals((short) 32767, AvroCoercions.unwrap(32767, smallint));
    for (Object[] example : new Object[][]{
        {
            128, tinyint
        }, {
            32768, smallint
        }
    }) {
      var failure = assertThrows(IllegalArgumentException.class,
          () -> AvroCoercions.unwrap(example[0], (Schema) example[1]));
      var classified = SqlExceptions.findSqlStateFailure(failure);
      assertInstanceOf(SQLDataException.class, classified);
      assertEquals("22003", classified.getSQLState());
    }
  }
}
