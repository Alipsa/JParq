package jparq.helper;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.sql.JDBCType;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.junit.jupiter.api.Test;
import se.alipsa.jparq.helper.IntervalQualifier;
import se.alipsa.jparq.helper.JdbcTypeMapper;
import se.alipsa.jparq.helper.TemporalInterval;

/** Unit tests for {@link JdbcTypeMapper}. */
class JdbcTypeMapperTest {

  /** Checks the shared predicate against supported and unrelated JDBC types. */
  @Test
  void identifiesDeclaredCharacterTypes() {
    for (int type : new int[]{
        Types.CHAR, Types.VARCHAR, Types.NCHAR, Types.NVARCHAR
    }) {
      assertTrue(JdbcTypeMapper.isCharacterType(type));
    }
    for (int type : new int[]{
        Types.LONGVARCHAR, Types.LONGNVARCHAR, Types.CLOB, Types.BINARY, Types.OTHER
    }) {
      assertFalse(JdbcTypeMapper.isCharacterType(type));
    }
  }

  /** Verifies the type and nullability of a materialized untyped NULL column. */
  @Test
  void preservesNullOnlySchema() {
    Schema schema = Schema.create(Schema.Type.NULL);
    assertEquals(Types.NULL, JdbcTypeMapper.mapSchemaToJdbcType(schema));
    assertEquals(Object.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(schema));
    assertTrue(JdbcTypeMapper.isNullable(schema));
    assertEquals(schema, JdbcTypeMapper.nonNullSchema(schema));
  }

  @Test
  void resolvesNullableAndNonNullSchemas() {
    Schema stringSchema = Schema.create(Schema.Type.STRING);
    Schema union = Schema.createUnion(Arrays.asList(Schema.create(Schema.Type.NULL), stringSchema));

    assertEquals(stringSchema, JdbcTypeMapper.nonNullSchema(union));
    assertTrue(JdbcTypeMapper.isNullable(union));
    assertFalse(JdbcTypeMapper.isNullable(stringSchema));
    assertNull(JdbcTypeMapper.nonNullSchema(null));
  }

  @Test
  void mapsAvroSchemasToJdbcTypes() {
    Schema intSchema = Schema.create(Schema.Type.INT);
    assertEquals(Types.INTEGER, JdbcTypeMapper.mapSchemaToJdbcType(intSchema));

    Schema dateSchema = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    assertEquals(Types.DATE, JdbcTypeMapper.mapSchemaToJdbcType(dateSchema));

    Schema timeSchema = LogicalTypes.timeMillis().addToSchema(Schema.create(Schema.Type.INT));
    assertEquals(Types.TIME, JdbcTypeMapper.mapSchemaToJdbcType(timeSchema));

    Schema timestampSchema = LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
    assertEquals(Types.TIMESTAMP, JdbcTypeMapper.mapSchemaToJdbcType(timestampSchema));

    Schema timeMicros = LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG));
    assertEquals(Types.TIME, JdbcTypeMapper.mapSchemaToJdbcType(timeMicros));

    Schema decimalSchema = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    assertEquals(Types.DECIMAL, JdbcTypeMapper.mapSchemaToJdbcType(decimalSchema));

    Schema utf8Bytes = Schema.create(Schema.Type.BYTES);
    utf8Bytes.addProp("originalType", "UTF8");
    assertEquals(Types.VARCHAR, JdbcTypeMapper.mapSchemaToJdbcType(utf8Bytes));

    Schema recordSchema = SchemaBuilder.record("rec").fields().endRecord();
    assertEquals(Types.STRUCT, JdbcTypeMapper.mapSchemaToJdbcType(recordSchema));
    Schema arraySchema = Schema.createArray(Schema.create(Schema.Type.STRING));
    assertEquals(Types.ARRAY, JdbcTypeMapper.mapSchemaToJdbcType(arraySchema));

    Schema mapSchema = Schema.createMap(Schema.create(Schema.Type.STRING));
    assertEquals(Types.STRUCT, JdbcTypeMapper.mapSchemaToJdbcType(mapSchema));
    assertEquals(Types.OTHER, JdbcTypeMapper.mapSchemaToJdbcType(null));
  }

  @Test
  void mapsAvroSchemasToJavaClasses() {
    assertEquals(String.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(Schema.create(Schema.Type.STRING)));

    Schema dateSchema = LogicalTypes.date().addToSchema(Schema.create(Schema.Type.INT));
    assertEquals(java.sql.Date.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(dateSchema));

    Schema timeSchema = LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG));
    assertEquals(Time.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(timeSchema));

    Schema timestampSchema = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
    assertEquals(Timestamp.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(timestampSchema));

    Schema decimalSchema = LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES));
    assertEquals(BigDecimal.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(decimalSchema));

    assertEquals(Object.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(null));
  }

  @Test
  void mapsJdbcTypesToJavaClasses() {
    assertEquals(Boolean.class.getName(), JdbcTypeMapper.mapJdbcTypeToClassName(Types.BOOLEAN));
    assertEquals(Time.class.getName(), JdbcTypeMapper.mapJdbcTypeToClassName(Types.TIME_WITH_TIMEZONE));
    assertEquals(Timestamp.class.getName(), JdbcTypeMapper.mapJdbcTypeToClassName(Types.TIMESTAMP));
    assertEquals(Object.class.getName(), JdbcTypeMapper.mapJdbcTypeToClassName(Integer.MIN_VALUE));
  }

  @Test
  void mapsJavaClassNamesToJdbcTypes() {
    assertEquals(Types.VARCHAR, JdbcTypeMapper.mapJavaClassNameToJdbcType("java.lang.String"));
    assertEquals(Types.VARBINARY, JdbcTypeMapper.mapJavaClassNameToJdbcType("[B"));
    assertEquals(Types.ARRAY, JdbcTypeMapper.mapJavaClassNameToJdbcType("java.util.Collection"));
    assertEquals(Types.OTHER, JdbcTypeMapper.mapJavaClassNameToJdbcType(""));
    assertEquals(Types.OTHER, JdbcTypeMapper.mapJavaClassNameToJdbcType("unknown.Type"));
  }

  /**
   * Names temporal and interval operand values for diagnostics, including the
   * offset representations the class-name mapping does not cover, which carry
   * their time zone as standard SQL type names.
   */
  @Test
  void namesTemporalOperandTypes() {
    assertEquals("INTERVAL",
        JdbcTypeMapper.sqlTypeName(TemporalInterval.ofAmount(BigDecimal.ONE, IntervalQualifier.DAY)));
    assertEquals("DATE", JdbcTypeMapper.sqlTypeName(LocalDate.of(2024, 1, 2)));
    assertEquals("DATE", JdbcTypeMapper.sqlTypeName(java.sql.Date.valueOf("2024-01-02")));
    assertEquals("TIME", JdbcTypeMapper.sqlTypeName(LocalTime.of(10, 30)));
    assertEquals("TIME WITH TIME ZONE", JdbcTypeMapper.sqlTypeName(OffsetTime.of(10, 30, 0, 0, ZoneOffset.UTC)));
    assertEquals("TIME", JdbcTypeMapper.sqlTypeName(Time.valueOf("10:30:00")));
    assertEquals("TIMESTAMP", JdbcTypeMapper.sqlTypeName(LocalDateTime.of(2024, 1, 2, 10, 30)));
    assertEquals("TIMESTAMP WITH TIME ZONE",
        JdbcTypeMapper.sqlTypeName(OffsetDateTime.of(LocalDateTime.of(2024, 1, 2, 10, 30), ZoneOffset.UTC)));
    assertEquals("TIMESTAMP", JdbcTypeMapper.sqlTypeName(Timestamp.valueOf("2024-01-02 10:30:00")));
  }

  /**
   * Names numeric, boolean, and text operand values for diagnostics.
   */
  @Test
  void namesScalarOperandTypes() {
    assertEquals("TINYINT", JdbcTypeMapper.sqlTypeName((byte) 1));
    assertEquals("SMALLINT", JdbcTypeMapper.sqlTypeName((short) 1));
    assertEquals("INTEGER", JdbcTypeMapper.sqlTypeName(1));
    assertEquals("BIGINT", JdbcTypeMapper.sqlTypeName(1L));
    assertEquals("REAL", JdbcTypeMapper.sqlTypeName(1.5f));
    assertEquals("DOUBLE", JdbcTypeMapper.sqlTypeName(1.5d));
    assertEquals("DECIMAL", JdbcTypeMapper.sqlTypeName(new BigDecimal("1.5")));
    assertEquals("DECIMAL", JdbcTypeMapper.sqlTypeName(BigInteger.ONE));
    assertEquals("BOOLEAN", JdbcTypeMapper.sqlTypeName(Boolean.TRUE));
    assertEquals("VARCHAR", JdbcTypeMapper.sqlTypeName("text"));
    assertEquals("VARCHAR", JdbcTypeMapper.sqlTypeName(new StringBuilder("text")));
  }

  /**
   * Names binary, collection, and record operand values for diagnostics,
   * including the subclasses the exact class-name mapping misses.
   */
  @Test
  void namesBinaryCollectionAndRecordOperandTypes() {
    assertEquals("VARBINARY", JdbcTypeMapper.sqlTypeName(new byte[]{
        1
    }));
    assertEquals("VARBINARY", JdbcTypeMapper.sqlTypeName(ByteBuffer.wrap(new byte[]{
        1
    })));
    assertEquals("ARRAY", JdbcTypeMapper.sqlTypeName(new ArrayList<>(List.of(1, 2))));
    assertEquals("ARRAY", JdbcTypeMapper.sqlTypeName(List.of(1, 2)));
    assertEquals("ARRAY", JdbcTypeMapper.sqlTypeName(new Object[]{
        1
    }));
    assertEquals("STRUCT", JdbcTypeMapper.sqlTypeName(Map.of("a", 1)));
    Schema recordSchema = SchemaBuilder.record("rec").fields().endRecord();
    assertEquals("STRUCT", JdbcTypeMapper.sqlTypeName(new GenericData.Record(recordSchema)));
    assertEquals("OTHER", JdbcTypeMapper.sqlTypeName(new Object()));
    assertEquals("OTHER", JdbcTypeMapper.sqlTypeName(null));
  }

  /**
   * Restricts retained INT declarations to TINYINT and SMALLINT so unrelated
   * declarations cannot override the INTEGER fallback or DATE/TIME logical types.
   */
  @Test
  void narrowIntegerDeclarationsIgnoreOtherTypes() {
    Schema intSchema = Schema.create(Schema.Type.INT);
    intSchema.addProp("jparq.jdbcType", "CHAR");
    assertEquals(Types.INTEGER, JdbcTypeMapper.narrowIntegerType(intSchema));
    assertEquals(Types.INTEGER, JdbcTypeMapper.mapSchemaToJdbcType(intSchema));
    assertEquals(Integer.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(intSchema));

    Schema smallintSchema = JdbcTypeMapper.declaredSchema(JDBCType.SMALLINT);
    assertEquals(Types.SMALLINT, JdbcTypeMapper.narrowIntegerType(smallintSchema));
    assertEquals(Types.SMALLINT, JdbcTypeMapper.mapSchemaToJdbcType(smallintSchema));
    assertEquals(Short.class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(smallintSchema));

    Schema dateWithNarrowProp = LogicalTypes.date().addToSchema(JdbcTypeMapper.declaredSchema(JDBCType.TINYINT));
    assertEquals(Types.DATE, JdbcTypeMapper.mapSchemaToJdbcType(dateWithNarrowProp));
    Schema timeWithNarrowProp = LogicalTypes.timeMillis().addToSchema(JdbcTypeMapper.declaredSchema(JDBCType.SMALLINT));
    assertEquals(Types.TIME, JdbcTypeMapper.mapSchemaToJdbcType(timeWithNarrowProp));
    assertEquals(Types.INTEGER, JdbcTypeMapper.narrowIntegerType(Schema.create(Schema.Type.STRING)));
    assertEquals(Types.INTEGER, JdbcTypeMapper.narrowIntegerType(null));
  }

  @Test
  void detectsUtf8ByteSchemas() {
    Schema bytesSchema = Schema.create(Schema.Type.BYTES);
    bytesSchema.addProp("avro.java.string", "String");
    assertEquals(Types.VARCHAR, JdbcTypeMapper.mapSchemaToJdbcType(bytesSchema));
    assertEquals(byte[].class.getName(), JdbcTypeMapper.mapSchemaToJavaClassName(bytesSchema));
    assertEquals(Types.OTHER, JdbcTypeMapper.mapJavaClassNameToJdbcType(null));
  }
}
