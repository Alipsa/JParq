package jparq.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import se.alipsa.jparq.engine.IntervalExpressionTypes;
import se.alipsa.jparq.helper.TemporalValueType;

/**
 * Pins the declaration merge rules of
 * {@link IntervalExpressionTypes#commonTemporal}: native-precision and
 * lossless-descriptor sides fix no digit count, the digit-count-unknown rule is
 * scoped to the TIME family, and declared timestamps keep the widest declared
 * precision of the main behavior.
 */
class TemporalDeclarationMergeTest {

  /**
   * Two native-precision wall-clock branches merge without a precision property,
   * so no consumer pads the combined text to the merged physical unit's digits
   * and the shortest-form marker survives (#537, #732 review).
   */
  @Test
  void nativeSidesMergeWithoutFixedDigits() {
    Schema merged = IntervalExpressionTypes.commonTemporal(nativeTime(), nativeTime());
    assertNull(merged.getProp("jparq.temporal.precision"));
    assertEquals("true", merged.getProp("jparq.temporal.nativePrecision"));
  }

  /**
   * A declared precision beats a native side, and the combined declaration drops
   * the shortest-form marker so every branch renders the declared width (#537).
   */
  @Test
  void nativeSideYieldsToDeclaredPrecision() {
    Schema merged = IntervalExpressionTypes.commonTemporal(nativeTime(), declaredTime(3));
    assertEquals("3", merged.getProp("jparq.temporal.precision"));
    assertNull(merged.getProp("jparq.temporal.nativePrecision"));
  }

  /**
   * A lossless descriptor merged with a stored wall-clock column becomes the
   * combined declaration, so each value prints its own digits instead of the
   * merged physical unit cutting them (#732 review).
   */
  @Test
  void descriptorSideBecomesCombinedDeclaration() {
    Schema merged = IntervalExpressionTypes.commonTemporal(TemporalValueType.LOCAL_TIME.schema(),
        storedTime(LogicalTypes.timeMillis()));
    assertEquals("LOCAL_TIME", merged.getProp("jparq.temporalType"));
    assertNull(merged.getProp("jparq.temporal.precision"));
  }

  /**
   * Two stored wall-clock columns merge to the widest storage precision through
   * the digit-count rule (#732 review).
   */
  @Test
  void storedTimeMergeKeepsWidestStoragePrecision() {
    Schema merged = IntervalExpressionTypes.commonTemporal(storedTime(LogicalTypes.timeMillis()),
        storedTime(LogicalTypes.timeMicros()));
    assertEquals("6", merged.getProp("jparq.temporal.precision"));
  }

  /**
   * Two stored timestamp columns merge without a precision property: the
   * digit-count-unknown rule is scoped to the TIME family, so timestamp merges
   * keep the pre-#732-review behavior of fixing no digits (#732 review).
   */
  @Test
  void storedTimestampMergeGainsNoPrecisionProperty() {
    Schema merged = IntervalExpressionTypes.commonTemporal(storedTimestamp(LogicalTypes.timestampMillis()),
        storedTimestamp(LogicalTypes.timestampMicros()));
    assertNull(merged.getProp("jparq.temporal.precision"));
  }

  /**
   * Two declared timestamp casts keep the widest declared precision, matching the
   * main merge behavior (#732 review).
   */
  @Test
  void declaredTimestampMergeKeepsWidestPrecision() {
    Schema merged = IntervalExpressionTypes.commonTemporal(declaredTimestamp(3), declaredTimestamp(6));
    assertEquals("6", merged.getProp("jparq.temporal.precision"));
  }

  /**
   * Builds a native-precision wall-clock declaration: the physical microsecond
   * unit plus the shortest-form marker, with no fixed digit count (#537).
   *
   * @return the native declaration
   */
  private static Schema nativeTime() {
    Schema schema = Schema.create(Schema.Type.LONG);
    LogicalTypes.timeMicros().addToSchema(schema);
    schema.addProp("jparq.temporal.nativePrecision", "true");
    return schema;
  }

  /**
   * Builds a wall-clock TIME cast declaration carrying an explicit precision.
   *
   * @param precision
   *          declared fractional-second digits
   * @return the declared time declaration
   */
  private static Schema declaredTime(int precision) {
    Schema schema = Schema.create(Schema.Type.LONG);
    LogicalTypes.timeMicros().addToSchema(schema);
    schema.addProp("jparq.temporal.precision", Integer.toString(precision));
    return schema;
  }

  /**
   * Builds a stored timestamp declaration of the given logical unit.
   *
   * @param logical
   *          timestamp logical type
   * @return the stored timestamp declaration
   */
  private static Schema storedTimestamp(LogicalType logical) {
    return logical.addToSchema(Schema.create(Schema.Type.LONG));
  }

  /**
   * Builds a stored wall-clock TIME declaration of the given logical unit; the
   * microsecond unit stores in a long, the millisecond unit in an int.
   *
   * @param logical
   *          time logical type
   * @return the stored time declaration
   */
  private static Schema storedTime(LogicalType logical) {
    Schema.Type type = logical instanceof LogicalTypes.TimeMicros ? Schema.Type.LONG : Schema.Type.INT;
    return logical.addToSchema(Schema.create(type));
  }

  /**
   * Builds a timestamp cast declaration carrying an explicit precision.
   *
   * @param precision
   *          declared fractional-second digits
   * @return the declared timestamp declaration
   */
  private static Schema declaredTimestamp(int precision) {
    Schema schema = Schema.create(Schema.Type.LONG);
    LogicalTypes.timestampMicros().addToSchema(schema);
    schema.addProp("jparq.temporal.precision", Integer.toString(precision));
    return schema;
  }
}