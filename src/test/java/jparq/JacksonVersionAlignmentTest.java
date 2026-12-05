package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.core.json.PackageVersion;
import org.junit.jupiter.api.Test;

/**
 * Verifies that the Jackson core components on the classpath are
 * version-aligned.
 *
 * <p>
 * Jackson requires jackson-core and jackson-databind to share the same version.
 * The pom imports jackson-bom to enforce this, but a transitive jackson-core
 * from Avro, Hadoop or Parquet can still win Maven's conflict resolution if the
 * BOM is ever removed, silently leaving databind running against an older core.
 * </p>
 */
class JacksonVersionAlignmentTest {

  /**
   * Asserts that jackson-core and jackson-databind report the same version.
   */
  @Test
  void coreAndDatabindShareVersion() {
    String core = PackageVersion.VERSION.toString();
    String databind = com.fasterxml.jackson.databind.cfg.PackageVersion.VERSION.toString();
    assertEquals(core, databind, "jackson-core and jackson-databind versions must match (jackson-bom)");
  }
}