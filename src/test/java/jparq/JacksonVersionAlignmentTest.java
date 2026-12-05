package jparq;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.core.Version;
import com.fasterxml.jackson.core.json.PackageVersion;
import org.junit.jupiter.api.Test;

/**
 * Verifies that the Jackson core components on the classpath are aligned to the
 * same major.minor version through jackson-bom.
 *
 * <p>
 * Jackson requires jackson-core and jackson-databind to share the same
 * major.minor version; patch versions may differ, since the official BOMs can
 * pair, for example, core 2.12.7 with databind 2.12.7.1. The pom imports
 * jackson-bom to align the components, but a transitive jackson-core from Avro,
 * Hadoop or Parquet can still win Maven's conflict resolution if the BOM is
 * ever removed, silently leaving databind running against an older core.
 * </p>
 */
class JacksonVersionAlignmentTest {

  /**
   * Asserts that jackson-core and jackson-databind report the same major and
   * minor version.
   */
  @Test
  void coreAndDatabindShareMajorMinorVersion() {
    Version core = PackageVersion.VERSION;
    Version databind = com.fasterxml.jackson.databind.cfg.PackageVersion.VERSION;
    assertEquals(core.getMajorVersion(), databind.getMajorVersion(),
        "jackson-core and jackson-databind major versions must match (jackson-bom)");
    assertEquals(core.getMinorVersion(), databind.getMinorVersion(),
        "jackson-core and jackson-databind minor versions must match (jackson-bom)");
  }
}
