package se.alipsa.jparq.engine;

import java.sql.SQLException;
import java.util.List;
import org.apache.avro.Schema;

/**
 * Engine SPI through which a prepared statement exposes its declared projection
 * schemas to subquery execution, mirroring the {@link ColumnMappingProvider}
 * seam. It is not part of the JDBC API.
 */
public interface ProjectionSchemaProvider {

  /**
   * Resolves every projection column's interval or datetime declaration without
   * reading rows.
   *
   * @return declared schemas in projection order, empty when the statement has no
   *         resolvable select list; entries may be null when a column's
   *         declaration cannot be established
   * @throws SQLException
   *           if an input schema cannot be inspected
   */
  List<Schema> declaredProjectionSchemas() throws SQLException;
}
