package se.alipsa.jparq.engine;

import java.sql.SQLException;

/** Identifies an absent catalog table separately from other lookup failures. */
public final class TableNotFoundException extends SQLException {
  private static final long serialVersionUID = 1L;

  /**
   * Creates a missing-table diagnostic, preserving the existing SQLState
   * contract.
   *
   * @param schemaName
   *          the effective schema searched
   * @param tableName
   *          the table name searched
   */
  public TableNotFoundException(String schemaName, String tableName) {
    super("Table not found: " + schemaName + "." + tableName);
  }
}
