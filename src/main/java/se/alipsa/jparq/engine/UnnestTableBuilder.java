package se.alipsa.jparq.engine;

import java.io.IOException;
import java.sql.SQLException;
import java.sql.SQLSyntaxErrorException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.schema.Column;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import se.alipsa.jparq.engine.JoinRecordReader.CorrelatedRowsSupplier;
import se.alipsa.jparq.engine.JoinRecordReader.JoinTable;
import se.alipsa.jparq.engine.SqlParser.TableReference;
import se.alipsa.jparq.engine.SqlParser.TableSampleDefinition;
import se.alipsa.jparq.engine.SqlParser.UnnestDefinition;
import se.alipsa.jparq.helper.JParqUtil;
import se.alipsa.jparq.helper.JdbcTypeMapper;

/**
 * Builds {@link JoinTable} representations for {@code UNNEST} table functions,
 * including support for {@code WITH ORDINALITY} and arrays of records.
 */
public final class UnnestTableBuilder {

  private UnnestTableBuilder() {
  }

  /**
   * Construct a {@link JoinTable} representation for the supplied {@code UNNEST}
   * table reference.
   *
   * @param reference
   *          the table reference describing the {@code UNNEST} invocation
   * @param priorTables
   *          tables that precede the {@code UNNEST} call and establish the
   *          correlation context
   * @param qualifierIndex
   *          lookup of qualifier names to table positions used to resolve
   *          correlated column references
   * @return a {@link JoinTable} that lazily evaluates the {@code UNNEST}
   *         operation
   * @throws SQLException
   *           if the {@code UNNEST} definition is invalid or cannot be resolved
   */
  public static JoinTable build(TableReference reference, List<JoinTable> priorTables,
      Map<String, Integer> qualifierIndex) throws SQLException {
    Objects.requireNonNull(reference, "reference");
    UnnestDefinition definition = reference.unnest();
    if (definition == null) {
      throw new SQLException("Table reference does not describe an UNNEST definition");
    }
    if (priorTables == null || priorTables.isEmpty()) {
      throw new SQLException("UNNEST requires at least one preceding table");
    }

    Expression expression = definition.expression();
    if (!(expression instanceof Column column)) {
      throw new SQLException("UNNEST currently supports column references only: " + expression);
    }

    String columnName = column.getColumnName();
    if (columnName == null || columnName.isBlank()) {
      throw new SQLException("UNNEST column reference must specify a column name");
    }

    int sourceIndex = resolveSourceIndex(column, columnName, priorTables, qualifierIndex);
    JoinTable sourceTable = priorTables.get(sourceIndex);
    Schema.Field arrayField = resolveField(sourceTable, column);
    if (arrayField == null) {
      throw new SQLSyntaxErrorException("UNNEST column '" + column + "' not found in preceding tables", "42000");
    }

    Schema arraySchema = JdbcTypeMapper.nonNullSchema(arrayField.schema());
    if (arraySchema == null || arraySchema.getType() != Schema.Type.ARRAY) {
      throw new SQLException("UNNEST requires an ARRAY column but found: " + arrayField.schema());
    }
    Schema elementSchema = JdbcTypeMapper.nonNullSchema(arraySchema.getElementType());
    if (elementSchema == null) {
      throw new SQLException("Unable to resolve element schema for UNNEST column '" + columnName + "'");
    }

    AliasPlan aliasPlan = AliasPlan.build(definition, elementSchema, arrayField.name());

    Schema unnestSchema = buildSchema(reference, elementSchema, aliasPlan);
    CorrelatedRowsSupplier supplier = assignments -> evaluateAssignments(assignments, sourceIndex, arrayField.name(),
        elementSchema, aliasPlan, unnestSchema);
    CorrelatedRowsSupplier effectiveSupplier = applyTableSample(supplier, reference.tableSample());

    SqlParser.JoinType joinType = reference.joinType();
    validateCorrelatedJoin(joinType);

    String tableName = reference.tableAlias() != null ? reference.tableAlias() : "unnest";
    return new JoinTable(tableName, reference.tableAlias(), unnestSchema, List.of(), joinType,
        reference.joinCondition(), reference.usingColumns(), effectiveSupplier);
  }

  /**
   * Validates the join direction of a bound correlated UNNEST input. Call after
   * resolving its columns so binding errors retain precedence.
   *
   * @param joinType
   *          the join introducing the correlated input
   * @throws SQLSyntaxErrorException
   *           carrying SQLState 42000 for RIGHT or FULL joins
   */
  public static void validateCorrelatedJoin(SqlParser.JoinType joinType) throws SQLSyntaxErrorException {
    if (joinType == SqlParser.JoinType.RIGHT_OUTER || joinType == SqlParser.JoinType.FULL_OUTER) {
      throw new SQLSyntaxErrorException("A RIGHT or FULL JOIN UNNEST cannot reference preceding inputs", "42000");
    }
  }

  private static CorrelatedRowsSupplier applyTableSample(CorrelatedRowsSupplier supplier,
      TableSampleDefinition sample) {
    if (supplier == null || sample == null) {
      return supplier;
    }
    return assignments -> sampleRows(supplier.rows(assignments), sample);
  }

  private static List<GenericRecord> sampleRows(List<GenericRecord> rows, TableSampleDefinition sample) {
    if (rows == null || rows.isEmpty()) {
      return List.of();
    }
    try {
      return SamplingRecordReader.sampleRows(rows, sample);
    } catch (IOException e) {
      throw new IllegalStateException("Failed to apply TABLESAMPLE to UNNEST results", e);
    }
  }

  private static int resolveSourceIndex(Column column, String columnName, List<JoinTable> priorTables,
      Map<String, Integer> qualifierIndex) throws SQLException {
    String qualifier = column.getTable() == null ? null : column.getTable().getName();
    String normalizedQualifier = JParqUtil.normalizeQualifier(qualifier);
    if (normalizedQualifier != null && qualifierIndex != null) {
      Integer index = qualifierIndex.get(normalizedQualifier);
      String alternative = ColumnMappingUtil.alternativeQualifierKey(normalizedQualifier);
      Integer alternativeIndex = alternative == null ? null : qualifierIndex.get(alternative);
      if (index != null && alternativeIndex != null && !index.equals(alternativeIndex)) {
        throw ambiguousColumn(column.toString());
      }
      if (index == null) {
        index = alternativeIndex;
      }
      if (index == null) {
        throw new SQLSyntaxErrorException("UNNEST references unknown qualifier '" + qualifier + "'", "42000");
      }
      return index;
    }
    int resolved = -1;
    for (int i = priorTables.size() - 1; i >= 0; i--) {
      if (resolveField(priorTables.get(i).schema(), columnName) != null) {
        if (resolved >= 0) {
          throw ambiguousColumn(columnName);
        }
        resolved = i;
      }
    }
    if (resolved < 0) {
      throw new SQLSyntaxErrorException("UNNEST column '" + columnName + "' not found in preceding tables", "42000");
    }
    return resolved;
  }

  /**
   * Resolves an array column through a nested join's qualifier mappings.
   *
   * @param table
   *          input owning the array
   * @param column
   *          SQL array reference
   * @return resolved field, or null if the reference is unknown
   * @throws SQLSyntaxErrorException
   *           if the column is ambiguous
   */
  private static Schema.Field resolveField(JoinTable table, Column column) throws SQLSyntaxErrorException {
    String qualifier = column.getTable() == null ? null : column.getTable().getName();
    if (qualifier != null && !table.nestedQualifiers().isEmpty()) {
      Map<String, Map<String, String>> mappings = ColumnMappingUtil.normaliseQualifierMapping(table.nestedQualifiers());
      Map<String, String> columns = ColumnMappingUtil.qualifierColumns(mappings, qualifier,
          () -> ambiguousColumn(column.toString()));
      return resolveField(table.schema(), column.getColumnName(), columns);
    }
    return resolveField(table.schema(), column.getColumnName());
  }

  /**
   * Resolves SQL-visible column names, preserving quoted case and ambiguity.
   *
   * @param schema
   *          source schema
   * @param columnName
   *          SQL column identifier
   * @return resolved field, or null if absent
   * @throws SQLSyntaxErrorException
   *           if the column is ambiguous
   */
  private static Schema.Field resolveField(Schema schema, String columnName) throws SQLSyntaxErrorException {
    return resolveField(schema, columnName, MaterializedNames.lookupIndex(schema));
  }

  /**
   * Resolves a column using its input's SQL lookup mapping.
   *
   * @param schema
   *          source schema
   * @param columnName
   *          SQL column identifier
   * @param columns
   *          SQL lookup keys mapped to internal fields
   * @return resolved field, or null if absent
   * @throws SQLSyntaxErrorException
   *           if the column is ambiguous
   */
  private static Schema.Field resolveField(Schema schema, String columnName, Map<String, String> columns)
      throws SQLSyntaxErrorException {
    String field = ColumnMappingUtil.canonicalOrderColumn(columnName, null, Map.of(), columns, null);
    if ("".equals(field)) {
      throw ambiguousColumn(columnName);
    }
    return schema == null || field == null ? null : schema.getField(field);
  }

  /**
   * Creates a checked ambiguity error for an UNNEST column reference.
   *
   * @param columnName
   *          ambiguous SQL reference
   * @return syntax error carrying SQLState 42702
   */
  private static SQLSyntaxErrorException ambiguousColumn(String columnName) {
    return new SQLSyntaxErrorException("Ambiguous UNNEST column reference: " + columnName, "42702");
  }

  /**
   * Construct the Avro schema representing the rows produced by an {@code UNNEST}
   * operation.
   *
   * @param reference
   *          table reference describing the {@code UNNEST} invocation
   * @param elementSchema
   *          schema of a single array element
   * @param aliasPlan
   *          alias mapping derived from the {@code UNNEST} definition
   * @return Avro schema for the {@code UNNEST} result rows
   */
  public static Schema buildSchema(TableReference reference, Schema elementSchema, AliasPlan aliasPlan) {
    String schemaName = reference.tableAlias() != null ? reference.tableAlias() : "unnest_row";
    Schema schema = Schema.createRecord(schemaName, null, null, false);
    List<Schema.Field> fields = new ArrayList<>();
    if (elementSchema.getType() == Schema.Type.RECORD) {
      List<Schema.Field> nestedFields = elementSchema.getFields();
      for (int i = 0; i < nestedFields.size(); i++) {
        Schema.Field nested = nestedFields.get(i);
        fields.add(
            new Schema.Field(aliasPlan.elementAliases().get(i), nested.schema(), nested.doc(), nested.defaultVal()));
      }
    } else {
      fields.add(new Schema.Field(aliasPlan.elementAliases().get(0), elementSchema, null, (Object) null));
    }
    if (aliasPlan.withOrdinality()) {
      Schema.Field ordinalField = new Schema.Field(aliasPlan.ordinalAlias(), Schema.create(Schema.Type.INT),
          "1-based position within the original array", null);
      fields.add(ordinalField);
    }
    schema.setFields(fields);
    return schema;
  }

  /**
   * Counts the columns an UNNEST exposes for an element schema: a struct element
   * flattens to its fields, any other element is one column, and WITH ORDINALITY
   * adds the position column. This is the width {@link #buildSchema} constructs,
   * so a caller can count columns without building the schema or evaluating the
   * array expression.
   *
   * @param elementSchema
   *          schema of a single array element
   * @param withOrdinality
   *          whether WITH ORDINALITY adds a position column
   * @return the number of UNNEST output columns
   */
  public static int outputWidth(Schema elementSchema, boolean withOrdinality) {
    return (elementSchema.getType() == Schema.Type.RECORD ? elementSchema.getFields().size() : 1)
        + (withOrdinality ? 1 : 0);
  }

  /**
   * Convert an iterable set of UNNEST elements into Avro {@link GenericRecord}
   * rows using the supplied alias plan.
   *
   * @param iterable
   *          the array elements produced by the {@code UNNEST} expression
   * @param elementSchema
   *          schema describing a single array element
   * @param aliasPlan
   *          alias mapping for projected columns and optional ordinality
   * @param unnestSchema
   *          Avro schema for the resulting UNNEST rows
   * @return immutable list of records representing the UNNEST result set
   */
  public static List<GenericRecord> materializeRows(Iterable<?> iterable, Schema elementSchema, AliasPlan aliasPlan,
      Schema unnestSchema) {
    if (iterable == null) {
      return List.of();
    }
    List<GenericRecord> rows = new ArrayList<>();
    int position = 1;
    for (Object element : iterable) {
      GenericData.Record row = new GenericData.Record(unnestSchema);
      if (elementSchema.getType() == Schema.Type.RECORD) {
        GenericRecord nested = element instanceof GenericRecord ? (GenericRecord) element : null;
        List<Schema.Field> nestedFields = elementSchema.getFields();
        for (int i = 0; i < nestedFields.size(); i++) {
          Object value = nested == null ? null : nested.get(nestedFields.get(i).name());
          row.put(aliasPlan.elementAliases().get(i), value);
        }
      } else {
        row.put(aliasPlan.elementAliases().get(0), element);
      }
      if (aliasPlan.withOrdinality()) {
        row.put(aliasPlan.ordinalAlias(), position);
      }
      rows.add(row);
      position++;
    }
    return List.copyOf(rows);
  }

  private static List<GenericRecord> evaluateAssignments(List<GenericRecord> assignments, int sourceIndex,
      String arrayFieldName, Schema elementSchema, AliasPlan aliasPlan, Schema unnestSchema) {
    if (assignments == null || sourceIndex < 0 || sourceIndex >= assignments.size()) {
      return List.of();
    }
    GenericRecord sourceRecord = assignments.get(sourceIndex);
    if (sourceRecord == null) {
      return List.of();
    }
    Object raw = sourceRecord.get(arrayFieldName);
    if (raw == null) {
      return List.of();
    }
    Iterable<?> iterable = JParqUtil.toIterable(raw);
    if (iterable == null) {
      return List.of();
    }
    return materializeRows(iterable, elementSchema, aliasPlan, unnestSchema);
  }

  /**
   * Alias resolution plan for {@code UNNEST} projections, including optional
   * ordinality column handling.
   *
   * @param elementAliases
   *          aliases assigned to the unnested elements
   * @param withOrdinality
   *          whether {@code WITH ORDINALITY} was requested
   * @param ordinalAlias
   *          alias used for the ordinality column when present
   */
  public record AliasPlan(List<String> elementAliases, boolean withOrdinality, String ordinalAlias) {

    /**
     * Build an {@link AliasPlan} describing how UNNEST results should expose
     * element columns and optional ordinality.
     *
     * @param definition
     *          parsed {@code UNNEST} definition including aliases and ordinality
     * @param elementSchema
     *          Avro schema for a single array element
     * @param fallbackAlias
     *          default alias to use when no explicit element alias is provided
     * @return a populated {@link AliasPlan} ready for schema and row generation
     * @throws SQLException
     *           if alias validation fails or aliases do not match the element shape
     */
    public static AliasPlan build(UnnestDefinition definition, Schema elementSchema, String fallbackAlias)
        throws SQLException {
      List<String> aliases = new ArrayList<>(definition.columnAliases());
      boolean withOrdinality = definition.withOrdinality();
      String ordAlias = null;
      if (withOrdinality) {
        if (!aliases.isEmpty()) {
          ordAlias = sanitizeAlias(aliases.remove(aliases.size() - 1), "ordinality");
        } else {
          ordAlias = "ordinality";
        }
      }
      List<String> elementAliases = resolveElementAliases(elementSchema, aliases, fallbackAlias);
      return new AliasPlan(elementAliases, withOrdinality, ordAlias);
    }

    private static List<String> resolveElementAliases(Schema elementSchema, List<String> aliases, String fallback)
        throws SQLException {
      List<String> resolved = new ArrayList<>();
      if (elementSchema.getType() == Schema.Type.RECORD) {
        List<Schema.Field> fields = elementSchema.getFields();
        if (!aliases.isEmpty() && aliases.size() != fields.size()) {
          throw new SQLException("UNNEST column alias count does not match record element fields", "42000");
        }
        for (int i = 0; i < fields.size(); i++) {
          String alias = aliases.isEmpty() ? fields.get(i).name() : aliases.get(i);
          resolved.add(sanitizeAlias(alias, fields.get(i).name()));
        }
      } else {
        if (!aliases.isEmpty() && aliases.size() > 1) {
          throw new SQLException("UNNEST element alias list is too long for a single-value array", "42000");
        }
        String alias = aliases.isEmpty() ? fallback : aliases.get(0);
        resolved.add(sanitizeAlias(alias, fallback));
      }
      return List.copyOf(resolved);
    }

    private static String sanitizeAlias(String alias, String fallback) {
      if (alias == null) {
        return fallback;
      }
      String trimmed = alias.trim();
      return trimmed.isEmpty() ? fallback : trimmed;
    }

    /**
     * Determine the alias that should be used for the ordinality column when
     * {@code WITH ORDINALITY} is present.
     *
     * @return the alias assigned to the ordinality column, defaulting to
     *         {@code ordinality} when unspecified
     */
    public String ordinalAlias() {
      return ordinalAlias;
    }
  }
}
