package se.alipsa.jparq.engine;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import net.sf.jsqlparser.expression.Expression;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * In-memory implementation of explicit SQL joins using eager materialisation of
 * the combined result set.
 *
 * <p>
 * The reader supports {@code INNER}, {@code CROSS}, {@code LEFT OUTER},
 * {@code RIGHT OUTER}, and {@code FULL OUTER} joins. Rows from the preserved
 * side of an outer join are always emitted, even when the other side has no
 * matching row.
 * </p>
 */
public final class JoinRecordReader implements RecordReader, ColumnMappingProvider {

  private final Schema schema;
  private final List<String> columnNames;
  private final Map<String, Map<String, String>> qualifierColumnMapping;
  private final Map<String, String> unqualifiedColumnMapping;
  private final Map<String, String> canonicalLabels;
  private final List<JoinTable> joinTables;
  private final List<FieldMapping> fieldMappings;
  private final Map<String, FieldMapping> fieldMappingByName;
  private final ExpressionEvaluator evaluator;
  private final List<GenericRecord> resultRows;
  private int resultIndex;
  private final int tableCount;
  private final UsingMetadata usingMetadata;

  /**
   * Produces rows for correlated table functions based on the current join
   * assignments.
   */
  @FunctionalInterface
  public interface CorrelatedRowsSupplier {

    /**
     * Produce the rows contributed by a correlated table function for the supplied
     * assignments.
     *
     * @param assignments
     *          the current join assignments representing the left-hand side
     * @return rows emitted by the correlated table function (never {@code null})
     */
    List<GenericRecord> rows(List<GenericRecord> assignments);
  }

  /**
   * Representation of a table participating in the join.
   *
   * @param tableName
   *          the referenced SQL table name, or null for an anonymous derived
   *          input
   * @param alias
   *          alias assigned to the table (may be {@code null})
   * @param schema
   *          schema describing the table
   * @param rows
   *          all rows read from the table
   * @param joinType
   *          type of join introducing the table (BASE for the first table)
   * @param joinCondition
   *          condition associated with the join (may be {@code null})
   * @param usingColumns
   *          list of column names supplied via a {@code USING} clause for this
   *          table (empty when {@code USING} is not used)
   * @param correlatedRowsSupplier
   *          supplier invoked to produce rows when the table originates from a
   *          correlated table function (may be {@code null})
   * @param nestedQualifiers
   *          visible qualifiers mapped to fields of a nested join input
   */
  public record JoinTable(String tableName, String alias, Schema schema, List<GenericRecord> rows,
      SqlParser.JoinType joinType, Expression joinCondition, List<String> usingColumns,
      CorrelatedRowsSupplier correlatedRowsSupplier, Map<String, Map<String, String>> nestedQualifiers) {

    /**
     * Creates an ordinary join input without nested qualifier mappings.
     *
     * @param tableName
     *          SQL table name
     * @param alias
     *          visible alias
     * @param schema
     *          input schema
     * @param rows
     *          materialized rows
     * @param joinType
     *          introducing join type
     * @param joinCondition
     *          ON predicate
     * @param usingColumns
     *          merged columns
     * @param correlatedRowsSupplier
     *          correlated row producer
     */
    public JoinTable(String tableName, String alias, Schema schema, List<GenericRecord> rows,
        SqlParser.JoinType joinType, Expression joinCondition, List<String> usingColumns,
        CorrelatedRowsSupplier correlatedRowsSupplier) {
      this(tableName, alias, schema, rows, joinType, joinCondition, usingColumns, correlatedRowsSupplier, Map.of());
    }

    /**
     * Validates mandatory join state while allowing anonymous inputs to omit a
     * table name.
     */
    public JoinTable {
      Objects.requireNonNull(schema, "schema");
      Objects.requireNonNull(rows, "rows");
      Objects.requireNonNull(joinType, "joinType");
      usingColumns = usingColumns == null ? List.of() : List.copyOf(usingColumns);
      if (joinType == SqlParser.JoinType.BASE && joinCondition != null) {
        throw new IllegalArgumentException("The base table cannot specify a join condition");
      }
      rows = List.copyOf(rows);
      nestedQualifiers = Map.copyOf(nestedQualifiers);
    }

    /**
     * Returns the alias when present, otherwise the table name.
     *
     * @return SQL-visible name, or null for an anonymous input
     */
    public String visibleName() {
      return alias == null || alias.isBlank() ? tableName : alias;
    }

    /**
     * Retrieve all rows from the table.
     *
     * @return an immutable list of all rows
     */
    @Override
    public List<GenericRecord> rows() {
      return rows;
    }

    /**
     * Determine whether this join table produces rows through a correlated
     * evaluation strategy.
     *
     * @return {@code true} if the table depends on prior join assignments,
     *         otherwise {@code false}
     */
    public boolean isCorrelated() {
      return correlatedRowsSupplier != null;
    }

    /**
     * Resolve the rows that should participate in the join for the supplied
     * left-hand assignments.
     *
     * @param assignments
     *          the current left-hand assignments; may be empty when evaluating the
     *          base table
     * @return rows emitted by the table for the provided assignments
     */
    public List<GenericRecord> rowsFor(List<GenericRecord> assignments) {
      if (correlatedRowsSupplier == null) {
        return rows;
      }
      List<GenericRecord> evaluated = correlatedRowsSupplier.rows(assignments);
      if (evaluated == null || evaluated.isEmpty()) {
        return List.of();
      }
      return List.copyOf(evaluated);
    }
  }

  /**
   * Describes how a field from an input table maps into the combined join record.
   *
   * @param tableIndex
   *          zero-based index of the table that owns the field
   * @param sourceField
   *          original name of the field in the source table
   * @param targetField
   *          canonical field name in the joined schema
   */
  private record FieldMapping(int tableIndex, String sourceField, String targetField,
      List<AlternateSource> alternates) {

    FieldMapping {
      alternates = alternates == null ? List.of() : List.copyOf(alternates);
    }

    Object resolveValue(List<GenericRecord> assignments) {
      Object primary = read(assignments, tableIndex, sourceField);
      if (primary != null || hasRecord(assignments, tableIndex)) {
        return primary;
      }
      for (AlternateSource alternate : alternates) {
        Object candidate = read(assignments, alternate.tableIndex(), alternate.sourceField());
        if (candidate != null || hasRecord(assignments, alternate.tableIndex())) {
          return candidate;
        }
      }
      return null;
    }

    private static Object read(List<GenericRecord> assignments, int index, String field) {
      if (index < 0 || index >= assignments.size()) {
        return null;
      }
      GenericRecord record = assignments.get(index);
      if (record == null) {
        return null;
      }
      return record.get(field);
    }

    private static boolean hasRecord(List<GenericRecord> assignments, int index) {
      return index >= 0 && index < assignments.size() && assignments.get(index) != null;
    }
  }

  private record AlternateSource(int tableIndex, String sourceField) {
  }

  private static final class UsingFieldState {

    private Schema.Field field;
    private int ownerIndex = -1;
    private String ownerField;
    private final List<AlternateSource> alternates = new ArrayList<>();

    void registerField(Schema.Field candidate, boolean owner) {
      if (owner || field == null) {
        field = candidate;
      }
    }

    void setOwner(int index, String fieldName) {
      ownerIndex = index;
      ownerField = fieldName;
    }

    void addAlternate(int index, String fieldName) {
      alternates.add(new AlternateSource(index, fieldName));
    }

    Schema.Field field() {
      return field;
    }

    int ownerIndex() {
      return ownerIndex;
    }

    String ownerField() {
      return ownerField;
    }

    List<AlternateSource> alternates() {
      return List.copyOf(alternates);
    }
  }

  /**
   * Describes a {@code USING} column and the table that contributes the canonical
   * value retained in the join output.
   */
  private static final class UsingColumnInfo {

    private final String canonicalName;
    private final int ownerIndex;

    UsingColumnInfo(String canonicalName, int ownerIndex) {
      this.canonicalName = canonicalName;
      this.ownerIndex = ownerIndex;
    }

    String canonicalName() {
      return canonicalName;
    }

    int ownerIndex() {
      return ownerIndex;
    }

    boolean isOwner(int tableIndex) {
      return tableIndex == ownerIndex;
    }
  }

  /**
   * Aggregated metadata describing all {@code USING} columns across a join.
   */
  private record UsingMetadata(Map<Integer, Map<String, UsingColumnInfo>> lookup, List<String> order) {

    UsingColumnInfo lookup(int tableIndex, String fieldName) {
      if (lookup == null || lookup.isEmpty() || fieldName == null) {
        return null;
      }
      Map<String, UsingColumnInfo> tableMap = lookup.get(tableIndex);
      if (tableMap == null) {
        return null;
      }
      String key = Identifier.lookupKey(fieldName);
      return key == null ? null : tableMap.get(key);
    }

    static UsingMetadata from(List<JoinTable> tables) {
      if (tables == null || tables.isEmpty()) {
        return new UsingMetadata(Map.of(), List.of());
      }
      Map<Integer, Map<String, UsingColumnInfo>> tableLookup = new HashMap<>();
      Map<String, UsingColumnInfo> byNormalized = new LinkedHashMap<>();
      List<String> order = new ArrayList<>();
      for (int tableIndex = 0; tableIndex < tables.size(); tableIndex++) {
        JoinTable table = tables.get(tableIndex);
        for (String usingColumn : table.usingColumns()) {
          if (usingColumn == null || usingColumn.isBlank()) {
            continue;
          }
          String normalized = ColumnMappingUtil.canonicalGroupKey(Identifier.lookupKey(usingColumn));
          if (normalized == null) {
            continue;
          }
          UsingColumnInfo info = byNormalized.get(normalized);
          if (info == null) {
            int ownerIndex = locateOwnerTable(tables, tableIndex, usingColumn);
            if (ownerIndex < 0) {
              throw SqlExceptions.syntaxFailure("USING column '" + usingColumn + "' not found in preceding tables");
            }
            String ownerField = resolveFieldName(tables.get(ownerIndex).schema(), usingColumn);
            if (ownerField == null) {
              throw SqlExceptions.syntaxFailure(
                  "USING column '" + usingColumn + "' missing from table '" + tables.get(ownerIndex).tableName() + "'");
            }
            info = new UsingColumnInfo(ownerField, ownerIndex);
            byNormalized.put(normalized, info);
            order.add(ownerField);
            registerUsingField(tableLookup, ownerIndex, ownerField, info);
          }
          String participantField = resolveFieldName(table.schema(), usingColumn);
          if (participantField == null) {
            throw SqlExceptions
                .syntaxFailure("USING column '" + usingColumn + "' missing from table '" + table.tableName() + "'");
          }
          registerUsingField(tableLookup, tableIndex, participantField, info);
        }
      }
      Map<Integer, Map<String, UsingColumnInfo>> immutableLookup = new HashMap<>();
      for (Map.Entry<Integer, Map<String, UsingColumnInfo>> entry : tableLookup.entrySet()) {
        immutableLookup.put(entry.getKey(), Map.copyOf(entry.getValue()));
      }
      return new UsingMetadata(Map.copyOf(immutableLookup), List.copyOf(order));
    }

    private static int locateOwnerTable(List<JoinTable> tables, int currentIndex, String column) {
      for (int index = currentIndex - 1; index >= 0; index--) {
        JoinTable candidate = tables.get(index);
        if (resolveFieldName(candidate.schema(), column) != null) {
          return index;
        }
      }
      return -1;
    }

    private static void registerUsingField(Map<Integer, Map<String, UsingColumnInfo>> tableLookup, int tableIndex,
        String fieldName, UsingColumnInfo info) {
      String key = Identifier.lookupKey(fieldName);
      if (key == null) {
        return;
      }
      tableLookup.computeIfAbsent(tableIndex, k -> new LinkedHashMap<>()).put(key, info);
    }

    private static String resolveFieldName(Schema schema, String column) {
      if (schema == null || column == null) {
        return null;
      }
      Schema.Field direct = schema.getField(column);
      if (direct != null && MaterializedNames.isVisible(direct)) {
        return direct.name();
      }
      String groupKey = ColumnMappingUtil.canonicalGroupKey(Identifier.lookupKey(column));
      for (Schema.Field field : schema.getFields()) {
        if (MaterializedNames.isVisible(field)
            && groupKey.equals(ColumnMappingUtil.canonicalGroupKey(MaterializedNames.lookupKey(field)))) {
          return field.name();
        }
      }
      return null;
    }
  }

  private record SchemaContext(Schema schema, Map<String, Map<String, String>> qualifierMapping,
      Map<String, String> unqualifiedMapping, Map<String, String> canonicalLabels) {
  }

  /**
   * Create a new reader capable of iterating over the joined result set.
   *
   * @param tables
   *          tables participating in the join, in evaluation order
   */
  public JoinRecordReader(List<JoinTable> tables) {
    this(tables, null);
  }

  /**
   * Builds a join with subquery support for ON predicates.
   *
   * @param tables
   *          ordered join inputs
   * @param subqueryExecutor
   *          executor for correlated and uncorrelated ON subqueries
   */
  public JoinRecordReader(List<JoinTable> tables, SubqueryExecutor subqueryExecutor) {
    Objects.requireNonNull(tables, "tables");
    if (tables.isEmpty()) {
      throw new IllegalArgumentException("At least one table is required for a join");
    }
    List<JoinTable> joinTables = List.copyOf(tables);
    if (joinTables.get(0).joinType() != SqlParser.JoinType.BASE) {
      throw new IllegalArgumentException("The first table must be marked as BASE");
    }
    List<FieldMapping> mappings = new ArrayList<>();
    UsingMetadata metadata = UsingMetadata.from(joinTables);
    SchemaContext context = buildSchema(joinTables, mappings, metadata);
    this.schema = context.schema();
    this.columnNames = buildColumnNames(mappings);
    Map<String, Map<String, String>> qualifierSnapshot = new LinkedHashMap<>();
    context.qualifierMapping().forEach((qualifier, columns) -> qualifierSnapshot.put(qualifier, Map.copyOf(columns)));
    this.qualifierColumnMapping = Map.copyOf(qualifierSnapshot);
    this.unqualifiedColumnMapping = Map.copyOf(context.unqualifiedMapping());
    this.joinTables = joinTables;
    this.fieldMappings = List.copyOf(mappings);
    Map<String, FieldMapping> mappingsByName = new HashMap<>();
    for (FieldMapping mapping : mappings) {
      mappingsByName.put(mapping.targetField(), mapping);
    }
    this.fieldMappingByName = Map.copyOf(mappingsByName);
    List<String> qualifiers = new ArrayList<>();
    for (JoinTable table : joinTables) {
      qualifiers.addAll(qualifierSet(table));
      qualifiers.addAll(table.nestedQualifiers().keySet());
    }
    this.evaluator = new ExpressionEvaluator(schema, subqueryExecutor, qualifiers, qualifierColumnMapping,
        unqualifiedColumnMapping);
    this.tableCount = joinTables.size();
    this.usingMetadata = metadata;
    this.canonicalLabels = context.canonicalLabels();
    this.resultRows = computeResultRows();
    this.resultIndex = 0;
  }

  /**
   * Resolves a column using the same joined schema and USING mappings as
   * execution. Input rows and join predicates are not evaluated.
   *
   * @param tables
   *          ordered inputs with their declared schemas
   * @param qualifier
   *          optional SQL table qualifier
   * @param name
   *          SQL column name
   * @return declared field schema, or null when the column is absent
   * @throws IllegalArgumentException
   *           if the joined column name is ambiguous or the inputs are invalid
   */
  public static Schema columnSchema(List<JoinTable> tables, String qualifier, String name) {
    SchemaContext context = buildSchema(tables, new ArrayList<>(), UsingMetadata.from(tables));
    Map<String, String> index = MaterializedNames.lookupIndex(context.schema());
    String canonical = ColumnMappingUtil.canonicalFieldName(qualifier, name, context.qualifierMapping(),
        context.unqualifiedMapping(), index);
    canonical = MaterializedNames.sqlReference(context.schema(), name, canonical);
    Schema.Field field = canonical == null ? null : context.schema().getField(canonical);
    return field == null ? null : field.schema();
  }

  /**
   * Common columns and merged visible row type produced by one
   * {@code NATURAL JOIN} step.
   *
   * @param usingColumns
   *          common column physical field names in left ordinal order, for
   *          resolution against both input schemas
   * @param rowTypeFields
   *          visible fields of the joined row type in 7.7 SR 9.h order
   */
  public record NaturalColumns(List<String> usingColumns, List<Schema.Field> rowTypeFields) {
    /** Copies the lists so the value stays immutable. */
    public NaturalColumns {
      usingColumns = List.copyOf(usingColumns);
      rowTypeFields = List.copyOf(rowTypeFields);
    }
  }

  /**
   * Resolves one {@code NATURAL JOIN} step against the left row type (7.7 SR 9).
   * Field names match under the same quoting equivalence the column mappings use
   * (delimited lowercase names match unquoted lowercase names; delimited
   * mixed-case names match only themselves). Only SQL-visible fields participate,
   * so qualified-only fields retained for {@code a.c} references never become
   * join keys. A common column name matching more than one field on either side
   * is rejected as ambiguous per 7.7 SR 9.a.
   *
   * @param leftFields
   *          visible fields of the accumulated left row type in ordinal order
   * @param rightSchema
   *          schema of the right join input
   * @return common column labels for {@code usingColumns} and the merged visible
   *         row type fields
   * @throws IllegalArgumentException
   *           carrying SQLState 42702 if a common name is ambiguous on either
   *           side
   */
  public static NaturalColumns naturalColumns(List<Schema.Field> leftFields, Schema rightSchema) {
    List<Schema.Field> leftVisible = new ArrayList<>();
    if (leftFields != null) {
      for (Schema.Field field : leftFields) {
        if (MaterializedNames.isVisible(field)) {
          leftVisible.add(field);
        }
      }
    }
    List<Schema.Field> rightVisible = new ArrayList<>();
    if (rightSchema != null) {
      for (Schema.Field field : rightSchema.getFields()) {
        if (MaterializedNames.isVisible(field)) {
          rightVisible.add(field);
        }
      }
    }
    Map<String, Integer> leftCounts = new HashMap<>();
    for (Schema.Field field : leftVisible) {
      leftCounts.merge(ColumnMappingUtil.canonicalGroupKey(MaterializedNames.lookupKey(field)), 1, Integer::sum);
    }
    Map<String, Integer> rightCounts = new HashMap<>();
    for (Schema.Field field : rightVisible) {
      rightCounts.merge(ColumnMappingUtil.canonicalGroupKey(MaterializedNames.lookupKey(field)), 1, Integer::sum);
    }
    List<Schema.Field> commonLeft = new ArrayList<>();
    List<Schema.Field> leftOnly = new ArrayList<>();
    List<String> using = new ArrayList<>();
    for (Schema.Field field : leftVisible) {
      String key = ColumnMappingUtil.canonicalGroupKey(MaterializedNames.lookupKey(field));
      int rightCount = rightCounts.getOrDefault(key, 0);
      if (rightCount == 0) {
        leftOnly.add(field);
      } else {
        if (leftCounts.get(key) > 1 || rightCount > 1) {
          throw SqlExceptions.ambiguousColumn(MaterializedNames.sqlLabel(field));
        }
        commonLeft.add(field);
        using.add(field.name());
      }
    }
    List<Schema.Field> rowType = new ArrayList<>(leftVisible.size() + rightVisible.size() - using.size());
    rowType.addAll(commonLeft);
    rowType.addAll(leftOnly);
    for (Schema.Field field : rightVisible) {
      String key = ColumnMappingUtil.canonicalGroupKey(MaterializedNames.lookupKey(field));
      if (!leftCounts.containsKey(key)) {
        rowType.add(field);
      }
    }
    return new NaturalColumns(using, rowType);
  }

  private static SchemaContext buildSchema(List<JoinTable> tables, List<FieldMapping> mappings,
      UsingMetadata usingMetadata) {
    Map<String, UsingFieldState> usingFieldStates = new LinkedHashMap<>();
    List<Schema.Field> otherFields = new ArrayList<>();
    Set<String> usedNames = new HashSet<>(usingMetadata.order());
    Set<String> usedPrefixes = new HashSet<>();
    Map<String, Integer> columnCounts = computeColumnCounts(tables, usingMetadata);
    Map<String, Map<String, String>> qualifierMap = new LinkedHashMap<>();
    Map<String, String> unqualifiedMap = new LinkedHashMap<>();
    Map<String, String> canonicalLabels = new LinkedHashMap<>();
    Set<String> reservedTableQualifiers = new HashSet<>();
    Set<String> unaliasedTableNames = new HashSet<>();
    for (JoinTable table : tables) {
      if (table.tableName() != null && (table.alias() == null || table.alias().isBlank())) {
        unaliasedTableNames.add(normalize(table.tableName()));
      }
    }
    Map<String, Integer> aliaslessTableCounts = new HashMap<>();
    for (int tableIndex = 0; tableIndex < tables.size(); tableIndex++) {
      JoinTable joinTable = tables.get(tableIndex);
      Schema tableSchema = joinTable.schema();
      String qualifierPrefix = MaterializedNames.allocate(qualifierPrefix(joinTable, tableIndex), usedPrefixes);
      Set<String> qualifiers = qualifierSet(joinTable);
      boolean aliasPresent = joinTable.alias() != null && !joinTable.alias().isBlank();
      String normalizedTableName = normalize(joinTable.tableName());
      boolean includeTableQualifier = !aliasPresent || !unaliasedTableNames.contains(normalizedTableName);
      if (normalizedTableName != null) {
        int aliaslessCount = aliaslessTableCounts.getOrDefault(normalizedTableName, 0);
        boolean duplicateTable = !reservedTableQualifiers.add(normalizedTableName);
        if (duplicateTable) {
          if (!aliasPresent && aliaslessCount >= 1) {
            throw new IllegalArgumentException("Multiple references to table '" + joinTable.tableName()
                + "' require aliases to disambiguate column references");
          }
          if (aliasPresent) {
            includeTableQualifier = false;
          }
        }
        if (!aliasPresent) {
          aliaslessTableCounts.put(normalizedTableName, aliaslessCount + 1);
        }
      }
      for (Schema.Field field : tableSchema.getFields()) {
        String name = field.name();
        String lookupKey = MaterializedNames.lookupKey(field);
        UsingColumnInfo usingInfo = usingMetadata.lookup(tableIndex, name);
        boolean usingColumn = usingInfo != null;
        boolean duplicate = columnCounts.getOrDefault(lookupKey, 0) > 1;
        String canonical;
        if (usingColumn) {
          canonical = usingInfo.canonicalName();
        } else {
          canonical = MaterializedNames.allocate(duplicate ? qualifierPrefix + "__" + name : name, usedNames);
        }
        String label = MaterializedNames.sqlLabel(field);
        canonicalLabels.putIfAbsent(canonical, label);
        String originalKey = lookupKey;
        String qualifiedCanonical = canonical;
        if (usingColumn) {
          qualifiedCanonical = MaterializedNames.allocate(qualifierPrefix + "__" + name, usedNames);
          Schema.Field inputField = new Schema.Field(qualifiedCanonical, field.schema(), field.doc(),
              field.defaultVal());
          inputField.addProp(MaterializedNames.SQL_LABEL, label);
          inputField.addProp(MaterializedNames.LOOKUP_KEY, lookupKey);
          inputField.addProp(MaterializedNames.QUALIFIED_ONLY, "true");
          otherFields.add(inputField);
          mappings.add(new FieldMapping(tableIndex, name, qualifiedCanonical, List.of()));
          canonicalLabels.put(qualifiedCanonical, label);
        }
        if (MaterializedNames.isVisible(field)) {
          registerQualifierMappings(qualifierMap, qualifiers, includeTableQualifier, normalizedTableName, originalKey,
              qualifiedCanonical);
        }
        registerNestedQualifierMappings(qualifierMap, joinTable.nestedQualifiers(), name, qualifiedCanonical);
        if (usingColumn) {
          final boolean owner = usingInfo.isOwner(tableIndex);
          UsingFieldState state = usingFieldStates.computeIfAbsent(canonical, key -> new UsingFieldState());
          Schema.Field newField = new Schema.Field(canonical, field.schema(), field.doc(), field.defaultVal());
          newField.addProp(MaterializedNames.SQL_LABEL, label);
          newField.addProp(MaterializedNames.LOOKUP_KEY, lookupKey);
          state.registerField(newField, owner);
          if (owner) {
            state.setOwner(tableIndex, name);
          } else {
            state.addAlternate(tableIndex, name);
          }
          unqualifiedMap.putIfAbsent(lookupKey, canonical);
          continue;
        } else {
          Schema.Field newField = new Schema.Field(canonical, field.schema(), field.doc(), field.defaultVal());
          newField.addProp(MaterializedNames.SQL_LABEL, label);
          newField.addProp(MaterializedNames.LOOKUP_KEY, lookupKey);
          if (!MaterializedNames.isVisible(field)) {
            newField.addProp(MaterializedNames.QUALIFIED_ONLY, "true");
          }
          FieldMapping mapping = new FieldMapping(tableIndex, name, canonical, List.of());
          otherFields.add(newField);
          mappings.add(mapping);
          if (!duplicate && MaterializedNames.isVisible(field)) {
            unqualifiedMap.merge(lookupKey, canonical, (left, right) -> left.equals(right) ? left : "");
          }
        }
      }
    }
    List<FieldMapping> orderedMappings = new ArrayList<>();
    List<Schema.Field> orderedFields = new ArrayList<>();
    for (String canonical : usingMetadata.order()) {
      UsingFieldState state = usingFieldStates.get(canonical);
      if (state != null && state.field() != null && state.ownerIndex() >= 0 && state.ownerField() != null) {
        FieldMapping mapping = new FieldMapping(state.ownerIndex(), state.ownerField(), canonical, state.alternates());
        orderedMappings.add(mapping);
        orderedFields.add(state.field());
      }
    }
    orderedMappings.addAll(mappings);
    orderedFields.addAll(otherFields);
    mappings.clear();
    mappings.addAll(orderedMappings);
    Schema joinSchema = Schema.createRecord("join_record", null, null, false);
    joinSchema.setFields(orderedFields);
    return new SchemaContext(joinSchema, qualifierMap, unqualifiedMap, Map.copyOf(canonicalLabels));
  }

  /**
   * Count how many times each SQL lookup key appears across join participants
   * while respecting {@code USING} semantics (suppressed columns are ignored).
   *
   * @param tables
   *          ordered join tables
   * @param metadata
   *          precomputed {@code USING} column metadata
   * @return mapping of SQL lookup key to occurrence count
   */
  private static Map<String, Integer> computeColumnCounts(List<JoinTable> tables, UsingMetadata metadata) {
    Map<String, Integer> columnCounts = new HashMap<>();
    for (int tableIndex = 0; tableIndex < tables.size(); tableIndex++) {
      JoinTable table = tables.get(tableIndex);
      for (Schema.Field field : table.schema().getFields()) {
        UsingColumnInfo usingInfo = metadata.lookup(tableIndex, field.name());
        if (!MaterializedNames.isVisible(field) || usingInfo != null && !usingInfo.isOwner(tableIndex)) {
          continue;
        }
        columnCounts.merge(MaterializedNames.lookupKey(field), 1, Integer::sum);
      }
    }
    return columnCounts;
  }

  /**
   * Register qualifier-to-canonical mappings so expression evaluators can resolve
   * column references originating from individual join inputs.
   *
   * @param qualifierMap
   *          accumulator receiving qualifier mappings
   * @param qualifiers
   *          qualifiers associated with the current table
   * @param includeTableQualifier
   *          whether the physical table name should be used as a qualifier when
   *          duplicates exist
   * @param normalizedTableName
   *          normalized physical table name (may be {@code null})
   * @param lookupKey
   *          normalized column name
   * @param canonical
   *          canonical column name in the join schema
   */
  private static void registerQualifierMappings(Map<String, Map<String, String>> qualifierMap, Set<String> qualifiers,
      boolean includeTableQualifier, String normalizedTableName, String lookupKey, String canonical) {
    if (lookupKey == null) {
      return;
    }
    for (String qualifier : qualifiers) {
      String normalizedQualifier = normalize(qualifier);
      if (normalizedQualifier == null) {
        continue;
      }
      if (!includeTableQualifier && normalizedQualifier.equals(normalizedTableName)) {
        continue;
      }
      qualifierMap.computeIfAbsent(normalizedQualifier, k -> new LinkedHashMap<>()).merge(lookupKey, canonical,
          (left, right) -> left.equals(right) ? left : "");
    }
  }

  /**
   * Carries nested SQL names and ambiguity markers forward when an enclosing join
   * renames fields.
   *
   * @param target
   *          mappings for the enclosing join
   * @param nested
   *          mappings from qualifiers to the nested input's field names
   * @param sourceField
   *          field name in the nested input
   * @param targetField
   *          corresponding field in the enclosing output
   */
  private static void registerNestedQualifierMappings(Map<String, Map<String, String>> target,
      Map<String, Map<String, String>> nested, String sourceField, String targetField) {
    for (var qualifier : nested.entrySet()) {
      for (var column : qualifier.getValue().entrySet()) {
        if (sourceField.equals(column.getValue()) || column.getValue().isEmpty()) {
          target.computeIfAbsent(normalize(qualifier.getKey()), key -> new LinkedHashMap<>()).put(column.getKey(),
              column.getValue().isEmpty() ? "" : targetField);
        }
      }
    }
  }

  private static String qualifierPrefix(JoinTable table, int index) {
    String alias = IdentifierUtil.sanitizeIdentifier(table.alias());
    if (alias != null && !alias.isBlank()) {
      return alias;
    }
    String tableName = IdentifierUtil.sanitizeIdentifier(table.tableName());
    if (tableName != null && !tableName.isBlank()) {
      return tableName;
    }
    return "t" + index;
  }

  /**
   * Collects SQL-visible qualifiers, leaving anonymous inputs unqualified.
   *
   * @param table
   *          join input whose name and alias may both be null
   * @return SQL qualifier variants, or an empty set for an anonymous input
   */
  private static Set<String> qualifierSet(JoinTable table) {
    Set<String> qualifiers = new LinkedHashSet<>();
    addQualifierVariant(qualifiers, table.visibleName());
    return qualifiers;
  }

  private static void addQualifierVariant(Set<String> qualifiers, String candidate) {
    if (candidate == null) {
      return;
    }
    String trimmed = candidate.trim();
    if (trimmed.isEmpty()) {
      return;
    }
    qualifiers.add(trimmed);
    String sanitized = IdentifierUtil.sanitizeIdentifier(trimmed);
    if (!sanitized.equals(trimmed)) {
      qualifiers.add(sanitized);
    }
  }

  private static String normalize(String qualifier) {
    Identifier identifier = Identifier.of(qualifier);
    return identifier == null ? null : identifier.lookupKey();
  }

  private static List<String> buildColumnNames(List<FieldMapping> mappings) {
    List<String> names = new ArrayList<>(mappings.size());
    for (FieldMapping mapping : mappings) {
      names.add(mapping.targetField());
    }
    return List.copyOf(names);
  }

  private static GenericRecord buildRecord(List<GenericRecord> assignments, List<FieldMapping> mappings,
      Schema schema) {
    GenericData.Record record = new GenericData.Record(schema);
    for (FieldMapping mapping : mappings) {
      record.put(mapping.targetField(), mapping.resolveValue(assignments));
    }
    return record;
  }

  /**
   * Retrieve the schema that describes the records produced by this reader.
   *
   * @return the combined schema
   */
  @Override
  public Schema schema() {
    return schema;
  }

  /**
   * Retrieve the column names in the order they appear in the combined schema.
   *
   * @return immutable list of column names
   */
  public List<String> columnNames() {
    return columnNames;
  }

  /**
   * Mapping from qualifier (table or alias) to canonical column names.
   *
   * @return immutable mapping used for expression resolution
   */
  @Override
  public Map<String, Map<String, String>> qualifierColumnMapping() {
    return qualifierColumnMapping;
  }

  /**
   * Mapping of unqualified column names that remain unique across the join.
   *
   * @return immutable mapping for unqualified column resolution
   */
  @Override
  public Map<String, String> unqualifiedColumnMapping() {
    return unqualifiedColumnMapping;
  }

  /**
   * Retrieve the display labels associated with canonical column names.
   *
   * @return immutable mapping of canonical column names to their corresponding
   *         labels
   */
  public Map<String, String> canonicalLabels() {
    return Map.copyOf(canonicalLabels);
  }

  @Override
  public GenericRecord read() throws IOException {
    if (resultIndex < resultRows.size()) {
      GenericRecord record = resultRows.get(resultIndex);
      resultIndex++;
      return record;
    }
    return null;
  }

  @Override
  public void close() throws IOException {
    // nothing to release, all data is sourced from in-memory tables
  }

  private List<GenericRecord> computeResultRows() {
    List<List<GenericRecord>> combinations = initialiseCombinations();
    for (int index = 1; index < joinTables.size(); index++) {
      JoinTable table = joinTables.get(index);
      if (table.joinType() == SqlParser.JoinType.RIGHT_OUTER) {
        combinations = combineRightOuter(combinations, table, index);
      } else if (table.joinType() == SqlParser.JoinType.FULL_OUTER) {
        combinations = combineFullOuter(combinations, table, index);
      } else {
        combinations = combineStandard(combinations, table, index);
      }
    }
    if (joinTables.isEmpty()) {
      return List.of();
    }
    List<GenericRecord> results = new ArrayList<>(combinations.size());
    for (List<GenericRecord> assignment : combinations) {
      results.add(buildRecord(assignment, fieldMappings, schema));
    }
    return List.copyOf(results);
  }

  private List<List<GenericRecord>> initialiseCombinations() {
    if (joinTables.isEmpty()) {
      return List.of();
    }
    JoinTable base = joinTables.get(0);
    List<List<GenericRecord>> combinations = new ArrayList<>();
    List<GenericRecord> baseRows = base.rowsFor(List.of());
    if (baseRows.isEmpty()) {
      return combinations;
    }
    for (GenericRecord row : baseRows) {
      List<GenericRecord> assignment = emptyAssignment();
      assignment.set(0, row);
      combinations.add(assignment);
    }
    return combinations;
  }

  private List<GenericRecord> emptyAssignment() {
    List<GenericRecord> assignment = new ArrayList<>(tableCount);
    for (int i = 0; i < tableCount; i++) {
      assignment.add(null);
    }
    return assignment;
  }

  private List<List<GenericRecord>> combineStandard(List<List<GenericRecord>> leftCombos, JoinTable table, int index) {
    List<List<GenericRecord>> results = new ArrayList<>();
    if (leftCombos.isEmpty()) {
      return results;
    }
    boolean cross = table.joinType() == SqlParser.JoinType.CROSS;
    for (List<GenericRecord> combo : leftCombos) {
      boolean matched = false;
      List<GenericRecord> candidates = table.rowsFor(combo);
      if (cross) {
        for (GenericRecord row : candidates) {
          List<GenericRecord> assignment = new ArrayList<>(combo);
          assignment.set(index, row);
          results.add(assignment);
        }
        continue;
      }
      for (GenericRecord row : candidates) {
        List<GenericRecord> assignment = new ArrayList<>(combo);
        assignment.set(index, row);
        if (usingMatches(combo, row, index) && conditionMatches(table.joinCondition(), assignment)) {
          results.add(assignment);
          matched = true;
        }
      }
      if (!matched && table.joinType() == SqlParser.JoinType.LEFT_OUTER) {
        List<GenericRecord> assignment = new ArrayList<>(combo);
        assignment.set(index, null);
        results.add(assignment);
      }
    }
    return results;
  }

  private List<List<GenericRecord>> combineRightOuter(List<List<GenericRecord>> leftCombos, JoinTable table,
      int index) {
    List<List<GenericRecord>> results = new ArrayList<>();
    if (table.rows().isEmpty()) {
      return results;
    }
    if (leftCombos.isEmpty()) {
      for (GenericRecord row : table.rows()) {
        List<GenericRecord> assignment = emptyAssignment();
        assignment.set(index, row);
        results.add(assignment);
      }
      return results;
    }
    for (GenericRecord row : table.rows()) {
      boolean matched = false;
      for (List<GenericRecord> combo : leftCombos) {
        List<GenericRecord> assignment = new ArrayList<>(combo);
        assignment.set(index, row);
        if (usingMatches(combo, row, index) && conditionMatches(table.joinCondition(), assignment)) {
          results.add(assignment);
          matched = true;
        }
      }
      if (!matched) {
        List<GenericRecord> assignment = emptyAssignment();
        assignment.set(index, row);
        results.add(assignment);
      }
    }
    return results;
  }

  /**
   * Combine the accumulated left-hand assignments with the rows from the current
   * table when performing a {@code FULL [OUTER] JOIN}.
   *
   * @param leftCombos
   *          assignments produced by the previous join stages
   * @param table
   *          table participating in the join at the supplied {@code index}
   * @param index
   *          zero-based index of the table within the join order
   * @return a list containing the expanded assignments representing the full
   *         outer join result
   */
  private List<List<GenericRecord>> combineFullOuter(List<List<GenericRecord>> leftCombos, JoinTable table, int index) {
    List<List<GenericRecord>> results = new ArrayList<>();
    List<GenericRecord> rightRows = table.rows();
    if (leftCombos.isEmpty() && rightRows.isEmpty()) {
      return results;
    }
    if (leftCombos.isEmpty()) {
      for (GenericRecord row : rightRows) {
        List<GenericRecord> assignment = emptyAssignment();
        assignment.set(index, row);
        results.add(assignment);
      }
      return results;
    }
    if (rightRows.isEmpty()) {
      for (List<GenericRecord> combo : leftCombos) {
        List<GenericRecord> assignment = new ArrayList<>(combo);
        assignment.set(index, null);
        results.add(assignment);
      }
      return results;
    }
    boolean[] leftMatched = new boolean[leftCombos.size()];
    boolean[] rightMatched = new boolean[rightRows.size()];
    for (int leftIndex = 0; leftIndex < leftCombos.size(); leftIndex++) {
      List<GenericRecord> combo = leftCombos.get(leftIndex);
      for (int rightIndex = 0; rightIndex < rightRows.size(); rightIndex++) {
        List<GenericRecord> assignment = new ArrayList<>(combo);
        assignment.set(index, rightRows.get(rightIndex));
        if (usingMatches(combo, rightRows.get(rightIndex), index)
            && conditionMatches(table.joinCondition(), assignment)) {
          results.add(assignment);
          leftMatched[leftIndex] = true;
          rightMatched[rightIndex] = true;
        }
      }
    }
    for (int leftIndex = 0; leftIndex < leftCombos.size(); leftIndex++) {
      if (!leftMatched[leftIndex]) {
        List<GenericRecord> assignment = new ArrayList<>(leftCombos.get(leftIndex));
        assignment.set(index, null);
        results.add(assignment);
      }
    }
    for (int rightIndex = 0; rightIndex < rightRows.size(); rightIndex++) {
      if (!rightMatched[rightIndex]) {
        List<GenericRecord> assignment = emptyAssignment();
        assignment.set(index, rightRows.get(rightIndex));
        results.add(assignment);
      }
    }
    return results;
  }

  private boolean conditionMatches(Expression condition, List<GenericRecord> assignments) {
    if (condition == null) {
      return true;
    }
    GenericRecord record = buildRecord(assignments, fieldMappings, schema);
    return evaluator.eval(condition, record);
  }

  private boolean usingMatches(List<GenericRecord> assignments, GenericRecord row, int tableIndex) {
    if (row == null) {
      return false;
    }
    JoinTable table = joinTables.get(tableIndex);
    for (Schema.Field field : table.schema().getFields()) {
      UsingColumnInfo info = usingMetadata.lookup(tableIndex, field.name());
      if (info == null || info.isOwner(tableIndex)) {
        continue;
      }
      FieldMapping merged = fieldMappingByName.get(info.canonicalName());
      if (merged == null) {
        throw new IllegalStateException("Missing merged field mapping for USING column '" + info.canonicalName() + "'");
      }
      Object leftValue = merged.resolveValue(assignments);
      Object rightValue = row.get(field.name());
      if (leftValue == null || rightValue == null) {
        return false;
      }
      boolean equal = leftValue instanceof CharSequence && rightValue instanceof CharSequence
          ? SqlComparisons.typedCompare(leftValue, rightValue) == 0
          : Objects.equals(leftValue, rightValue);
      if (!equal) {
        return false;
      }
    }
    return true;
  }
}
