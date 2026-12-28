/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.schema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.TableType;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.ShiftFieldId;
import org.apache.paimon.types.VectorType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CoreOptions#FIELD_ID_ONE_BASED} and Iceberg metadata field ID alignment. */
public class FieldIdOneBasedTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testDefaultZeroBasedUnchanged() throws Exception {
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tablePath("t0"));
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .primaryKey("k")
                        .build();

        TableSchema tableSchema = manager.createTable(schema);
        assertThat(tableSchema.fields()).extracting(DataField::id).containsExactly(0, 1);
        assertThat(tableSchema.highestFieldId()).isEqualTo(1);
    }

    @Test
    public void testOneBasedNestedTypesAndMetadataPreserved() throws Exception {
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tablePath("t1"));
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT(), "pk comment", "0")
                        .column(
                                "nested",
                                DataTypes.ROW(
                                        new DataField(0, "a", DataTypes.INT(), "nested a", "1"),
                                        DataTypes.FIELD(1, "b", DataTypes.STRING(), "nested b")))
                        .column(
                                "arr",
                                DataTypes.ARRAY(
                                        DataTypes.ROW(DataTypes.FIELD(0, "x", DataTypes.BIGINT()))))
                        .column(
                                "mp",
                                DataTypes.MAP(
                                        DataTypes.STRING(),
                                        DataTypes.ROW(DataTypes.FIELD(0, "y", DataTypes.DOUBLE()))))
                        .column(
                                "ms",
                                DataTypes.MULTISET(
                                        DataTypes.ROW(
                                                DataTypes.FIELD(0, "z", DataTypes.BOOLEAN()))))
                        .generatedColumn("g", DataTypes.INT(), "k")
                        .primaryKey("k")
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                        .build();

        TableSchema tableSchema = manager.createTable(schema);

        Set<Integer> allIds = new HashSet<>();
        tableSchema.logicalRowType().collectFieldIds(allIds);
        assertThat(allIds).containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11);

        DataField k = tableSchema.fields().get(0);
        assertThat(k.id()).isEqualTo(1);
        assertThat(k.description()).isEqualTo("pk comment");
        assertThat(k.defaultValue()).isEqualTo("0");

        DataField nested = tableSchema.fields().get(1);
        assertThat(nested.id()).isEqualTo(2);
        RowType nestedRow = (RowType) nested.type();
        assertThat(nestedRow.getFields()).extracting(DataField::id).containsExactly(3, 4);
        assertThat(nestedRow.getFields().get(0).description()).isEqualTo("nested a");
        assertThat(nestedRow.getFields().get(0).defaultValue()).isEqualTo("1");

        DataField arr = tableSchema.fields().get(2);
        assertThat(arr.id()).isEqualTo(5);
        assertThat(((RowType) ((ArrayType) arr.type()).getElementType()).getFields())
                .extracting(DataField::id)
                .containsExactly(6);

        DataField mp = tableSchema.fields().get(3);
        assertThat(mp.id()).isEqualTo(7);
        assertThat(((RowType) ((MapType) mp.type()).getValueType()).getFields())
                .extracting(DataField::id)
                .containsExactly(8);

        DataField ms = tableSchema.fields().get(4);
        assertThat(ms.id()).isEqualTo(9);
        assertThat(((RowType) ((MultisetType) ms.type()).getElementType()).getFields())
                .extracting(DataField::id)
                .containsExactly(10);

        DataField g = tableSchema.fields().get(5);
        assertThat(g.id()).isEqualTo(11);
        assertThat(g.generationExpression()).isEqualTo("k");
        assertThat(tableSchema.highestFieldId()).isEqualTo(11);
    }

    @Test
    public void testShiftFieldIdSkipsSystemFieldsAndHandlesContainers() {
        RowType rowType =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.INT()),
                                new DataField(1, "vec", new VectorType(4, DataTypes.FLOAT())),
                                new DataField(
                                        2,
                                        "map_row_key",
                                        DataTypes.MAP(
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(3, "mk", DataTypes.INT())),
                                                DataTypes.ROW(
                                                        DataTypes.FIELD(
                                                                4, "mv", DataTypes.STRING())))),
                                SpecialFields.ROW_ID,
                                SpecialFields.SEQUENCE_NUMBER));

        RowType shifted = ShiftFieldId.shift(rowType, 1);
        assertThat(shifted.getFields())
                .extracting(DataField::id)
                .containsExactly(
                        1, 2, 3, SpecialFields.ROW_ID.id(), SpecialFields.SEQUENCE_NUMBER.id());
        MapType shiftedMap = (MapType) shifted.getFields().get(2).type();
        assertThat(((RowType) shiftedMap.getKeyType()).getFields())
                .extracting(DataField::id)
                .containsExactly(4);
        assertThat(((RowType) shiftedMap.getValueType()).getFields())
                .extracting(DataField::id)
                .containsExactly(5);

        // Shifting into the system field ID range must fail fast.
        RowType nearSystemBoundary =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "a", DataTypes.INT()),
                                new DataField(
                                        SpecialFields.SYSTEM_FIELD_ID_START - 1,
                                        "b",
                                        DataTypes.INT())));
        assertThatThrownBy(() -> ShiftFieldId.shift(nearSystemBoundary, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("system field id range");
    }

    @Test
    public void testTableSchemaCreateHydrationDoesNotMutatePersistedFieldIds() {
        // Hydrating a persisted Schema (e.g. RESTCatalog.toTableMetadata or ObjectTable) via
        // TableSchema.create must preserve the exact field IDs rather than silently shifting them.
        Schema rawZeroBasedWithOption =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                        .build();
        TableSchema hydrated = TableSchema.create(0, rawZeroBasedWithOption);
        assertThat(hydrated.fields()).extracting(DataField::id).containsExactly(0, 1);

        // Creating a new table schema via SchemaManager.applyFieldIdOneBased shifts 0-based IDs
        // to 1-based.
        TableSchema created =
                TableSchema.create(0, SchemaManager.applyFieldIdOneBased(rawZeroBasedWithOption));
        assertThat(created.fields()).extracting(DataField::id).containsExactly(1, 2);
    }

    @Test
    public void testFormatTableRejectsInvalidFieldIdOneBasedOption() {
        Schema invalidFormatTable =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .option(CoreOptions.TYPE.key(), TableType.FORMAT_TABLE.toString())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")
                        .build();
        assertThatThrownBy(() -> CatalogUtils.validateCreateTable(invalidFormatTable, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
    }

    @Test
    public void testCheckAlterAndResetOptionNoOpsAndDynamicRemoval() throws Exception {
        // Direct checkAlterTableOption / checkResetTableOption allow semantic no-ops and reject
        // toggles.
        SchemaManager.checkAlterTableOption(
                Collections.emptyMap(), CoreOptions.FIELD_ID_ONE_BASED.key(), null, "false");
        SchemaManager.checkAlterTableOption(
                Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "TRUE"),
                CoreOptions.FIELD_ID_ONE_BASED.key(),
                "TRUE",
                "true");
        assertThatThrownBy(
                        () ->
                                SchemaManager.checkAlterTableOption(
                                        Collections.emptyMap(),
                                        CoreOptions.FIELD_ID_ONE_BASED.key(),
                                        null,
                                        "true"))
                .isInstanceOf(UnsupportedOperationException.class);
        SchemaManager.checkResetTableOption(
                Collections.emptyMap(), CoreOptions.FIELD_ID_ONE_BASED.key());
        SchemaManager.checkResetTableOption(
                Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "false"),
                CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                SchemaManager.checkResetTableOption(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                                        CoreOptions.FIELD_ID_ONE_BASED.key()))
                .isInstanceOf(UnsupportedOperationException.class);

        // FileStoreTable.copy with null removal and RESET on an explicit 'false' table after
        // snapshots both succeed and remove the key.
        Path explicitFalsePath = tablePath("explicit_false");
        SchemaManager sm = new FileSystemSchemaManager(LocalFileIO.create(), explicitFalsePath);
        sm.createTable(
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "false")
                        .build());
        writeOneRow(explicitFalsePath, GenericRow.of(1));

        FileStoreTable table =
                FileStoreTableFactory.create(LocalFileIO.create(), explicitFalsePath);
        assertThat(
                        table.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), null))
                                .schema()
                                .options())
                .doesNotContainKey(CoreOptions.FIELD_ID_ONE_BASED.key());

        TableSchema afterReset =
                sm.commitChanges(SchemaChange.removeOption(CoreOptions.FIELD_ID_ONE_BASED.key()));
        assertThat(afterReset.options()).doesNotContainKey(CoreOptions.FIELD_ID_ONE_BASED.key());
    }

    @Test
    public void testEmptyTableReservesFieldIdZeroAndRoundTrips() throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), tablePath("empty"));
        Schema schema =
                Schema.newBuilder().option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true").build();
        TableSchema created = manager.createTable(schema);
        assertThat(created.fields()).isEmpty();
        assertThat(created.highestFieldId()).isEqualTo(0);

        // Simulates RESTCatalog.toTableMetadata rebuilding TableSchema from GetTableResponse.
        TableSchema roundTripped = TableSchema.create(created.id(), created.toSchema());
        assertThat(roundTripped.highestFieldId()).isEqualTo(0);

        TableSchema evolved =
                manager.commitChanges(
                        SchemaChange.addColumn("c1", DataTypes.INT()),
                        SchemaChange.addColumn(
                                "c2",
                                DataTypes.ROW(DataTypes.FIELD(0, "sub", DataTypes.STRING()))));
        assertThat(evolved.fields()).extracting(DataField::id).containsExactly(1, 2);
        RowType c2Type = (RowType) evolved.fields().get(1).type();
        assertThat(c2Type.getFields()).extracting(DataField::id).containsExactly(3);
        assertThat(evolved.highestFieldId()).isEqualTo(3);
    }

    @Test
    public void testPreShiftedSchemaWithGapsIsIdempotent() throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), tablePath("copied"));
        // Simulates CopySchemaOperator.newSchemaFromTableSchema on a 1-based table with gaps.
        Schema preShifted =
                new Schema(
                        Arrays.asList(
                                new DataField(1, "a", DataTypes.INT()),
                                new DataField(2, "b", DataTypes.STRING()),
                                new DataField(5, "c", DataTypes.BIGINT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                        null);

        TableSchema created = manager.createTable(preShifted);
        assertThat(created.fields()).extracting(DataField::id).containsExactly(1, 2, 5);
        assertThat(created.highestFieldId()).isEqualTo(5);
    }

    @Test
    public void testValidationRejectsInvalidFieldIdsAndOptionValues() throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), tablePath("invalid"));

        Schema invalidOption =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")
                        .build();
        assertThatThrownBy(() -> manager.createTable(invalidOption))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        Schema negativeWithZero =
                new Schema(
                        Arrays.asList(
                                new DataField(-1, "a", DataTypes.INT()),
                                new DataField(0, "b", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                        null);
        assertThatThrownBy(() -> manager.createTable(negativeWithZero))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least 1");

        TableSchema directZeroField =
                new TableSchema(
                        0,
                        Collections.singletonList(new DataField(0, "a", DataTypes.INT())),
                        0,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                        null);
        assertThatThrownBy(() -> SchemaValidation.validateTableSchema(directZeroField))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least 1");

        TableSchema directNegativeHighest =
                new TableSchema(
                        0,
                        Collections.emptyList(),
                        -1,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"),
                        null);
        assertThatThrownBy(() -> SchemaValidation.validateTableSchema(directNegativeHighest))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("highestFieldId");
    }

    @Test
    public void testImmutabilityAndNoOpRestatementBeforeAndAfterSnapshots() throws Exception {
        // 1. Default (0-based) table
        Path defaultPath = tablePath("immutable_default");
        SchemaManager defaultSm = new FileSystemSchemaManager(LocalFileIO.create(), defaultPath);
        defaultSm.createTable(
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .build());

        verifyDefaultTableAlterRules(defaultSm);
        writeOneRow(defaultPath, GenericRow.of(1, BinaryString.fromString("a")));
        verifyDefaultTableAlterRules(defaultSm);

        // Dynamic option copy on default table
        FileStoreTable defaultTable =
                FileStoreTableFactory.create(LocalFileIO.create(), defaultPath);
        assertThat(
                        defaultTable
                                .copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "false"))
                                .schema()
                                .options())
                .doesNotContainKey(CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                defaultTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                defaultTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")))
                .isInstanceOf(IllegalArgumentException.class);

        // 2. One-based table (using uppercase 'TRUE' to test case normalization)
        Path oneBasedPath = tablePath("immutable_one_based");
        SchemaManager oneBasedSm = new FileSystemSchemaManager(LocalFileIO.create(), oneBasedPath);
        oneBasedSm.createTable(
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "TRUE")
                        .build());

        verifyOneBasedTableAlterRules(oneBasedSm);
        writeOneRow(oneBasedPath, GenericRow.of(1, BinaryString.fromString("a")));
        verifyOneBasedTableAlterRules(oneBasedSm);

        FileStoreTable oneBasedTable =
                FileStoreTableFactory.create(LocalFileIO.create(), oneBasedPath);
        assertThat(
                        oneBasedTable
                                .copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true"))
                                .coreOptions()
                                .fieldIdOneBased())
                .isTrue();
        assertThatThrownBy(
                        () ->
                                oneBasedTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "false")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
        assertThatThrownBy(
                        () ->
                                oneBasedTable.copy(
                                        Collections.singletonMap(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), null)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
    }

    private void verifyDefaultTableAlterRules(SchemaManager sm) throws Exception {
        long schemaIdBefore = sm.latest().get().id();

        // Toggling to true is rejected both before and after snapshots.
        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "true")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        // Invalid boolean values are rejected strictly.
        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "yes")))
                .isInstanceOf(IllegalArgumentException.class);

        // Restating effective value 'false' is a no-op (no new schema version, no error after
        // snapshots).
        TableSchema afterSetFalse =
                sm.commitChanges(
                        SchemaChange.setOption(CoreOptions.FIELD_ID_ONE_BASED.key(), "false"));
        assertThat(afterSetFalse.id()).isEqualTo(schemaIdBefore);

        // Resetting when effective value is already false is allowed both before and after
        // snapshots.
        TableSchema afterReset =
                sm.commitChanges(SchemaChange.removeOption(CoreOptions.FIELD_ID_ONE_BASED.key()));
        assertThat(afterReset.id()).isEqualTo(schemaIdBefore);
    }

    private void verifyOneBasedTableAlterRules(SchemaManager sm) throws Exception {
        long schemaIdBefore = sm.latest().get().id();

        // Toggling to false is rejected both before and after snapshots.
        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "false")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        // Removing option on a 1-based table is rejected both before and after snapshots.
        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.removeOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());

        // Invalid boolean values are rejected strictly.
        assertThatThrownBy(
                        () ->
                                sm.commitChanges(
                                        SchemaChange.setOption(
                                                CoreOptions.FIELD_ID_ONE_BASED.key(), "1")))
                .isInstanceOf(IllegalArgumentException.class);

        // Restating effective value ('true' vs stored 'TRUE') is a no-op both before and after
        // snapshots.
        TableSchema afterSetTrue =
                sm.commitChanges(
                        SchemaChange.setOption(CoreOptions.FIELD_ID_ONE_BASED.key(), "true"));
        assertThat(afterSetTrue.id()).isEqualTo(schemaIdBefore);
    }

    @Test
    public void testCatalogDefaultAndReplaceTable() throws Exception {
        Options catalogOptions = new Options();
        catalogOptions.set(CatalogOptions.WAREHOUSE, new Path(tempDir.toString(), "wh").toString());
        catalogOptions.setString("table-default." + CoreOptions.FIELD_ID_ONE_BASED.key(), "true");

        try (Catalog catalog =
                CatalogFactory.createCatalog(CatalogContext.create(catalogOptions))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t_one_based");
            catalog.createTable(
                    id,
                    Schema.newBuilder()
                            .column("pt", DataTypes.STRING())
                            .column("k", DataTypes.INT())
                            .partitionKeys("pt")
                            .build(),
                    false);

            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            assertThat(table.schema().fields()).extracting(DataField::id).containsExactly(1, 2);

            writeOneRow(
                    table.location(), GenericRow.of(BinaryString.fromString("2026-01-01"), 100));

            // Replacing with a new schema that explicitly disables field-id.one-based must fail
            // BEFORE truncating existing data.
            Schema zeroBasedReplacement =
                    Schema.newBuilder()
                            .column("pt", DataTypes.STRING())
                            .column("k", DataTypes.INT())
                            .partitionKeys("pt")
                            .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "false")
                            .build();
            assertThatThrownBy(() -> catalog.replaceTable(id, zeroBasedReplacement, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
            assertThat(readAllRows((FileStoreTable) catalog.getTable(id))).hasSize(1);

            // Replacing with a compatible 1-based schema succeeds and produces 1-based IDs.
            Schema oneBasedReplacement =
                    Schema.newBuilder()
                            .column("pt", DataTypes.STRING())
                            .column("v", DataTypes.STRING())
                            .column("extra", DataTypes.BIGINT())
                            .partitionKeys("pt")
                            .build();
            catalog.replaceTable(id, oneBasedReplacement, false);
            FileStoreTable replaced = (FileStoreTable) catalog.getTable(id);
            assertThat(replaced.schema().id()).isEqualTo(1L);
            assertThat(replaced.schema().fields())
                    .extracting(DataField::id)
                    .containsExactly(1, 2, 3);
            assertThat(readAllRows(replaced)).isEmpty();
        }

        // Also test replacing a 0-based table with a 1-based schema is rejected before truncation.
        Options defaultCatalogOptions = new Options();
        defaultCatalogOptions.set(
                CatalogOptions.WAREHOUSE, new Path(tempDir.toString(), "wh_default").toString());
        try (Catalog catalog =
                CatalogFactory.createCatalog(CatalogContext.create(defaultCatalogOptions))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t_zero_based");
            catalog.createTable(
                    id, Schema.newBuilder().column("k", DataTypes.INT()).build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            writeOneRow(table.location(), GenericRow.of(42));

            Schema oneBasedReplacement =
                    Schema.newBuilder()
                            .column("k", DataTypes.INT())
                            .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                            .build();
            assertThatThrownBy(() -> catalog.replaceTable(id, oneBasedReplacement, false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining(CoreOptions.FIELD_ID_ONE_BASED.key());
            assertThat(readAllRows((FileStoreTable) catalog.getTable(id))).hasSize(1);
        }
    }

    private Path tablePath(String name) {
        return new Path(tempDir.toString(), name);
    }

    private void writeOneRow(Path tablePath, InternalRow row) throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    private List<String> readAllRows(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(r -> rows.add(r.toString()));
        }
        return rows;
    }
}
