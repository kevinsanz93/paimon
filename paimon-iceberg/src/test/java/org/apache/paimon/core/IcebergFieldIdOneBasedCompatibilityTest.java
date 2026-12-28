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

package org.apache.paimon.core;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.iceberg.IcebergOptions;
import org.apache.paimon.iceberg.IcebergSpecAssertions;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTCatalogServer;
import org.apache.iceberg.rest.RESTServerExtension;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end Iceberg reader tests for {@link CoreOptions#FIELD_ID_ONE_BASED}. */
public class IcebergFieldIdOneBasedCompatibilityTest {

    @RegisterExtension
    private static final RESTServerExtension REST_SERVER_EXTENSION =
            new RESTServerExtension(
                    Map.of(
                            RESTCatalogServer.REST_PORT,
                            RESTServerExtension.FREE_PORT,
                            CatalogProperties.CLIENT_POOL_SIZE,
                            "1",
                            CatalogProperties.CATALOG_IMPL,
                            HadoopCatalog.class.getName()));

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testHadoopCatalogOneBasedReadEvolutionAndReplace() throws Exception {
        Path warehouse = new Path(tempDir.toString(), "warehouse");
        FileSystemCatalog paimonCatalog = new FileSystemCatalog(LocalFileIO.create(), warehouse);
        paimonCatalog.createDatabase("mydb", false);
        Identifier tableId = Identifier.create("mydb", "t_one_based");

        // Partition key 'pt' is the first column so its field ID is 1 (never 0).
        Schema initialSchema =
                Schema.newBuilder()
                        .column("pt", DataTypes.STRING())
                        .column("k", DataTypes.INT())
                        .column(
                                "nested",
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "a", DataTypes.INT()),
                                        DataTypes.FIELD(1, "b", DataTypes.STRING())))
                        .column("tags", DataTypes.ARRAY(DataTypes.STRING()))
                        .column("props", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))
                        .partitionKeys("pt")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                        .option(
                                IcebergOptions.METADATA_ICEBERG_STORAGE.key(),
                                IcebergOptions.StorageType.HADOOP_CATALOG.toString())
                        .build();
        paimonCatalog.createTable(tableId, initialSchema, false);

        writeRow(
                (FileStoreTable) paimonCatalog.getTable(tableId),
                GenericRow.of(
                        BinaryString.fromString("p1"),
                        10,
                        GenericRow.of(1, BinaryString.fromString("alpha")),
                        new GenericArray(new BinaryString[] {BinaryString.fromString("t1")}),
                        new GenericMap(
                                Collections.singletonMap(BinaryString.fromString("m1"), 7))));

        paimonCatalog.alterTable(
                tableId,
                Arrays.asList(
                        SchemaChange.addColumn("extra", DataTypes.BIGINT()),
                        SchemaChange.addColumn(
                                new String[] {"nested", "c"}, DataTypes.BOOLEAN(), null, null),
                        SchemaChange.renameColumn("k", "k_renamed"),
                        SchemaChange.dropColumn("tags")),
                false);

        writeRow(
                (FileStoreTable) paimonCatalog.getTable(tableId),
                GenericRow.of(
                        BinaryString.fromString("p2"),
                        20,
                        GenericRow.of(2, BinaryString.fromString("beta"), true),
                        new GenericMap(Collections.singletonMap(BinaryString.fromString("m2"), 9)),
                        999L));

        HadoopCatalog icebergCatalog =
                new HadoopCatalog(new Configuration(), new Path(warehouse, "iceberg").toString());
        Table icebergTable = icebergCatalog.loadTable(TableIdentifier.of("mydb", "t_one_based"));

        assertThat(icebergTable.schemas()).hasSize(2);
        assertThat(icebergTable.spec().fields())
                .extracting(PartitionField::sourceId)
                .containsExactly(1);
        IcebergSpecAssertions.assertAllFieldIdsPositive(icebergTable);
        IcebergSpecAssertions.assertManifestStatsIdsPositive(icebergTable);

        List<String> rows = IcebergSpecAssertions.readRecordsAsStrings(icebergTable);
        assertThat(rows)
                .containsExactlyInAnyOrder(
                        "Record(p1, 10, Record(1, alpha, null), {m1=7}, null)",
                        "Record(p2, 20, Record(2, beta, true), {m2=9}, 999)");

        // Verify Iceberg filter pushdown resolves 1-based field IDs across column renames.
        assertThat(
                        IcebergSpecAssertions.readRecordsAsStrings(
                                icebergTable, Expressions.equal("k_renamed", 20)))
                .containsExactly("Record(p2, 20, Record(2, beta, true), {m2=9}, 999)");

        // Replace table with another 1-based schema and verify Iceberg metadata & reads stay valid
        // with strictly positive field IDs across all historical schemas.
        Schema replacedSchema =
                Schema.newBuilder()
                        .column("pt", DataTypes.STRING())
                        .column("v", DataTypes.STRING())
                        .partitionKeys("pt")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                        .option(
                                IcebergOptions.METADATA_ICEBERG_STORAGE.key(),
                                IcebergOptions.StorageType.HADOOP_CATALOG.toString())
                        .build();
        paimonCatalog.replaceTable(tableId, replacedSchema, false);
        writeRow(
                (FileStoreTable) paimonCatalog.getTable(tableId),
                GenericRow.of(BinaryString.fromString("p3"), BinaryString.fromString("replaced")));

        icebergTable = icebergCatalog.loadTable(TableIdentifier.of("mydb", "t_one_based"));
        assertThat(icebergTable.schemas()).hasSize(3);
        IcebergSpecAssertions.assertAllFieldIdsPositive(icebergTable);
        IcebergSpecAssertions.assertManifestStatsIdsPositive(icebergTable);
        assertThat(IcebergSpecAssertions.readRecordsAsStrings(icebergTable))
                .containsExactly("Record(p3, replaced)");
    }

    @Test
    public void testRestCatalogOneBasedUnpartitionedTable() throws Exception {
        Path warehouse = new Path(tempDir.toString(), "rest_unpartitioned_warehouse");
        FileSystemCatalog paimonCatalog = new FileSystemCatalog(LocalFileIO.create(), warehouse);
        paimonCatalog.createDatabase("rest_unpart_db", false);
        Identifier tableId = Identifier.create("rest_unpart_db", "t_rest_unpart");

        RESTCatalog restCatalog = REST_SERVER_EXTENSION.client();
        Schema schema =
                restSchemaBuilder(restCatalog)
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .build();
        paimonCatalog.createTable(tableId, schema, false);
        writeRow(
                (FileStoreTable) paimonCatalog.getTable(tableId),
                GenericRow.of(7, BinaryString.fromString("unpart")));

        Table icebergTable =
                restCatalog.loadTable(TableIdentifier.of("rest_unpart_db", "t_rest_unpart"));
        assertThat(icebergTable.spec().isUnpartitioned()).isTrue();
        assertThat(icebergTable.schema().columns())
                .extracting(Types.NestedField::fieldId)
                .containsExactly(1, 2);
        IcebergSpecAssertions.assertAllFieldIdsPositive(icebergTable);
        assertThat(IcebergSpecAssertions.readRecordsAsStrings(icebergTable))
                .containsExactly("Record(7, unpart)");
    }

    @Test
    public void testRestCatalogOneBasedMultiColumnNonLeadingPartitionKeys() throws Exception {
        Path warehouse = new Path(tempDir.toString(), "rest_multi_pt_warehouse");
        FileSystemCatalog paimonCatalog = new FileSystemCatalog(LocalFileIO.create(), warehouse);
        paimonCatalog.createDatabase("rest_multi_pt_db", false);
        Identifier tableId = Identifier.create("rest_multi_pt_db", "t_multi_pt");

        RESTCatalog restCatalog = REST_SERVER_EXTENSION.client();
        Schema schema =
                restSchemaBuilder(restCatalog)
                        .column("k", DataTypes.INT())
                        .column("pt1", DataTypes.STRING())
                        .column("pt2", DataTypes.INT())
                        .column(
                                "nested",
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "x", DataTypes.INT()),
                                        DataTypes.FIELD(1, "y", DataTypes.STRING())))
                        .partitionKeys("pt1", "pt2")
                        .primaryKey("pt1", "pt2", "k")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .build();
        paimonCatalog.createTable(tableId, schema, false);
        writeRow(
                (FileStoreTable) paimonCatalog.getTable(tableId),
                GenericRow.of(
                        100,
                        BinaryString.fromString("us"),
                        2026,
                        GenericRow.of(42, BinaryString.fromString("ok"))));

        Table icebergTable =
                restCatalog.loadTable(TableIdentifier.of("rest_multi_pt_db", "t_multi_pt"));
        assertThat(icebergTable.specs()).hasSize(1);
        assertThat(icebergTable.spec().fields())
                .extracting(PartitionField::sourceId)
                .containsExactly(2, 3);
        IcebergSpecAssertions.assertAllFieldIdsPositive(icebergTable);
        IcebergSpecAssertions.assertManifestStatsIdsPositive(icebergTable);
        assertThat(IcebergSpecAssertions.readRecordsAsStrings(icebergTable))
                .containsExactly("Record(100, us, 2026, Record(42, ok))");
    }

    @Test
    public void testIcebergV3DeletionVectorsPrimaryKeyOneBased() throws Exception {
        Path warehouse = new Path(tempDir.toString(), "dv_v3_warehouse");
        FileSystemCatalog paimonCatalog = new FileSystemCatalog(LocalFileIO.create(), warehouse);
        paimonCatalog.createDatabase("dv_db", false);
        Identifier tableId = Identifier.create("dv_db", "t_dv_v3");

        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .primaryKey("k")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.DELETION_VECTOR_BITMAP64.key(), "true")
                        .option(IcebergOptions.FORMAT_VERSION.key(), "3")
                        .option(
                                IcebergOptions.METADATA_ICEBERG_STORAGE.key(),
                                IcebergOptions.StorageType.HADOOP_CATALOG.toString())
                        .build();
        paimonCatalog.createTable(tableId, schema, false);
        FileStoreTable table = (FileStoreTable) paimonCatalog.getTable(tableId);

        String commitUser = UUID.randomUUID().toString();
        try (TableWriteImpl<?> write =
                        table.newWrite(commitUser)
                                .withIOManager(new IOManagerImpl(tempDir.toString() + "/dv_tmp"));
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, BinaryString.fromString("one")));
            write.write(GenericRow.of(2, BinaryString.fromString("two")));
            write.write(GenericRow.of(3, BinaryString.fromString("three")));
            commit.commit(1, write.prepareCommit(false, 1));

            write.write(GenericRow.ofKind(RowKind.DELETE, 2, BinaryString.fromString("two")));
            write.write(GenericRow.of(3, BinaryString.fromString("three_updated")));
            commit.commit(2, write.prepareCommit(false, 2));

            write.compact(BinaryRow.EMPTY_ROW, 0, false);
            commit.commit(3, write.prepareCommit(true, 3));
        }

        assertThat(
                        table.store()
                                .newIndexFileHandler()
                                .scan(DeletionVectorsIndexFile.DELETION_VECTORS_INDEX))
                .isNotEmpty();

        HadoopCatalog icebergCatalog =
                new HadoopCatalog(new Configuration(), new Path(warehouse, "iceberg").toString());
        Table icebergTable = icebergCatalog.loadTable(TableIdentifier.of("dv_db", "t_dv_v3"));

        assertThat(((BaseTable) icebergTable).operations().current().formatVersion()).isEqualTo(3);
        assertThat(icebergTable.schema().columns())
                .extracting(Types.NestedField::fieldId)
                .containsExactly(1, 2);
        IcebergSpecAssertions.assertAllFieldIdsPositive(icebergTable);
        assertThat(IcebergSpecAssertions.readRecordsAsStrings(icebergTable))
                .containsExactlyInAnyOrder("Record(1, one)", "Record(3, three_updated)");
    }

    private Schema.Builder restSchemaBuilder(RESTCatalog restCatalog) {
        return Schema.newBuilder()
                .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                .option(CoreOptions.FIELD_ID_ONE_BASED.key(), "true")
                .option(
                        IcebergOptions.METADATA_ICEBERG_STORAGE.key(),
                        IcebergOptions.StorageType.REST_CATALOG.toString())
                .option(
                        IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.URI,
                        restCatalog.properties().get(CatalogProperties.URI))
                .option(
                        IcebergOptions.REST_CONFIG_PREFIX + CatalogProperties.WAREHOUSE_LOCATION,
                        restCatalog.properties().get(CatalogProperties.WAREHOUSE_LOCATION));
    }

    private void writeRow(FileStoreTable table, InternalRow row) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }
}
