/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.paimon.sink.v2;

import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.connectors.paimon.sink.PaimonMetadataApplier;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.AbstractStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkCatalogFactory;
import org.apache.paimon.flink.sink.MultiTableCommittable;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

/**
 * Tests that {@link PreCommitOperator} persists and restores {@code commitUser} across restarts and
 * rescalings.
 */
class PreCommitOperatorTest {

    @TempDir Path tempDir;

    @Test
    void testCommitUserPreservedAcrossMultipleRestoresAndMatchesWriter() throws Exception {
        Options catalogOptions = new Options();
        catalogOptions.setString("metastore", "filesystem");
        catalogOptions.setString("warehouse", tempDir.toUri().toString());
        catalogOptions.setString("cache-enabled", "false");

        Map<String, String> tableOptions = new HashMap<>();
        tableOptions.put("bucket", "1");
        tableOptions.put("snapshot.num-retained.min", "1");
        tableOptions.put("snapshot.num-retained.max", "2");

        TableId tableId = TableId.tableId("test_db", "t1");
        Schema schema =
                Schema.newBuilder()
                        .physicalColumn("id", DataTypes.STRING().notNull())
                        .physicalColumn("val", DataTypes.INT())
                        .primaryKey("id")
                        .build();
        CreateTableEvent createTable = new CreateTableEvent(tableId, schema);
        try (PaimonMetadataApplier applier =
                new PaimonMetadataApplier(catalogOptions, tableOptions, Collections.emptyMap())) {
            applier.applySchemaChange(createTable);
        }

        RowType rowType = RowType.of(DataTypes.STRING().notNull(), DataTypes.INT());
        BinaryRecordDataGenerator gen = new BinaryRecordDataGenerator(rowType);
        PaimonRecordEventSerializer serializer =
                new PaimonRecordEventSerializer(ZoneId.of("UTC"), catalogOptions);

        // Run 1: fresh PaimonSink generates commitUser U1.
        PaimonSink<Event> sink1 = new PaimonSink<>(catalogOptions, "admin", serializer);
        String originalCommitUser = sink1.commitUser;

        List<PaimonWriterState> writerState1;
        OperatorSubtaskState preCommitState1;
        try (PaimonWriter<Event> writer1 =
                        sink1.createWriter(mockWriterInitContext(OptionalLong.empty()));
                OneInputStreamOperatorTestHarness<
                                CommittableMessage<MultiTableCommittable>,
                                CommittableMessage<MultiTableCommittable>>
                        harness1 =
                                new OneInputStreamOperatorTestHarness<>(
                                        new PreCommitOperator(catalogOptions, sink1.commitUser))) {
            harness1.open();
            writer1.write(createTable, null);
            writer1.write(
                    DataChangeEvent.insertEvent(
                            tableId,
                            gen.generate(new Object[] {BinaryStringData.fromString("k1"), 1})),
                    null);
            for (MultiTableCommittable c : writer1.prepareCommit()) {
                harness1.processElement(new StreamRecord<>(new CommittableWithLineage<>(c, 1L, 0)));
            }
            writerState1 = writer1.snapshotState(1L);
            harness1.prepareSnapshotPreBarrier(1L);
            preCommitState1 = harness1.snapshot(1L, 1L);
        }

        // Run 2: restore with a new PaimonSink (distinct U2), advance past snapshot expiration
        // including idle checkpoints (no writes), and snapshot state at checkpoint 7.
        PaimonSink<Event> sink2 = new PaimonSink<>(catalogOptions, "admin", serializer);
        assertThat(sink2.commitUser).isNotEqualTo(originalCommitUser);

        List<PaimonWriterState> writerState2 = Collections.emptyList();
        OperatorSubtaskState preCommitState2 = null;
        try (PaimonWriter<Event> writer2 =
                        (PaimonWriter<Event>)
                                sink2.restoreWriter(
                                        mockWriterInitContext(OptionalLong.of(1L)), writerState1);
                OneInputStreamOperatorTestHarness<
                                CommittableMessage<MultiTableCommittable>,
                                CommittableMessage<MultiTableCommittable>>
                        harness2 =
                                new OneInputStreamOperatorTestHarness<>(
                                        new PreCommitOperator(catalogOptions, sink2.commitUser))) {
            harness2.initializeState(preCommitState1);
            harness2.open();
            writer2.write(createTable, null);
            for (long ckpt = 2L; ckpt <= 5L; ckpt++) {
                writer2.write(
                        DataChangeEvent.insertEvent(
                                tableId,
                                gen.generate(
                                        new Object[] {
                                            BinaryStringData.fromString("k" + ckpt), (int) ckpt
                                        })),
                        null);
                for (MultiTableCommittable c : writer2.prepareCommit()) {
                    harness2.processElement(
                            new StreamRecord<>(new CommittableWithLineage<>(c, ckpt, 0)));
                }
                writerState2 = writer2.snapshotState(ckpt);
                harness2.prepareSnapshotPreBarrier(ckpt);
                preCommitState2 = harness2.snapshot(ckpt, ckpt);
            }
            // Exercise idle checkpoints (empty prepareCommit -> idle bucket writer cleanup path).
            for (long ckpt = 6L; ckpt <= 7L; ckpt++) {
                for (MultiTableCommittable c : writer2.prepareCommit()) {
                    harness2.processElement(
                            new StreamRecord<>(new CommittableWithLineage<>(c, ckpt, 0)));
                }
                writerState2 = writer2.snapshotState(ckpt);
                harness2.prepareSnapshotPreBarrier(ckpt);
                preCommitState2 = harness2.snapshot(ckpt, ckpt);
            }
            assertThat(writerState2).hasSize(1);
            assertThat(writerState2.get(0).getCommitUser()).isEqualTo(originalCommitUser);
        }

        // Run 3: restore again from checkpoint 7 with a third PaimonSink (distinct U3) to verify
        // commit_user_state persists across multiple checkpoints without re-updating in
        // snapshotState.
        PaimonSink<Event> sink3 = new PaimonSink<>(catalogOptions, "admin", serializer);
        assertThat(sink3.commitUser).isNotEqualTo(originalCommitUser);

        try (PaimonWriter<Event> writer3 =
                        (PaimonWriter<Event>)
                                sink3.restoreWriter(
                                        mockWriterInitContext(OptionalLong.of(7L)), writerState2);
                OneInputStreamOperatorTestHarness<
                                CommittableMessage<MultiTableCommittable>,
                                CommittableMessage<MultiTableCommittable>>
                        harness3 =
                                new OneInputStreamOperatorTestHarness<>(
                                        new PreCommitOperator(catalogOptions, sink3.commitUser))) {
            harness3.initializeState(preCommitState2);
            harness3.open();
            writer3.write(createTable, null);
            writer3.write(
                    DataChangeEvent.insertEvent(
                            tableId,
                            gen.generate(new Object[] {BinaryStringData.fromString("k8"), 8})),
                    null);
            for (MultiTableCommittable c : writer3.prepareCommit()) {
                harness3.processElement(new StreamRecord<>(new CommittableWithLineage<>(c, 8L, 0)));
            }
            writer3.snapshotState(8L);
            harness3.prepareSnapshotPreBarrier(8L);
            harness3.snapshot(8L, 8L);
        }

        try (Catalog catalog = FlinkCatalogFactory.createPaimonCatalog(catalogOptions)) {
            FileStoreTable table =
                    (FileStoreTable) catalog.getTable(Identifier.create("test_db", "t1"));
            Snapshot latest = table.snapshotManager().latestSnapshot();
            assertThat(latest).isNotNull();
            assertThat(latest.commitUser()).isEqualTo(originalCommitUser);
            assertThat(table.snapshotManager().latestSnapshotOfUser(originalCommitUser))
                    .isPresent()
                    .get()
                    .extracting(Snapshot::id)
                    .isEqualTo(latest.id());
        }
    }

    @Test
    void testCommitUserPreservedOnParallelismScaleUpAndScaleDown() throws Exception {
        Options catalogOptions = new Options();
        catalogOptions.setString("metastore", "filesystem");
        catalogOptions.setString("warehouse", tempDir.toUri().toString());

        // Start at parallelism 1 -> snapshot.
        OperatorSubtaskState stateFromP1;
        try (OneInputStreamOperatorTestHarness<
                        CommittableMessage<MultiTableCommittable>,
                        CommittableMessage<MultiTableCommittable>>
                h1 =
                        new OneInputStreamOperatorTestHarness<>(
                                new PreCommitOperator(catalogOptions, "admin-orig"), 4, 1, 0)) {
            h1.open();
            stateFromP1 = h1.snapshot(1L, 1L);
        }

        // Scale up 1 -> 2: both subtasks must restore "admin-orig".
        OperatorSubtaskState repackagedP1 =
                AbstractStreamOperatorTestHarness.repackageState(stateFromP1);
        OperatorSubtaskState[] statesFromP2 = new OperatorSubtaskState[2];
        for (int subtask = 0; subtask < 2; subtask++) {
            OperatorSubtaskState subtaskState =
                    AbstractStreamOperatorTestHarness.repartitionOperatorState(
                            repackagedP1, 4, 1, 2, subtask);
            PreCommitOperator op = new PreCommitOperator(catalogOptions, "admin-up-" + subtask);
            try (OneInputStreamOperatorTestHarness<
                            CommittableMessage<MultiTableCommittable>,
                            CommittableMessage<MultiTableCommittable>>
                    h2 = new OneInputStreamOperatorTestHarness<>(op, 4, 2, subtask)) {
                h2.initializeState(subtaskState);
                h2.open();
                assertThat(op.getCommitUser()).isEqualTo("admin-orig");
                statesFromP2[subtask] = h2.snapshot(2L, 2L);
            }
        }

        // Scale down 2 -> 1: union list elements are equal and collapse back to "admin-orig".
        OperatorSubtaskState repackagedP2 =
                AbstractStreamOperatorTestHarness.repackageState(statesFromP2[0], statesFromP2[1]);
        OperatorSubtaskState stateForP1 =
                AbstractStreamOperatorTestHarness.repartitionOperatorState(
                        repackagedP2, 4, 2, 1, 0);
        PreCommitOperator opDown = new PreCommitOperator(catalogOptions, "admin-down");
        try (OneInputStreamOperatorTestHarness<
                        CommittableMessage<MultiTableCommittable>,
                        CommittableMessage<MultiTableCommittable>>
                h3 = new OneInputStreamOperatorTestHarness<>(opDown, 4, 1, 0)) {
            h3.initializeState(stateForP1);
            h3.open();
            assertThat(opDown.getCommitUser()).isEqualTo("admin-orig");
        }
    }

    /**
     * Verifies non-crashing fallback when restoring from a pre-fix checkpoint whose
     * PreCommitOperator had no commit_user_state (does not heal already-diverged writer state).
     */
    @Test
    void testLegacyEmptyStateFallsBackWithoutThrowing() throws Exception {
        Options catalogOptions = new Options();
        catalogOptions.setString("metastore", "filesystem");
        catalogOptions.setString("warehouse", tempDir.toUri().toString());

        PreCommitOperator op = new PreCommitOperator(catalogOptions, "admin-upgraded");
        try (OneInputStreamOperatorTestHarness<
                        CommittableMessage<MultiTableCommittable>,
                        CommittableMessage<MultiTableCommittable>>
                h = new OneInputStreamOperatorTestHarness<>(op)) {
            h.initializeState(OperatorSubtaskState.builder().build());
            h.open();
            assertThat(op.getCommitUser()).isEqualTo("admin-upgraded");
        }
    }

    private static WriterInitContext mockWriterInitContext(OptionalLong restoredCheckpointId) {
        WriterInitContext ctx = Mockito.mock(WriterInitContext.class);
        when(ctx.metricGroup()).thenReturn(UnregisteredMetricsGroup.createSinkWriterMetricGroup());
        when(ctx.getRestoredCheckpointId()).thenReturn(restoredCheckpointId);
        return ctx;
    }
}
