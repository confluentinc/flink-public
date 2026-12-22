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

package org.apache.flink.table.runtime.operators.join.snapshot;

import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.streaming.util.ChannelAwareKeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.writer.BinaryRowWriter;
import org.apache.flink.table.runtime.generated.GeneratedJoinCondition;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.table.runtime.util.StreamRecordUtils.insertRecord;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.updateAfterRecord;
import static org.apache.flink.table.runtime.util.StreamRecordUtils.updateBeforeRecord;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the channel gating mode of {@link LateralSnapshotJoinOperator}. */
class LateralSnapshotJoinChannelGatingTest {

    /** Probe row schema: (id BIGINT, key VARCHAR, val VARCHAR). */
    private static final InternalTypeInfo<RowData> PROBE_TYPE =
            InternalTypeInfo.ofFields(
                    new BigIntType(), VarCharType.STRING_TYPE, VarCharType.STRING_TYPE);

    /** Build row schema: (key VARCHAR, val VARCHAR, rt BIGINT). */
    private static final InternalTypeInfo<RowData> BUILD_TYPE =
            InternalTypeInfo.ofFields(
                    VarCharType.STRING_TYPE, VarCharType.STRING_TYPE, new BigIntType());

    private static final InternalTypeInfo<RowData> KEY_TYPE =
            InternalTypeInfo.ofFields(VarCharType.STRING_TYPE);

    /** Index of the build value in a joined row (probe fields first). */
    private static final int JOINED_BUILD_VAL_IDX = 4;

    private static final String ALWAYS_TRUE_JOIN_FUNC_CODE =
            "public class LateralSnapshotJoinConditionStub extends "
                    + "org.apache.flink.api.common.functions.AbstractRichFunction "
                    + "implements org.apache.flink.table.runtime.generated.JoinCondition {\n"
                    + "    public LateralSnapshotJoinConditionStub(Object[] reference) {}\n"
                    + "    @Override public boolean apply("
                    + "        org.apache.flink.table.data.RowData in1,"
                    + "        org.apache.flink.table.data.RowData in2) { return true; }\n"
                    + "}\n";

    private long probeId;

    // ------------------------------------------------------------------ split pairs

    /**
     * The halves of an update arrive on channel 0. In between, channel 1 advances the combined
     * build watermark. The update becomes visible only after channel 0 steps, atomically.
     */
    @ParameterizedTest(name = "backend={0}")
    @MethodSource("stateBackends")
    void updatePairSplitByAnotherChannelsWatermarkIsVisibleAtomically(StateBackend backend)
            throws Exception {
        LateralSnapshotJoinOperator op = newOperator(true);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 2)) {
            h.setStateBackend(backend);
            h.open();
            assertThat(op.isChannelGating()).isTrue();
            flipToJoin(h, 2);

            h.processElement2(insertRecord("k1", "v1", 5L), 0);
            assertThat(probe(h, "k1")).isEmpty();
            h.processWatermark2(20, 0);
            assertThat(probe(h, "k1")).containsExactly("v1");

            h.processElement2(updateBeforeRecord("k1", "v1", 5L), 0);
            // channel 1 advances the combined build watermark from 10 to 20
            h.processWatermark2(30, 1);
            assertThat(op.getCurrentBuildSideWm()).isEqualTo(20L);
            assertThat(probe(h, "k1")).containsExactly("v1");

            h.processElement2(updateAfterRecord("k1", "v2", 25L), 0);
            assertThat(probe(h, "k1")).containsExactly("v1");

            h.processWatermark2(40, 0);
            assertThat(probe(h, "k1")).containsExactly("v2");
        }
    }

    /** Same input as above without channel gating: the probe in between finds no row. */
    @Test
    void withoutChannelGatingAnotherChannelsWatermarkSplitsTheUpdate() throws Exception {
        LateralSnapshotJoinOperator op = newOperator(false);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 2)) {
            h.open();
            assertThat(op.isChannelGating()).isFalse();
            flipToJoin(h, 2);

            h.processElement2(insertRecord("k1", "v1", 5L), 0);
            h.processWatermark2(20, 0);
            h.processWatermark2(15, 1);
            assertThat(probe(h, "k1")).containsExactly("v1");

            h.processElement2(updateBeforeRecord("k1", "v1", 5L), 0);
            // channel 1 advances the combined build watermark from 15 to 20
            h.processWatermark2(30, 1);
            assertThat(probe(h, "k1")).isEmpty();
        }
    }

    /** Without channel progress, channel gating falls back to the combined build watermark. */
    @Test
    void fallsBackToCombinedWatermarkWithoutChannelProgress() throws Exception {
        LateralSnapshotJoinOperator op = newOperator(true);
        try (KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> h =
                new KeyedTwoInputStreamOperatorTestHarness<>(
                        op, keySelector(1), keySelector(0), KEY_TYPE)) {
            h.open();
            assertThat(op.isChannelGating()).isFalse();
            h.processWatermark2(new Watermark(10));

            h.processElement2(insertRecord("k1", "v1", 5L));
            h.processElement1(insertRecord(1L, "k1", "p"));
            assertThat(joinedBuildValues(h)).isEmpty();
            h.processWatermark2(new Watermark(20));
            h.processElement1(insertRecord(2L, "k1", "p"));
            assertThat(joinedBuildValues(h)).containsExactly("v1");
        }
    }

    // ------------------------------------------------------------------ idleness

    @Test
    void changeOnIdleChannelIsVisibleOnceTheChannelChangesStatus() throws Exception {
        LateralSnapshotJoinOperator op = newOperator(true);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 2)) {
            h.open();
            flipToJoin(h, 2);

            h.processWatermarkStatus2(WatermarkStatus.IDLE, 1);
            // a record on an idle channel does not make it active
            h.processElement2(insertRecord("k1", "v1", 5L), 1);
            h.processWatermark2(50, 0);
            h.processWatermark2(60, 0);
            assertThat(probe(h, "k1")).isEmpty();

            h.processWatermarkStatus2(WatermarkStatus.ACTIVE, 1);
            assertThat(probe(h, "k1")).containsExactly("v1");

            // the next status change is also a step
            h.processElement2(updateBeforeRecord("k1", "v1", 5L), 1);
            h.processElement2(updateAfterRecord("k1", "v2", 6L), 1);
            assertThat(probe(h, "k1")).containsExactly("v1");
            h.processWatermarkStatus2(WatermarkStatus.IDLE, 1);
            assertThat(probe(h, "k1")).containsExactly("v2");
        }
    }

    @Test
    void changeIsVisibleAtTheEndOfItsChannelsPartition() throws Exception {
        LateralSnapshotJoinOperator op = newOperator(true);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 2)) {
            h.open();
            flipToJoin(h, 2);

            h.processElement2(insertRecord("k1", "v1", 5L), 1);
            assertThat(probe(h, "k1")).isEmpty();
            h.endOfPartition(2, 1);
            assertThat(probe(h, "k1")).containsExactly("v1");
        }
    }

    /** Watermarks and statuses that do not change the channel's event time are steps too. */
    @Test
    void changeIsVisibleOnAnyWatermarkOrStatusOfItsChannel() throws Exception {
        LateralSnapshotJoinOperator op = newOperator(true);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 2)) {
            h.open();
            flipToJoin(h, 2);

            h.processElement2(insertRecord("k1", "v1", 5L), 1);
            h.processWatermark2(10, 1);
            assertThat(probe(h, "k1")).containsExactly("v1");

            h.processWatermarkStatus2(WatermarkStatus.IDLE, 1);
            h.processElement2(updateBeforeRecord("k1", "v1", 5L), 1);
            h.processElement2(updateAfterRecord("k1", "v2", 6L), 1);
            h.processWatermark2(20, 1);
            assertThat(probe(h, "k1")).containsExactly("v2");

            h.processElement2(updateBeforeRecord("k1", "v2", 6L), 1);
            h.processElement2(updateAfterRecord("k1", "v3", 7L), 1);
            assertThat(probe(h, "k1")).containsExactly("v2");
            h.processWatermarkStatus2(WatermarkStatus.IDLE, 1);
            assertThat(probe(h, "k1")).containsExactly("v3");
        }
    }

    // ------------------------------------------------------------------ restore

    /**
     * A {@code -U} is restored from operator state, its {@code +U} is replayed from recovered
     * channel state. Nothing is applied until all build channels have consumed their recovered
     * state; then both halves become visible together.
     */
    @ParameterizedTest(name = "backend={0}")
    @MethodSource("stateBackends")
    void restoredAndRecoveredChangesAreVisibleAtTheEndOfRecovery(StateBackend backend)
            throws Exception {
        OperatorSubtaskState state;
        LateralSnapshotJoinOperator op = newOperator(true);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 2)) {
            h.setStateBackend(backend);
            h.open();
            flipToJoin(h, 2);
            h.processElement2(insertRecord("k1", "v1", 5L), 0);
            h.processWatermark2(20, 0);
            assertThat(probe(h, "k1")).containsExactly("v1");
            h.processElement2(updateBeforeRecord("k1", "v1", 5L), 0);
            state = h.snapshot(0L, 0L);
        }

        op = newOperator(true);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 2)) {
            h.setStateBackend(backend);
            h.setRecoveringChannels(2, 0);
            h.initializeState(state);
            h.open();
            assertThat(op.getPhase()).isEqualTo(LateralSnapshotJoinOperator.Phase.JOIN);

            // channel 1 has no recovered state; its changes are live
            h.processElement2(insertRecord("k2", "w1", 7L), 1);
            h.processWatermark2(50, 1);
            h.processWatermark2(50, 0);
            assertThat(probe(h, "k1")).containsExactly("v1");
            assertThat(probe(h, "k2")).isEmpty();

            h.processElement2(updateAfterRecord("k1", "v2", 25L), 0);
            h.processWatermark2(60, 0);
            assertThat(probe(h, "k1")).containsExactly("v1");

            h.finishRecovery(2, 0);
            assertThat(probe(h, "k1")).containsExactly("v2");
            assertThat(probe(h, "k2")).containsExactly("w1");
        }
    }

    /** Changes buffered without channel gating are applied at the end of recovery. */
    @Test
    void changesBufferedWithoutChannelGatingAreVisibleAtTheEndOfRecovery() throws Exception {
        OperatorSubtaskState state;
        LateralSnapshotJoinOperator op = newOperator(false);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 1)) {
            h.open();
            flipToJoin(h, 1);
            h.processElement2(insertRecord("k1", "v1", 5L), 0);
            state = h.snapshot(0L, 0L);
        }

        op = newOperator(true);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, 1)) {
            h.setRecoveringChannels(2, 0);
            h.initializeState(state);
            h.open();
            assertThat(op.isChannelGating()).isTrue();
            assertThat(probe(h, "k1")).isEmpty();

            h.finishRecovery(2, 0);
            assertThat(probe(h, "k1")).containsExactly("v1");
        }
    }

    // ------------------------------------------------------------------ random interleavings

    private static final int RANDOM_RUNS = 50;

    /**
     * Each key is updated repeatedly on its own channel; both halves of an update are emitted back
     * to back. The channels' records, watermarks and statuses are interleaved randomly, and probes
     * are interleaved randomly. Every probe of a key that has been loaded must find exactly one
     * version, and versions must never go back.
     */
    @Test
    void randomInterleavingsNeverSplitAnUpdate() throws Exception {
        for (int seed = 0; seed < RANDOM_RUNS; seed++) {
            assertThat(runRandomInterleaving(seed, true)).as("seed %s", seed).isEmpty();
        }
    }

    /** Sanity check of the random test: without channel gating, some interleaving splits. */
    @Test
    void randomInterleavingsDetectSplitUpdatesWithoutChannelGating() throws Exception {
        int seedsWithViolations = 0;
        for (int seed = 0; seed < RANDOM_RUNS; seed++) {
            if (!runRandomInterleaving(seed, false).isEmpty()) {
                seedsWithViolations++;
            }
        }
        assertThat(seedsWithViolations).isPositive();
    }

    /** Returns the invariant violations of a random run. */
    private List<String> runRandomInterleaving(int seed, boolean channelGating) throws Exception {
        final Random rnd = new Random(seed);
        final int numChannels = 2 + rnd.nextInt(3);
        final int numKeys = 2 * numChannels;
        final int updatesPerKey = 5 + rnd.nextInt(10);
        final List<String> violations = new ArrayList<>();

        // Per channel, a FIFO queue of elements. The halves of an update are consecutive.
        List<Deque<Runnable>> queues = new ArrayList<>();
        LateralSnapshotJoinOperator op = newOperator(channelGating);
        try (ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                h = newHarness(op, numChannels)) {
            h.open();
            flipToJoin(h, numChannels);

            long[] channelWm = new long[numChannels];
            boolean[] channelIdle = new boolean[numChannels];
            // Per channel, the changes and whether each one is the first half of an update.
            List<List<Runnable>> changes = new ArrayList<>();
            List<List<Boolean>> firstHalf = new ArrayList<>();
            for (int c = 0; c < numChannels; c++) {
                changes.add(new ArrayList<>());
                firstHalf.add(new ArrayList<>());
                channelWm[c] = 10;
            }
            for (int k = 0; k < numKeys; k++) {
                final String key = "k" + k;
                final int c = k % numChannels;
                changes.get(c).add(element(h, insertRecord(key, "v0", 0L), c));
                firstHalf.get(c).add(false);
                for (int v = 1; v <= updatesPerKey; v++) {
                    changes.get(c)
                            .add(element(h, updateBeforeRecord(key, "v" + (v - 1), v - 1L), c));
                    firstHalf.get(c).add(true);
                    changes.get(c).add(element(h, updateAfterRecord(key, "v" + v, (long) v), c));
                    firstHalf.get(c).add(false);
                }
            }
            // Insert watermarks and status changes between (never within) updates.
            for (int c = 0; c < numChannels; c++) {
                final int channel = c;
                List<Runnable> elements = changes.get(c);
                Deque<Runnable> withProgress = new ArrayDeque<>();
                for (int i = 0; i < elements.size(); i++) {
                    withProgress.add(elements.get(i));
                    boolean betweenUpdates = !firstHalf.get(c).get(i);
                    if (betweenUpdates && rnd.nextInt(3) == 0) {
                        if (rnd.nextInt(4) == 0) {
                            channelIdle[c] = !channelIdle[c];
                            WatermarkStatus status =
                                    channelIdle[c] ? WatermarkStatus.IDLE : WatermarkStatus.ACTIVE;
                            withProgress.add(() -> status(h, status, channel));
                        } else {
                            channelWm[c] += 1 + rnd.nextInt(20);
                            long wm = channelWm[c];
                            withProgress.add(() -> watermark(h, wm, channel));
                        }
                    }
                }
                if (channelIdle[c]) {
                    withProgress.add(() -> status(h, WatermarkStatus.ACTIVE, channel));
                }
                long finalWm = channelWm[c] + 1000;
                withProgress.add(() -> watermark(h, finalWm, channel));
                queues.add(withProgress);
            }

            // Interleave the channels and probes randomly.
            Map<String, Integer> lastSeenVersion = new HashMap<>();
            while (queues.stream().anyMatch(q -> !q.isEmpty())) {
                if (rnd.nextInt(3) == 0) {
                    String key = "k" + rnd.nextInt(numKeys);
                    checkProbe(h, key, lastSeenVersion, violations);
                } else {
                    Deque<Runnable> queue = queues.get(rnd.nextInt(numChannels));
                    if (!queue.isEmpty()) {
                        queue.poll().run();
                    }
                }
            }
            // At the end, every key shows its last version.
            for (int k = 0; k < numKeys; k++) {
                String key = "k" + k;
                List<String> found = probe(h, key);
                if (!found.equals(List.of("v" + updatesPerKey))) {
                    violations.add("final " + key + ": " + found);
                }
            }
        }
        return violations;
    }

    private void checkProbe(
            ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                    h,
            String key,
            Map<String, Integer> lastSeenVersion,
            List<String> violations)
            throws Exception {
        List<String> found = probe(h, key);
        Integer last = lastSeenVersion.get(key);
        if (found.size() > 1 || (found.isEmpty() && last != null)) {
            violations.add(key + ": " + found);
            return;
        }
        if (found.size() == 1) {
            int version = Integer.parseInt(found.get(0).substring(1));
            if (last != null && version < last) {
                violations.add(key + ": v" + version + " after v" + last);
            }
            lastSeenVersion.put(key, version);
        }
    }

    private static Runnable element(
            ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                    h,
            StreamRecord<RowData> record,
            int channel) {
        return () -> {
            try {
                h.processElement2(record, channel);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };
    }

    private static void watermark(
            ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                    h,
            long wm,
            int channel) {
        try {
            h.processWatermark2(wm, channel);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void status(
            ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                    h,
            WatermarkStatus status,
            int channel) {
        try {
            h.processWatermarkStatus2(status, channel);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ------------------------------------------------------------------ helpers

    private static Stream<Named<StateBackend>> stateBackends() {
        return Stream.of(
                Named.of("heap", new HashMapStateBackend()),
                Named.of("rocksdb", new EmbeddedRocksDBStateBackend()));
    }

    private static LateralSnapshotJoinOperator newOperator(boolean channelGating) {
        return new LateralSnapshotJoinOperator(
                false,
                PROBE_TYPE,
                BUILD_TYPE,
                2,
                new GeneratedJoinCondition(
                        "LateralSnapshotJoinConditionStub",
                        ALWAYS_TRUE_JOIN_FUNC_CODE,
                        new Object[0]),
                new boolean[] {true},
                1L,
                null,
                null,
                channelGating);
    }

    private static ChannelAwareKeyedTwoInputStreamOperatorTestHarness<
                    RowData, RowData, RowData, RowData>
            newHarness(LateralSnapshotJoinOperator op, int numBuildChannels) throws Exception {
        return new ChannelAwareKeyedTwoInputStreamOperatorTestHarness<>(
                op, keySelector(1), keySelector(0), KEY_TYPE, 1, numBuildChannels);
    }

    /** Advances all build channels to watermark 10, which flips the operator to JOIN. */
    private static void flipToJoin(
            ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                    h,
            int numBuildChannels)
            throws Exception {
        for (int c = 0; c < numBuildChannels; c++) {
            h.processWatermark2(10, c);
        }
    }

    /** Joins a probe row for the key and returns the build values it matched. */
    private List<String> probe(
            ChannelAwareKeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData>
                    h,
            String key)
            throws Exception {
        h.processElement1(insertRecord(probeId++, key, "p"), 0);
        return joinedBuildValues(h);
    }

    private static List<String> joinedBuildValues(
            KeyedTwoInputStreamOperatorTestHarness<RowData, RowData, RowData, RowData> h) {
        List<String> values =
                h.getOutput().stream()
                        .filter(o -> o instanceof StreamRecord)
                        .map(
                                o ->
                                        ((RowData) ((StreamRecord<?>) o).getValue())
                                                .getString(JOINED_BUILD_VAL_IDX)
                                                .toString())
                        .sorted()
                        .collect(Collectors.toList());
        h.getOutput().clear();
        return values;
    }

    private static KeySelector<RowData, RowData> keySelector(int keyIdx) {
        return value -> {
            BinaryRowData ret = new BinaryRowData(1);
            BinaryRowWriter writer = new BinaryRowWriter(ret);
            writer.writeString(0, StringData.fromString(value.getString(keyIdx).toString()));
            writer.complete();
            return ret;
        };
    }
}
