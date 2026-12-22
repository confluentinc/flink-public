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

package org.apache.flink.streaming.util;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.streaming.api.operators.InputChannelProgressAware;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput.DataOutput;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.watermarkstatus.StatusWatermarkValve;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;

import static org.apache.flink.util.Preconditions.checkState;

/**
 * A {@link KeyedTwoInputStreamOperatorTestHarness} that emulates the input channels of both inputs.
 *
 * <p>Each input has a real {@link StatusWatermarkValve}: per-channel watermarks and statuses are
 * fed into it, and the combined watermarks and statuses it emits are forwarded to the operator.
 * Operators that implement {@link InputChannelProgressAware} get the valves' channel progress, the
 * same way as in a task. Every per-channel watermark, watermark status and end of partition is a
 * step of its channel, as in the network input. Channels can be marked as recovering before the
 * operator is opened to emulate the consumption of recovered channel state.
 *
 * <p>Only watermarks and watermark statuses pass through the valves. Other elements, such as
 * latency markers and record attributes, can be fed through the methods of the base harness.
 */
public class ChannelAwareKeyedTwoInputStreamOperatorTestHarness<K, IN1, IN2, OUT>
        extends KeyedTwoInputStreamOperatorTestHarness<K, IN1, IN2, OUT> {

    private final StatusWatermarkValve[] valves = new StatusWatermarkValve[2];
    private final boolean[][] recovering = new boolean[2][];
    private boolean opened;

    public ChannelAwareKeyedTwoInputStreamOperatorTestHarness(
            TwoInputStreamOperator<IN1, IN2, OUT> operator,
            KeySelector<IN1, K> keySelector1,
            KeySelector<IN2, K> keySelector2,
            TypeInformation<K> keyType,
            int numChannels1,
            int numChannels2)
            throws Exception {
        this(operator, keySelector1, keySelector2, keyType, numChannels1, numChannels2, 1, 1, 0);
    }

    public ChannelAwareKeyedTwoInputStreamOperatorTestHarness(
            TwoInputStreamOperator<IN1, IN2, OUT> operator,
            KeySelector<IN1, K> keySelector1,
            KeySelector<IN2, K> keySelector2,
            TypeInformation<K> keyType,
            int numChannels1,
            int numChannels2,
            int maxParallelism,
            int numSubtasks,
            int subtaskIndex)
            throws Exception {
        super(
                operator,
                keySelector1,
                keySelector2,
                keyType,
                maxParallelism,
                numSubtasks,
                subtaskIndex);
        int[] numChannels = {numChannels1, numChannels2};
        for (int i = 0; i < 2; i++) {
            valves[i] = new StatusWatermarkValve(numChannels[i]);
            recovering[i] = new boolean[numChannels[i]];
            final boolean[] inputRecovering = recovering[i];
            valves[i].getChannelProgress().setChannelRecoveredCheck(c -> !inputRecovering[c]);
        }
        if (operator instanceof InputChannelProgressAware) {
            InputChannelProgressAware progressAware = (InputChannelProgressAware) operator;
            progressAware.setInputChannelProgress(1, valves[0].getChannelProgress());
            progressAware.setInputChannelProgress(2, valves[1].getChannelProgress());
        }
    }

    @Override
    public void open() throws Exception {
        super.open();
        opened = true;
    }

    // ------------------------------------------------------------------------ records

    public void processElement1(StreamRecord<IN1> element, int channel) throws Exception {
        valves[0].getChannelProgress().setCurrentChannel(channel);
        processElement1(element);
    }

    public void processElement2(StreamRecord<IN2> element, int channel) throws Exception {
        valves[1].getChannelProgress().setCurrentChannel(channel);
        processElement2(element);
    }

    // ------------------------------------------------------------------------ watermarks

    public void processWatermark1(long watermark, int channel) throws Exception {
        valves[0].getChannelProgress().step(channel);
        valves[0].inputWatermark(new Watermark(watermark), channel, new ValveOutput(0));
    }

    public void processWatermark2(long watermark, int channel) throws Exception {
        valves[1].getChannelProgress().step(channel);
        valves[1].inputWatermark(new Watermark(watermark), channel, new ValveOutput(1));
    }

    public void processWatermarkStatus1(WatermarkStatus status, int channel) throws Exception {
        valves[0].getChannelProgress().step(channel);
        valves[0].inputWatermarkStatus(status, channel, new ValveOutput(0));
    }

    public void processWatermarkStatus2(WatermarkStatus status, int channel) throws Exception {
        valves[1].getChannelProgress().step(channel);
        valves[1].inputWatermarkStatus(status, channel, new ValveOutput(1));
    }

    /** Emulates the end of partition of a channel of the given input (1 or 2). */
    public void endOfPartition(int inputId, int channel) {
        valves[inputId - 1].getChannelProgress().step(channel);
    }

    // ------------------------------------------------------------------------ recovery

    /**
     * Marks channels of the given input (1 or 2) as having recovered channel state. Their records
     * count as recovered until {@link #finishRecovery} is called for them. Must be called before
     * {@link #open()}, because a task recovers channel state only at the start of a run.
     */
    public void setRecoveringChannels(int inputId, int... channels) {
        checkState(!opened, "Recovering channels must be set before the operator is opened.");
        for (int channel : channels) {
            recovering[inputId - 1][channel] = true;
        }
    }

    /** Marks a channel of the given input (1 or 2) as having consumed its recovered state. */
    public void finishRecovery(int inputId, int channel) {
        recovering[inputId - 1][channel] = false;
    }

    /** Forwards the valve's output; a valve emits only watermarks and watermark statuses. */
    private class ValveOutput implements DataOutput<Object> {

        private final int input;

        private ValveOutput(int input) {
            this.input = input;
        }

        @Override
        public void emitRecord(StreamRecord<Object> streamRecord) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void emitWatermark(Watermark watermark) throws Exception {
            if (input == 0) {
                processWatermark1(watermark);
            } else {
                processWatermark2(watermark);
            }
        }

        @Override
        public void emitWatermarkStatus(WatermarkStatus watermarkStatus) throws Exception {
            if (input == 0) {
                processWatermarkStatus1(watermarkStatus);
            } else {
                processWatermarkStatus2(watermarkStatus);
            }
        }

        @Override
        public void emitLatencyMarker(LatencyMarker latencyMarker) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void emitRecordAttributes(RecordAttributes recordAttributes) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void emitWatermark(WatermarkEvent watermark) {
            throw new UnsupportedOperationException();
        }
    }
}
