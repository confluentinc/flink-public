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

package org.apache.flink.streaming.runtime.watermarkstatus;

import org.apache.flink.annotation.Internal;
import org.apache.flink.streaming.api.operators.InputChannelProgress;

import javax.annotation.Nullable;

import java.util.function.IntPredicate;

import static org.apache.flink.util.Preconditions.checkElementIndex;

/**
 * Tracks the {@link InputChannelProgress} of one network input.
 *
 * <p>It is owned by the input's {@link StatusWatermarkValve}, which counts the steps, so it
 * survives the replacement of the input object at the end of recovery. The network input sets the
 * current channel per buffer and provides the recovery status of its channels.
 */
@Internal
public final class InputChannelProgressTracker implements InputChannelProgress {

    private final long[] steps;

    private int currentChannel = -1;
    private boolean currentRecordRecovered;

    /** Whether a channel has consumed its recovered state. Null means nothing to recover. */
    @Nullable private IntPredicate channelRecovered;

    private boolean recoveryFinished;

    public InputChannelProgressTracker(int numberOfChannels) {
        this.steps = new long[numberOfChannels];
    }

    @Override
    public int getNumberOfChannels() {
        return steps.length;
    }

    @Override
    public int getCurrentChannel() {
        return currentChannel;
    }

    @Override
    public boolean isCurrentRecordRecovered() {
        return currentRecordRecovered;
    }

    @Override
    public long getSteps(int channel) {
        return steps[channel];
    }

    @Override
    public boolean isRecoveryFinished() {
        if (!recoveryFinished) {
            recoveryFinished = allChannelsRecovered();
        }
        return recoveryFinished;
    }

    private boolean allChannelsRecovered() {
        if (channelRecovered == null) {
            return true;
        }
        for (int i = 0; i < steps.length; i++) {
            if (!channelRecovered.test(i)) {
                return false;
            }
        }
        return true;
    }

    /** Sets how to check whether a channel has consumed its recovered state. */
    public void setChannelRecoveredCheck(IntPredicate channelRecovered) {
        this.channelRecovered = channelRecovered;
    }

    /** Sets the channel of the buffer from which the next records are read. */
    public void setCurrentChannel(int channel) {
        checkElementIndex(channel, steps.length);
        currentChannel = channel;
        // Recovered data of a channel is delivered before its live data, so a buffer is recovered
        // iff its channel has not consumed its recovered state yet.
        currentRecordRecovered =
                !recoveryFinished && channelRecovered != null && !channelRecovered.test(channel);
    }

    /** Records a step of the given channel. */
    public void step(int channel) {
        steps[channel]++;
    }
}
