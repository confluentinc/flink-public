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
 * <p>The network input sets the current channel per buffer, counts the steps and provides the
 * recovery status of its channels.
 *
 * <p>The tracker is owned by the input's {@link StatusWatermarkValve} rather than by the network
 * input. When a task restores an unaligned checkpoint with rescaling, it first reads recovered
 * buffers through a {@code RescalingStreamTaskNetworkInput} and then replaces it with a regular
 * network input that reuses the same valve. Owning the tracker by the valve keeps the step counts
 * and the operator's reference valid across this replacement. A new task attempt (failover,
 * restart) creates a new valve and tracker.
 */
@Internal
public final class InputChannelProgressTracker implements InputChannelProgress {

    private final long[] steps;

    private int currentChannel = -1;
    private boolean currentRecordRecovered;

    /** Whether a channel has consumed its recovered state. Null means nothing to recover. */
    @Nullable private IntPredicate channelRecoveredCheck;

    /**
     * Channels known to have consumed their recovered state. A channel never goes back to
     * recovering, so the check is not evaluated again for these channels.
     */
    private final boolean[] channelRecovered;

    private int numUnrecoveredChannels;
    private boolean recoveryFinished;

    public InputChannelProgressTracker(int numberOfChannels) {
        this.steps = new long[numberOfChannels];
        this.channelRecovered = new boolean[numberOfChannels];
        this.numUnrecoveredChannels = numberOfChannels;
        this.recoveryFinished = numberOfChannels == 0;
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
        for (int i = 0; !recoveryFinished && i < steps.length; i++) {
            if (!isChannelRecovered(i)) {
                return false;
            }
        }
        return recoveryFinished;
    }

    private boolean isChannelRecovered(int channel) {
        if (!channelRecovered[channel]) {
            if (channelRecoveredCheck != null && !channelRecoveredCheck.test(channel)) {
                return false;
            }
            channelRecovered[channel] = true;
            recoveryFinished = --numUnrecoveredChannels == 0;
        }
        return true;
    }

    /**
     * Sets how to check whether a channel has consumed its recovered state. Must be set before the
     * recovery status is queried for the first time.
     */
    public void setChannelRecoveredCheck(IntPredicate channelRecoveredCheck) {
        this.channelRecoveredCheck = channelRecoveredCheck;
    }

    /** Sets the channel of the buffer from which the next records are read. */
    public void setCurrentChannel(int channel) {
        checkElementIndex(channel, steps.length);
        currentChannel = channel;
        // Recovered data of a channel is delivered before its live data, so a buffer is recovered
        // iff its channel has not consumed its recovered state yet.
        currentRecordRecovered = !recoveryFinished && !isChannelRecovered(channel);
    }

    /** Records a step of the given channel. */
    public void step(int channel) {
        steps[channel]++;
    }
}
