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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link InputChannelProgressTracker}. */
class InputChannelProgressTrackerTest {

    @Test
    void testSteps() {
        InputChannelProgressTracker progress = new InputChannelProgressTracker(2);
        assertThat(progress.getNumberOfChannels()).isEqualTo(2);

        progress.step(1);
        progress.step(1);
        assertThat(progress.getSteps(0)).isZero();
        assertThat(progress.getSteps(1)).isEqualTo(2);
    }

    @Test
    void testWithoutRecoveryCheckNothingIsRecovered() {
        InputChannelProgressTracker progress = new InputChannelProgressTracker(2);

        progress.setCurrentChannel(1);
        assertThat(progress.getCurrentChannel()).isOne();
        assertThat(progress.isCurrentRecordRecovered()).isFalse();
        assertThat(progress.isRecoveryFinished()).isTrue();
    }

    @Test
    void testRecoveryStatus() {
        InputChannelProgressTracker progress = new InputChannelProgressTracker(2);
        boolean[] recovering = {true, false};
        progress.setChannelRecoveredCheck(c -> !recovering[c]);

        progress.setCurrentChannel(0);
        assertThat(progress.isCurrentRecordRecovered()).isTrue();
        progress.setCurrentChannel(1);
        assertThat(progress.isCurrentRecordRecovered()).isFalse();
        assertThat(progress.isRecoveryFinished()).isFalse();

        recovering[0] = false;
        progress.setCurrentChannel(0);
        assertThat(progress.isCurrentRecordRecovered()).isFalse();
        assertThat(progress.isRecoveryFinished()).isTrue();
    }

    @Test
    void testRecoveredChannelsAreNotCheckedAgain() {
        InputChannelProgressTracker progress = new InputChannelProgressTracker(3);
        boolean[] recovering = {true, false, true};
        int[] checks = new int[3];
        progress.setChannelRecoveredCheck(
                c -> {
                    checks[c]++;
                    return !recovering[c];
                });

        // channel 0 is still recovering, so the scan stops there
        assertThat(progress.isRecoveryFinished()).isFalse();
        assertThat(checks).containsExactly(1, 0, 0);

        progress.setCurrentChannel(1);
        progress.setCurrentChannel(1);
        assertThat(checks).containsExactly(1, 1, 0);

        recovering[0] = false;
        assertThat(progress.isRecoveryFinished()).isFalse();
        assertThat(checks).containsExactly(2, 1, 1);

        recovering[2] = false;
        assertThat(progress.isRecoveryFinished()).isTrue();
        progress.setCurrentChannel(0);
        progress.setCurrentChannel(2);
        assertThat(progress.isRecoveryFinished()).isTrue();
        assertThat(checks).containsExactly(2, 1, 2);
    }
}
