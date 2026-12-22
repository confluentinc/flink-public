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

package org.apache.flink.streaming.api.operators;

import org.apache.flink.annotation.Internal;

/**
 * Per-channel progress of a network input, as seen by the operator that consumes it.
 *
 * <p>Records, watermarks, watermark statuses and the end of partition of a channel are delivered in
 * the order the producer emitted them. A channel <i>steps</i> on every watermark and every
 * watermark status it delivers, regardless of whether the watermark advances or the status changes,
 * and when it reaches the end of its partition. A step of a channel that is observed after a record
 * of that channel therefore implies that every element the producer emitted before the step,
 * including records emitted together with that record, has been delivered.
 *
 * <p>Step counters live in memory only and start at 0 in every run of the task (restore, failover,
 * restart). Channel indices are only meaningful within a single run of the task.
 *
 * <p>All methods must be called from the task thread.
 */
@Internal
public interface InputChannelProgress {

    /** Returns the number of input channels. */
    int getNumberOfChannels();

    /** Returns the index of the channel of the record that is currently processed. */
    int getCurrentChannel();

    /**
     * Returns whether the record that is currently processed was read from recovered channel state,
     * i.e. it was in flight when the restored checkpoint was taken.
     */
    boolean isCurrentRecordRecovered();

    /**
     * Returns the number of steps the given channel has taken in this run of the task. The absolute
     * value has no meaning; only an increase between two calls does.
     */
    long getSteps(int channel);

    /** Returns whether every channel has consumed its recovered channel state. */
    boolean isRecoveryFinished();
}
