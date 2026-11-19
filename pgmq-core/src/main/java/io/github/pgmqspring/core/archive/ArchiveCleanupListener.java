/*
 * Copyright 2026 the pgmq-spring authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package io.github.pgmqspring.core.archive;

/**
 * Callbacks from an {@link ArchiveCleaner}, for metrics. They run on the cleaning thread;
 * exceptions they throw are swallowed and logged.
 */
public interface ArchiveCleanupListener {

    /** One batch removed {@code deleted} archived messages of {@code queue}. */
    default void onDeleted(String queue, int deleted) {
    }

    /** Cleaning {@code queue} failed; the run carries on with the next queue. */
    default void onQueueFailure(String queue, Throwable error) {
    }

    /** A run ended. */
    default void onRun(ArchiveCleanupResult result) {
    }
}
