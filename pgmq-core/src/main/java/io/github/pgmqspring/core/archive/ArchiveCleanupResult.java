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

import java.util.Map;

/**
 * What one {@link ArchiveCleaner#clean} run did.
 *
 * @param outcome how the run ended
 * @param deleted archived messages removed, by queue; queues with nothing to remove are absent
 */
public record ArchiveCleanupResult(Outcome outcome, Map<String, Long> deleted) {

    public ArchiveCleanupResult {
        deleted = Map.copyOf(deleted);
    }

    /** Archived messages removed across every queue. */
    public long totalDeleted() {
        return this.deleted.values().stream().mapToLong(Long::longValue).sum();
    }

    /** How a cleanup run ended. */
    public enum Outcome {

        /** Every queue was cleaned, or failed and was reported on its own. */
        COMPLETED,

        /** Another runner held the lock, so this one left the remaining work to it. */
        SKIPPED,

        /** The run was interrupted between batches, for example at shutdown. */
        STOPPED
    }
}
