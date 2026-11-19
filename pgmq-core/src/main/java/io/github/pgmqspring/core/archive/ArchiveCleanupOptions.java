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
 * How an {@link ArchiveCleaner} deletes and locks.
 *
 * @param batchSize the most archived messages one statement deletes
 * @param lockKey the advisory lock key shared by every instance that cleans the same database
 * @param lockScope how the lock is held
 */
public record ArchiveCleanupOptions(int batchSize, long lockKey, ArchiveLockScope lockScope) {

    /** The default batch size. */
    public static final int DEFAULT_BATCH_SIZE = 10_000;

    /** The default lock key. */
    public static final long DEFAULT_LOCK_KEY = 7_263_527_312L;

    public ArchiveCleanupOptions {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        // PGMQ takes advisory locks of its own keyed by hashtext(...), a 32-bit value, in the same
        // single-key lock space. A key outside that range can never collide with them.
        if (lockKey >= Integer.MIN_VALUE && lockKey <= Integer.MAX_VALUE) {
            throw new IllegalArgumentException("lockKey must be outside the 32-bit integer range, which PGMQ's "
                    + "own advisory locks use");
        }
        if (lockScope == null) {
            throw new IllegalArgumentException("lockScope must not be null");
        }
    }

    /** Batches of {@value #DEFAULT_BATCH_SIZE} under a session lock with the default key. */
    public static ArchiveCleanupOptions defaults() {
        return new ArchiveCleanupOptions(DEFAULT_BATCH_SIZE, DEFAULT_LOCK_KEY, ArchiveLockScope.SESSION);
    }
}
