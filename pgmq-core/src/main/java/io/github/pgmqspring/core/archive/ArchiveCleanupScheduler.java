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

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;
import org.springframework.context.SmartLifecycle;

/**
 * Runs an {@link ArchiveCleaner} repeatedly on one background thread, with a fixed delay between
 * runs so that runs of one instance never overlap. The first run starts after
 * {@link #FIRST_RUN_DELAY}, or after the interval when that is shorter.
 *
 * <p>Every instance of an application may run one: the cleaner's lock decides which of them
 * cleans. Stopping interrupts the run, which ends between two batches.
 */
public class ArchiveCleanupScheduler implements SmartLifecycle {

    /** The longest wait before the first run, so short-lived deployments still get cleaned. */
    public static final Duration FIRST_RUN_DELAY = Duration.ofMinutes(1);

    private static final Log logger = LogFactory.getLog(ArchiveCleanupScheduler.class);

    private static final Duration STOP_TIMEOUT = Duration.ofSeconds(10);

    private final ArchiveCleaner cleaner;

    private final Map<String, Duration> retentions;

    private final Duration interval;

    private @Nullable ScheduledExecutorService executor;

    /**
     * Creates a scheduler.
     *
     * @param retentions the retention of each queue to clean, by queue name
     * @param interval the delay between the end of one run and the start of the next
     */
    public ArchiveCleanupScheduler(ArchiveCleaner cleaner, Map<String, Duration> retentions, Duration interval) {
        if (interval.isNegative() || interval.isZero()) {
            throw new IllegalArgumentException("interval must be positive");
        }
        this.cleaner = cleaner;
        this.retentions = Map.copyOf(retentions);
        this.interval = interval;
    }

    @Override
    public synchronized void start() {
        if (this.executor != null || this.retentions.isEmpty()) {
            return;
        }
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor((task) -> {
            Thread thread = new Thread(task, "pgmq-archive-cleanup");
            thread.setDaemon(true);
            return thread;
        });
        long delay = this.interval.toMillis();
        scheduler.scheduleWithFixedDelay(this::runOnce, Math.min(delay, FIRST_RUN_DELAY.toMillis()), delay,
                TimeUnit.MILLISECONDS);
        this.executor = scheduler;
    }

    private void runOnce() {
        try {
            ArchiveCleanupResult result = this.cleaner.clean(this.retentions);
            if (logger.isDebugEnabled()) {
                logger.debug("Archive cleanup " + result.outcome() + ", deleted " + result.deleted());
            }
        }
        catch (RuntimeException ex) {
            logger.warn("Archive cleanup failed; it is retried in " + this.interval, ex);
        }
    }

    @Override
    public synchronized void stop() {
        ScheduledExecutorService scheduler = this.executor;
        if (scheduler == null) {
            return;
        }
        this.executor = null;
        scheduler.shutdownNow();
        try {
            if (!scheduler.awaitTermination(STOP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                logger.warn("The archive cleanup did not stop within " + STOP_TIMEOUT);
            }
        }
        catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public synchronized boolean isRunning() {
        return this.executor != null;
    }
}
