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

package io.github.pgmqspring.autoconfigure;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.sql.DataSource;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import io.github.pgmqspring.core.QueueKind;
import io.github.pgmqspring.core.QueueNames;
import io.github.pgmqspring.core.archive.ArchiveCleaner;
import io.github.pgmqspring.core.archive.ArchiveCleanupOptions;
import io.github.pgmqspring.core.archive.ArchiveCleanupScheduler;
import io.github.pgmqspring.core.client.PgmqOperations;

/**
 * Schedules the removal of old archived messages when {@code pgmq.archive-cleanup.enabled=true},
 * for the queues under {@code pgmq.queues} that set {@code archive-cleanup: true}.
 *
 * <p>The cleaner deletes through the {@link PgmqOperations} bean and takes its lock and batch
 * transactions on the {@code DataSource} PGMQ is configured with ({@code pgmq.datasource}, or the
 * primary one), so a custom client must use that same {@code DataSource}.
 */
@AutoConfiguration(after = PgmqAutoConfiguration.class)
@ConditionalOnBean(PgmqOperations.class)
@ConditionalOnProperty(prefix = "pgmq", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnBooleanProperty("pgmq.archive-cleanup.enabled")
@EnableConfigurationProperties(PgmqProperties.class)
public class PgmqArchiveCleanupAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public ArchiveCleaner pgmqArchiveCleaner(PgmqOperations pgmq, PgmqProperties properties,
            BeanFactory beanFactory) {
        PgmqProperties.ArchiveCleanup cleanup = properties.getArchiveCleanup();
        if (cleanup.getBatchSize() <= 0) {
            throw new IllegalStateException("pgmq.archive-cleanup.batch-size must be positive");
        }
        long lockKey = cleanup.getLockKey();
        if (lockKey >= Integer.MIN_VALUE && lockKey <= Integer.MAX_VALUE) {
            throw new IllegalStateException("pgmq.archive-cleanup.lock-key must be outside the 32-bit integer "
                    + "range, which PGMQ's own advisory locks use");
        }
        ArchiveCleanupOptions options =
                new ArchiveCleanupOptions(cleanup.getBatchSize(), lockKey, cleanup.getLockScope());
        DataSource dataSource = PgmqAutoConfiguration.resolveDataSource(properties, beanFactory);
        return new ArchiveCleaner(pgmq, dataSource, options);
    }

    @Bean
    @ConditionalOnMissingBean
    public ArchiveCleanupScheduler pgmqArchiveCleanupScheduler(ArchiveCleaner cleaner, PgmqProperties properties) {
        Duration interval = properties.getArchiveCleanup().getInterval();
        if (!isPositive(interval)) {
            throw new IllegalStateException("pgmq.archive-cleanup.interval must be positive");
        }
        return new ArchiveCleanupScheduler(cleaner, retentions(properties), interval);
    }

    /** The retention of every queue that opts in, keyed by queue name, failing on invalid settings. */
    static Map<String, Duration> retentions(PgmqProperties properties) {
        Duration fallback = properties.getArchiveCleanup().getRetention();
        if (!isPositive(fallback)) {
            throw new IllegalStateException("pgmq.archive-cleanup.retention must be positive");
        }
        Map<String, Duration> retentions = new LinkedHashMap<>();
        List<PgmqProperties.Queue> queues = properties.getQueues();
        for (int i = 0; i < queues.size(); i++) {
            PgmqProperties.Queue queue = queues.get(i);
            String property = "pgmq.queues[" + i + "]";
            Duration retention = queue.getArchiveRetention();
            if (!queue.isArchiveCleanup()) {
                if (retention != null) {
                    throw new IllegalStateException(property + ".archive-retention is set but " + property
                            + ".archive-cleanup is not true");
                }
                continue;
            }
            String name = queue.getName();
            if (name == null || name.isBlank()) {
                throw new IllegalStateException(property + ".name is required");
            }
            QueueNames.validate(name);
            if (queue.getKind() == QueueKind.PARTITIONED) {
                throw new IllegalStateException(property + ".archive-cleanup cannot be used with a partitioned "
                        + "queue: its retention-interval already removes old archive partitions");
            }
            if (retention != null && !isPositive(retention)) {
                throw new IllegalStateException(property + ".archive-retention must be positive");
            }
            retentions.put(name, (retention != null) ? retention : fallback);
        }
        return retentions;
    }

    private static boolean isPositive(Duration duration) {
        return !duration.isNegative() && !duration.isZero();
    }
}
