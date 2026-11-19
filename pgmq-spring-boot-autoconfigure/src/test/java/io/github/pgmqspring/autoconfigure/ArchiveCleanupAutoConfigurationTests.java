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
import java.util.List;

import javax.sql.DataSource;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration;
import org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration;
import org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.github.pgmqspring.core.PgmqContainerSupport;
import io.github.pgmqspring.core.archive.ArchiveCleaner;
import io.github.pgmqspring.core.archive.ArchiveCleanupScheduler;
import io.github.pgmqspring.core.client.PgmqTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The archive cleanup under Boot's auto-configuration: off by default, driven by pgmq.queues, and validated. */
class ArchiveCleanupAutoConfigurationTests {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    MetricsAutoConfiguration.class,
                    CompositeMeterRegistryAutoConfiguration.class,
                    SimpleMetricsExportAutoConfiguration.class,
                    PgmqAutoConfiguration.class,
                    PgmqArchiveCleanupAutoConfiguration.class,
                    PgmqMetricsAutoConfiguration.class))
            .withUserConfiguration(DataSourceConfiguration.class);

    private static final PgmqTemplate pgmq = PgmqContainerSupport.template();

    /** A queue with {@code old} messages archived two days ago and one archived now. */
    private static String archiveWithOld(int old) {
        String queue = PgmqContainerSupport.newQueue("boot_archive");
        for (int i = 0; i < old; i++) {
            pgmq.archive(queue, pgmq.send(queue, "old-" + i));
        }
        PgmqContainerSupport.jdbc().update("update pgmq.a_" + queue
                + " set archived_at = archived_at - interval '2 days'");
        pgmq.archive(queue, pgmq.send(queue, "recent"));
        return queue;
    }

    private static int archived(String queue) {
        return PgmqContainerSupport.countRows("pgmq.a_" + queue);
    }

    @Test
    void nothingIsCleanedUnlessEnabled() {
        String queue = archiveWithOld(2);

        this.runner.withPropertyValues("pgmq.queues[0].name=" + queue, "pgmq.queues[0].archive-cleanup=true")
                .run((context) -> {
                    assertThat(context).hasNotFailed().doesNotHaveBean(ArchiveCleaner.class)
                            .doesNotHaveBean(ArchiveCleanupScheduler.class);
                    assertThat(archived(queue)).isEqualTo(3);
                });
    }

    @Test
    void optedInQueuesAreCleanedOnScheduleAndCounted() {
        String cleaned = archiveWithOld(4);
        String kept = archiveWithOld(4);
        String ownRetention = archiveWithOld(4);

        this.runner.withPropertyValues("pgmq.archive-cleanup.enabled=true", "pgmq.archive-cleanup.retention=1d",
                "pgmq.archive-cleanup.interval=200ms", "pgmq.archive-cleanup.batch-size=3",
                "pgmq.queues[0].name=" + cleaned, "pgmq.queues[0].archive-cleanup=true",
                "pgmq.queues[1].name=" + kept,
                "pgmq.queues[2].name=" + ownRetention, "pgmq.queues[2].archive-cleanup=true",
                "pgmq.queues[2].archive-retention=30d").run((context) -> {
                    assertThat(context).hasNotFailed();
                    MeterRegistry registry = context.getBean(MeterRegistry.class);
                    await().atMost(Duration.ofSeconds(20)).until(() -> archived(cleaned) == 1);
                    await().atMost(Duration.ofSeconds(20)).until(() -> registry.find("pgmq.archive.cleanup.deleted")
                            .tag("queue", cleaned).counter() != null
                            && registry.get("pgmq.archive.cleanup.deleted").tag("queue", cleaned).counter()
                                    .count() == 4);
                    await().atMost(Duration.ofSeconds(20)).until(() -> registry.find("pgmq.archive.cleanup.runs")
                            .tag("outcome", "completed").counter() != null);
                    assertThat(archived(kept)).isEqualTo(5);
                    assertThat(archived(ownRetention)).isEqualTo(5);
                });
    }

    @Test
    void invalidSettingsFailStartupNamingTheProperty() {
        String queue = PgmqContainerSupport.uniqueQueueName("boot_archive_invalid");
        List<List<String>> cases = List.of(
                List.of("pgmq.queues[0].archive-retention=1d", "pgmq.queues[0].archive-cleanup is not true"),
                List.of("pgmq.queues[0].archive-cleanup=true,pgmq.queues[0].archive-retention=0s",
                        "pgmq.queues[0].archive-retention must be positive"),
                List.of("pgmq.queues[0].archive-cleanup=true,pgmq.queues[0].kind=partitioned",
                        "cannot be used with a partitioned queue"),
                List.of("pgmq.archive-cleanup.retention=0s", "pgmq.archive-cleanup.retention must be positive"),
                List.of("pgmq.archive-cleanup.interval=0s", "pgmq.archive-cleanup.interval must be positive"),
                List.of("pgmq.archive-cleanup.lock-key=42", "pgmq.archive-cleanup.lock-key must be outside"),
                List.of("pgmq.archive-cleanup.batch-size=0", "pgmq.archive-cleanup.batch-size must be positive"));
        for (List<String> invalid : cases) {
            this.runner.withPropertyValues("pgmq.archive-cleanup.enabled=true", "pgmq.queues[0].name=" + queue)
                    .withPropertyValues(invalid.get(0).split(","))
                    .run((context) -> assertThat(context).as(invalid.get(0)).hasFailed().getFailure()
                            .rootCause().hasMessageContaining(invalid.get(1)));
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DataSourceConfiguration {

        /** The shared pool must outlive each context the runner closes. */
        @Bean(destroyMethod = "")
        DataSource dataSource() {
            return PgmqContainerSupport.dataSource();
        }
    }
}
