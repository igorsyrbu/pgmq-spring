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

package io.github.pgmqspring.core.consumer;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import io.github.pgmqspring.core.ListenerContainers;
import io.github.pgmqspring.core.PgmqContainerSupport;
import io.github.pgmqspring.core.PgmqMessage;
import io.github.pgmqspring.core.client.PgmqTemplate;
import io.github.pgmqspring.core.client.ReadOptions;

import static io.github.pgmqspring.core.PgmqContainerSupport.newQueue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A message another consumer has taken in the meantime - after a lease lapsed, or after a rolled-back
 * pop made it visible again - is not dead-lettered or counted a second time.
 */
class ConcurrentSettlementIntegrationTests {

    private static PgmqTemplate pgmq;

    private static PlatformTransactionManager transactionManager;

    @RegisterExtension
    final ListenerContainers containers = new ListenerContainers();

    @BeforeAll
    static void setUp() {
        pgmq = PgmqContainerSupport.template();
        transactionManager = new DataSourceTransactionManager(PgmqContainerSupport.dataSource());
    }

    private static int readCount(String queue, long id) {
        Integer count = PgmqContainerSupport.jdbc()
                .queryForObject("select read_ct from pgmq.q_" + queue + " where msg_id = ?", Integer.class, id);
        return (count != null) ? count : -1;
    }

    @Test
    void aMessageAnotherConsumerAlreadyHandledIsNotDeadLettered() throws InterruptedException {
        String queue = newQueue("dlq_once");
        String deadLetters = newQueue("dlq_once_dlq");
        long id = pgmq.send(queue, "slow");
        CountDownLatch handling = new CountDownLatch(1);
        CountDownLatch otherConsumerDone = new CountDownLatch(1);
        AtomicInteger deadLettered = new AtomicInteger();
        AtomicInteger failures = new AtomicInteger();

        this.containers.start(PgmqMessageListenerContainer.builder(pgmq, queue, String.class)
                .options(ConsumerOptions.builder()
                        .batchSize(1)
                        .visibilityTimeout(Duration.ofSeconds(1))
                        .maxAttempts(1)
                        .failureAction(FailureAction.DEAD_LETTER)
                        .deadLetterQueue(deadLetters)
                        .pollDelay(Duration.ofMillis(50))
                        .build())
                .transactionManager(transactionManager)
                .listener(new ConsumerListener() {
                    @Override
                    public void onFailure(String q, PgmqMessage<?> message, Duration took, Throwable error) {
                        failures.incrementAndGet();
                    }

                    @Override
                    public void onDeadLettered(String q, PgmqMessage<?> message, String dlq, String reason) {
                        deadLettered.incrementAndGet();
                    }
                })
                .handler((message) -> {
                    handling.countDown();
                    otherConsumerDone.await(30, TimeUnit.SECONDS);
                    throw new IllegalStateException("too late");
                })
                .build());

        assertThat(handling.await(30, TimeUnit.SECONDS)).isTrue();
        // The lease lapses while the handler is still busy: another consumer takes and handles it.
        await().atMost(Duration.ofSeconds(20)).until(() -> !pgmq.read(queue, ReadOptions.defaults()
                .visibilityTimeout(Duration.ofSeconds(30))).isEmpty());
        assertThat(pgmq.delete(queue, id)).isTrue();
        otherConsumerDone.countDown();

        await().atMost(Duration.ofSeconds(20)).until(() -> failures.get() == 1);
        await().pollDelay(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(pgmq.metrics(deadLetters).queueLength()).isZero();
            assertThat(deadLettered).hasValue(0);
        });
    }

    @Test
    void aRollbackRetryCountsNothingOnceTheReadCountHasMoved() {
        String queue = newQueue("retry_once");
        long id = pgmq.send(queue, "m");

        assertThat(pgmq.retryAfterRollback(queue, id, 0, Duration.ZERO)).isTrue();
        assertThat(readCount(queue, id)).isEqualTo(1);
        assertThat(pgmq.retryAfterRollback(queue, id, 0, Duration.ZERO)).as("counted by someone else").isFalse();
        assertThat(readCount(queue, id)).isEqualTo(1);
        assertThat(pgmq.retryAfterRollback(queue, id + 1_000_000, 0, Duration.ZERO)).isFalse();
    }
}
