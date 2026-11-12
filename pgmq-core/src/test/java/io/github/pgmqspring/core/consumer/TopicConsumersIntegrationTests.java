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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.github.pgmqspring.core.ListenerContainers;
import io.github.pgmqspring.core.PgmqContainerSupport;
import io.github.pgmqspring.core.client.PgmqTemplate;
import io.github.pgmqspring.core.client.SendOptions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Several application instances consuming one topic at the same time. Each container here stands
 * for one instance: a topic delivers to queues, so instances sharing a queue compete for its
 * messages and instances with a queue each all receive every message.
 *
 * <p>Requires PGMQ 1.11.0+; skipped against older images.
 */
class TopicConsumersIntegrationTests {

    private static final int MESSAGES = 40;

    private static PgmqTemplate pgmq;

    @RegisterExtension
    final ListenerContainers containers = new ListenerContainers();

    private final Set<String> keysInFlight = ConcurrentHashMap.newKeySet();

    private final ConcurrentLinkedQueue<String> keysHandledConcurrently = new ConcurrentLinkedQueue<>();

    @BeforeAll
    static void setUp() {
        pgmq = PgmqContainerSupport.template();
        Assumptions.assumeTrue(pgmq.capabilities().topicRouting(),
                "topic routing requires PGMQ 1.11.0+; installed: " + pgmq.capabilities().version());
    }

    record Event(int seq) {
    }

    record Handled(String instance, int seq, String key) {
    }

    private void startInstance(String instance, String queue, ConsumerOptions options,
            ConcurrentLinkedQueue<Handled> handled) {
        this.containers.start(PgmqMessageListenerContainer.builder(pgmq, queue, Event.class)
                .options(options)
                .handler((message) -> {
                    String key = message.groupKey();
                    if (key != null && !this.keysInFlight.add(key)) {
                        this.keysHandledConcurrently.add(key);
                    }
                    Thread.sleep(20);
                    handled.add(new Handled(instance, message.payload().seq(), key));
                    if (key != null) {
                        this.keysInFlight.remove(key);
                    }
                })
                .build());
    }

    private static ConsumerOptions.Builder fastPolling() {
        return ConsumerOptions.builder()
                .batchSize(1)
                .pollDelay(Duration.ofMillis(20))
                .maxPollDelay(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(30));
    }

    private static List<Integer> everySeq() {
        return IntStream.range(0, MESSAGES).boxed().toList();
    }

    @Test
    void instancesSharingAQueueSplitTheTopicsMessagesWithoutDuplicates() {
        String topic = PgmqContainerSupport.uniqueName("t");
        String queue = PgmqContainerSupport.newQueue("topic_shared");
        pgmq.bindTopic(topic + ".#", queue);
        ConcurrentLinkedQueue<Handled> handled = new ConcurrentLinkedQueue<>();
        startInstance("a", queue, fastPolling().build(), handled);
        startInstance("b", queue, fastPolling().build(), handled);

        for (int seq = 0; seq < MESSAGES; seq++) {
            assertThat(pgmq.sendTopic(topic + ".created", new Event(seq))).isEqualTo(1);
        }

        await().atMost(Duration.ofSeconds(60)).until(() -> handled.size() >= MESSAGES);
        await().pollDelay(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(handled).extracting(Handled::seq)
                        .as("each message handled by exactly one instance")
                        .containsExactlyInAnyOrderElementsOf(everySeq()));
        assertThat(handled).extracting(Handled::instance).as("both instances consumed").contains("a", "b");
        assertThat(pgmq.metrics(queue).queueLength()).isZero();
    }

    @Test
    void instancesWithAQueueEachAllReceiveEveryMessage() {
        String topic = PgmqContainerSupport.uniqueName("t");
        String queueA = PgmqContainerSupport.newQueue("topic_own_a");
        String queueB = PgmqContainerSupport.newQueue("topic_own_b");
        pgmq.bindTopic(topic + ".#", queueA);
        pgmq.bindTopic(topic + ".#", queueB);
        ConcurrentLinkedQueue<Handled> handled = new ConcurrentLinkedQueue<>();
        startInstance("a", queueA, fastPolling().build(), handled);
        startInstance("b", queueB, fastPolling().build(), handled);

        for (int seq = 0; seq < MESSAGES; seq++) {
            assertThat(pgmq.sendTopic(topic + ".created", new Event(seq))).isEqualTo(2);
        }

        await().atMost(Duration.ofSeconds(60)).until(() -> handled.size() >= 2 * MESSAGES);
        for (String instance : List.of("a", "b")) {
            assertThat(handled).filteredOn((h) -> h.instance().equals(instance)).extracting(Handled::seq)
                    .as("instance %s received every message once", instance)
                    .containsExactlyInAnyOrderElementsOf(everySeq());
        }
    }

    @Test
    void groupOrderedInstancesSharingAQueueKeepEachKeyInOrderAcrossInstances() {
        Assumptions.assumeTrue(pgmq.capabilities().groupedReadHead(),
                "read_grouped_head requires PGMQ 1.11.1+; installed: " + pgmq.capabilities().version());
        String topic = PgmqContainerSupport.uniqueName("t");
        String queue = PgmqContainerSupport.newQueue("topic_grouped");
        pgmq.createFifoIndex(queue);
        pgmq.bindTopic(topic + ".#", queue);
        int keys = 3;
        for (int seq = 0; seq < MESSAGES; seq++) {
            pgmq.sendTopic(topic + ".created", new Event(seq), SendOptions.none().group("key-" + seq % keys));
        }

        ConcurrentLinkedQueue<Handled> handled = new ConcurrentLinkedQueue<>();
        ConsumerOptions options = fastPolling().groupOrdered(true).concurrency(2).build();
        startInstance("a", queue, options, handled);
        startInstance("b", queue, options, handled);

        await().atMost(Duration.ofSeconds(60)).until(() -> handled.size() >= MESSAGES);
        assertThat(handled).extracting(Handled::seq).containsExactlyInAnyOrderElementsOf(everySeq());
        Map<String, List<Integer>> byKey = new ConcurrentHashMap<>(handled.stream().collect(
                Collectors.groupingBy(Handled::key, Collectors.mapping(Handled::seq, Collectors.toList()))));
        assertThat(byKey).hasSize(keys);
        assertThat(this.keysHandledConcurrently).as("no key handled by two instances at once").isEmpty();
        byKey.forEach((key, seqs) -> assertThat(seqs).as("%s handled in send order", key).isSorted());
        Set<String> instances = handled.stream().map(Handled::instance).collect(Collectors.toSet());
        assertThat(instances).as("both instances consumed").containsExactlyInAnyOrder("a", "b");
    }
}
