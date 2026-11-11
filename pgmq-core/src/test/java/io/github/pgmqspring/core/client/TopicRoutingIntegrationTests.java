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

package io.github.pgmqspring.core.client;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.github.pgmqspring.core.PgmqContainerSupport;
import io.github.pgmqspring.core.PgmqException;
import io.github.pgmqspring.core.PgmqMessage;
import io.github.pgmqspring.core.TopicBinding;
import io.github.pgmqspring.core.UnsupportedPgmqFeatureException;

import static io.github.pgmqspring.core.PgmqContainerSupport.countRows;
import static io.github.pgmqspring.core.PgmqContainerSupport.newQueue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Topic routing: bindings, fan-out sends and their behaviour on PGMQ versions without it. */
class TopicRoutingIntegrationTests {

    record Order(String id, int quantity) {
    }

    private static PgmqTemplate pgmq;

    @BeforeAll
    static void setUp() {
        pgmq = PgmqContainerSupport.template();
    }

    @Test
    void aTopicSendReachesEveryQueueWhoseBindingMatches() {
        assumeTrue(pgmq.capabilities().topicRouting(), "topic routing needs PGMQ 1.11.0");
        String topic = PgmqContainerSupport.uniqueName("t");
        String created = newQueue("topic_created");
        String all = newQueue("topic_all");
        String other = newQueue("topic_other");
        pgmq.bindTopic(topic + ".*.created", created);
        pgmq.bindTopic(topic + ".#", all);
        pgmq.bindTopic(topic + ".eu.cancelled", other);
        pgmq.bindTopic(topic + ".#", all);

        assertThat(pgmq.queuesRoutedBy(topic + ".eu.created")).containsExactlyInAnyOrder(created, all);
        int reached = pgmq.sendTopic(topic + ".eu.created", new Order("A-1", 2),
                SendOptions.none().withHeader("tenant", "acme"));

        assertThat(reached).isEqualTo(2);
        for (String queue : List.of(created, all)) {
            List<PgmqMessage<Order>> read = pgmq.read(queue, ReadOptions.defaults(), Order.class);
            assertThat(read).hasSize(1);
            assertThat(read.get(0).payload()).isEqualTo(new Order("A-1", 2));
            assertThat(read.get(0).headers()).isEqualTo(Map.of("tenant", "acme"));
        }
        assertThat(countRows("pgmq.q_" + other)).isZero();
        assertThat(pgmq.sendTopic(topic + "x.unbound", new Order("A-2", 1))).isZero();
    }

    @Test
    void bindingsAreListedAndRemoved() {
        assumeTrue(pgmq.capabilities().topicRouting(), "topic routing needs PGMQ 1.11.0");
        String topic = PgmqContainerSupport.uniqueName("t");
        String queue = newQueue("topic_bindings");
        pgmq.bindTopic(topic + ".a", queue);
        pgmq.bindTopic(topic + ".b.#", queue);

        assertThat(pgmq.listTopicBindings(queue)).extracting(TopicBinding::pattern)
                .containsExactly(topic + ".a", topic + ".b.#");
        assertThat(pgmq.listTopicBindings()).extracting(TopicBinding::queue).contains(queue);
        assertThat(pgmq.listTopicBindings(queue)).allSatisfy((binding) -> {
            assertThat(binding.queue()).isEqualTo(queue);
            assertThat(binding.boundAt()).isNotNull();
        });

        assertThat(pgmq.unbindTopic(topic + ".a", queue)).isTrue();
        assertThat(pgmq.unbindTopic(topic + ".a", queue)).isFalse();
        assertThat(pgmq.listTopicBindings(queue)).extracting(TopicBinding::pattern).containsExactly(topic + ".b.#");
        assertThat(pgmq.sendTopic(topic + ".a", new Order("A-3", 1))).isZero();
    }

    @Test
    void aTopicSendHonoursADelayAndADeliveryTime() {
        assumeTrue(pgmq.capabilities().topicRouting(), "topic routing needs PGMQ 1.11.0");
        String topic = PgmqContainerSupport.uniqueName("t");
        String queue = newQueue("topic_delayed");
        pgmq.bindTopic(topic + ".#", queue);

        pgmq.sendTopic(topic + ".later", new Order("A-4", 1), SendOptions.none().delay(Duration.ofMinutes(5)));
        pgmq.sendTopicRaw(topic + ".later", "{\"id\":\"A-5\",\"quantity\":1}",
                SendOptions.none().deliverAt(Instant.now().plus(Duration.ofMinutes(5))));

        assertThat(countRows("pgmq.q_" + queue)).isEqualTo(2);
        assertThat(pgmq.read(queue, ReadOptions.defaults())).isEmpty();
    }

    @Test
    void anInvalidRoutingKeyIsRejected() {
        assumeTrue(pgmq.capabilities().topicRouting(), "topic routing needs PGMQ 1.11.0");

        assertThatExceptionOfType(PgmqException.class)
                .isThrownBy(() -> pgmq.sendTopic("orders..created", new Order("A-6", 1)))
                .withMessageContaining("send_topic");
    }

    @Test
    void topicRoutingIsReportedAsUnsupportedOnOlderPgmq() {
        assumeFalse(pgmq.capabilities().topicRouting(), "this PGMQ has topic routing");

        assertThatExceptionOfType(UnsupportedPgmqFeatureException.class)
                .isThrownBy(() -> pgmq.sendTopic("orders.created", new Order("A-7", 1)));
        assertThatExceptionOfType(UnsupportedPgmqFeatureException.class)
                .isThrownBy(() -> pgmq.bindTopic("orders.#", "orders"));
    }
}
