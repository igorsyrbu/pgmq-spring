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

import java.util.Map;

import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.postgresql.PostgreSQLContainer;

import io.github.pgmqspring.core.PgmqContainerSupport;
import io.github.pgmqspring.core.client.PgmqTemplate;
import io.github.pgmqspring.core.convert.JacksonPayloadConverter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/** A transactional container refuses a transaction manager whose transactions cannot cover PGMQ's statements. */
class TransactionManagerCheckTests {

    private static DataSource otherDataSource() {
        PostgreSQLContainer database = PgmqContainerSupport.container();
        return new DriverManagerDataSource(database.getJdbcUrl(), database.getUsername(), database.getPassword());
    }

    private static PgmqMessageListenerContainer<Map> build(PgmqTemplate pgmq, PlatformTransactionManager manager) {
        return PgmqMessageListenerContainer.builder(pgmq, "tx_check", Map.class)
                .options(ConsumerOptions.builder().transactional(true).build())
                .transactionManager(manager)
                .handler((message) -> {
                })
                .build();
    }

    @Test
    void aTransactionManagerOfAnotherDataSourceIsRefused() {
        PgmqTemplate pgmq = PgmqContainerSupport.template();

        assertThatIllegalArgumentException()
                .isThrownBy(() -> build(pgmq, new DataSourceTransactionManager(otherDataSource())))
                .withMessageContaining("manages a different DataSource than the PgmqTemplate");
    }

    @Test
    void theTransactionManagerOfTheTemplatesDataSourceIsAcceptedThroughATransactionAwareProxy() {
        DataSource pool = PgmqContainerSupport.dataSource();
        PgmqTemplate proxied = new PgmqTemplate(new TransactionAwareDataSourceProxy(pool), new JacksonPayloadConverter());
        DataSourceTransactionManager manager = new DataSourceTransactionManager(pool);

        assertThat(proxied.sharesTransactionsWith(manager)).isTrue();
        assertThat(build(proxied, manager).getQueue()).isEqualTo("tx_check");
        assertThat(PgmqContainerSupport.template().sharesTransactionsWith(manager)).isTrue();
    }
}
