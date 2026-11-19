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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import javax.sql.DataSource;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import io.github.pgmqspring.core.PgmqException;
import io.github.pgmqspring.core.QueueInfo;
import io.github.pgmqspring.core.QueueNames;
import io.github.pgmqspring.core.archive.ArchiveCleanupResult.Outcome;
import io.github.pgmqspring.core.client.PgmqOperations;

/**
 * Deletes archived messages older than a retention, in bounded batches, under a Postgres advisory
 * lock so that only one runner cleans a database at a time however many application instances
 * call it.
 *
 * <p>Each batch is its own short transaction on the given {@link DataSource}, which must be the
 * one the {@link PgmqOperations} uses. The lock is never waited for: a runner that finds it taken
 * reports {@link Outcome#SKIPPED}. A runner that dies releases it with its session or transaction,
 * so it can never block the next one. Partitioned queues are left alone, because
 * {@code pg_partman}'s retention already drops their old partitions.
 *
 * <p>With {@link ArchiveLockScope#SESSION} a run holds one connection for the lock while its
 * batches use another, so the pool needs at least two.
 */
public class ArchiveCleaner {

    private static final Log logger = LogFactory.getLog(ArchiveCleaner.class);

    private static final String SQL_TRY_SESSION_LOCK = "select pg_try_advisory_lock(?::bigint)";

    private static final String SQL_SESSION_UNLOCK = "select pg_advisory_unlock(?::bigint)";

    private static final String SQL_TRY_TRANSACTION_LOCK = "select pg_try_advisory_xact_lock(?::bigint)";

    private static final int LOCK_HELD_ELSEWHERE = -1;

    private final PgmqOperations pgmq;

    private final DataSource dataSource;

    private final ArchiveCleanupOptions options;

    private final JdbcTemplate jdbcTemplate;

    private final TransactionTemplate batchTransaction;

    private final Set<String> reportedQueues = ConcurrentHashMap.newKeySet();

    private volatile ArchiveCleanupListener listener = new ArchiveCleanupListener() {
    };

    /**
     * Creates a cleaner.
     *
     * @param pgmq the client whose {@code purgeArchive} deletes each batch
     * @param dataSource the {@code DataSource} that client uses
     */
    public ArchiveCleaner(PgmqOperations pgmq, DataSource dataSource, ArchiveCleanupOptions options) {
        this.pgmq = pgmq;
        this.dataSource = dataSource;
        this.options = options;
        this.jdbcTemplate = new JdbcTemplate(dataSource);
        this.batchTransaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        this.batchTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /** Sets the listener told about deleted batches, failed queues and finished runs. */
    public void setListener(ArchiveCleanupListener listener) {
        this.listener = listener;
    }

    /**
     * Cleans one queue's archive.
     *
     * @see #clean(Map)
     */
    public ArchiveCleanupResult clean(String queue, Duration retention) {
        return clean(Map.of(queue, retention));
    }

    /**
     * Removes, from each queue's archive, every message archived longer ago than that queue's
     * retention, one queue at a time. A queue that fails is logged and reported to the listener,
     * and the run carries on with the next.
     *
     * @param retentions the retention of each queue to clean, by queue name
     * @throws PgmqException if the lock or the list of queues cannot be obtained
     */
    public ArchiveCleanupResult clean(Map<String, Duration> retentions) {
        retentions.forEach((queue, retention) -> {
            QueueNames.validate(queue);
            if (retention.isNegative() || retention.isZero()) {
                throw new IllegalArgumentException("The archive retention of queue '" + queue + "' must be positive");
            }
        });
        ArchiveCleanupResult result = (this.options.lockScope() == ArchiveLockScope.SESSION)
                ? cleanUnderSessionLock(retentions) : cleanQueues(retentions);
        notifyListener((listener) -> listener.onRun(result));
        return result;
    }

    private ArchiveCleanupResult cleanUnderSessionLock(Map<String, Duration> retentions) {
        try (Connection connection = this.dataSource.getConnection()) {
            boolean autoCommit = connection.getAutoCommit();
            if (!autoCommit) {
                // Otherwise the lock statement opens a transaction that stays idle for the whole run.
                connection.setAutoCommit(true);
            }
            try {
                if (!lockFunction(connection, SQL_TRY_SESSION_LOCK)) {
                    return new ArchiveCleanupResult(Outcome.SKIPPED, Map.of());
                }
                try {
                    return cleanQueues(retentions);
                }
                finally {
                    releaseSessionLock(connection);
                }
            }
            finally {
                if (!autoCommit && !connection.isClosed()) {
                    connection.setAutoCommit(false);
                }
            }
        }
        catch (SQLException ex) {
            throw new PgmqException("The archive cleanup lock could not be taken: " + ex.getMessage(), ex);
        }
    }

    private void releaseSessionLock(Connection connection) {
        try {
            lockFunction(connection, SQL_SESSION_UNLOCK);
        }
        catch (SQLException ex) {
            // A pooled connection returned with the lock still held would keep every later run out
            // until the pool retires it. Ending the session makes Postgres release the lock.
            logger.warn("The archive cleanup lock could not be released; closing its connection instead", ex);
            try {
                connection.abort(Runnable::run);
            }
            catch (SQLException abortFailure) {
                logger.warn("The archive cleanup lock's connection could not be closed", abortFailure);
            }
        }
    }

    private boolean lockFunction(Connection connection, String sql) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, this.options.lockKey());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }

    private ArchiveCleanupResult cleanQueues(Map<String, Duration> retentions) {
        Map<String, QueueInfo> existing = this.pgmq.listQueues().stream()
                .collect(Collectors.toMap((info) -> QueueNames.normalize(info.name()), (info) -> info, (a, b) -> a));
        Map<String, Long> deleted = new LinkedHashMap<>();
        for (Map.Entry<String, Duration> entry : retentions.entrySet()) {
            String queue = entry.getKey();
            QueueInfo info = existing.get(QueueNames.normalize(queue));
            if (info == null) {
                reportOnce(queue, "does not exist");
                continue;
            }
            if (info.partitioned()) {
                reportOnce(queue, "is partitioned, so pg_partman's retention applies to it");
                continue;
            }
            try {
                Outcome outcome = cleanQueue(queue, entry.getValue(), deleted);
                if (outcome != Outcome.COMPLETED) {
                    return new ArchiveCleanupResult(outcome, deleted);
                }
            }
            catch (RuntimeException ex) {
                logger.warn("Archive cleanup of queue '" + queue + "' failed; it is retried on the next run", ex);
                notifyListener((listener) -> listener.onQueueFailure(queue, ex));
            }
        }
        return new ArchiveCleanupResult(Outcome.COMPLETED, deleted);
    }

    private Outcome cleanQueue(String queue, Duration retention, Map<String, Long> deleted) {
        int batchSize = this.options.batchSize();
        while (true) {
            if (Thread.currentThread().isInterrupted()) {
                return Outcome.STOPPED;
            }
            int batch = deleteBatch(queue, retention, batchSize);
            if (batch == LOCK_HELD_ELSEWHERE) {
                return Outcome.SKIPPED;
            }
            if (batch > 0) {
                deleted.merge(queue, (long) batch, Long::sum);
                notifyListener((listener) -> listener.onDeleted(queue, batch));
            }
            if (batch < batchSize) {
                return Outcome.COMPLETED;
            }
        }
    }

    private int deleteBatch(String queue, Duration retention, int batchSize) {
        Integer batch = this.batchTransaction.execute((status) -> {
            if (this.options.lockScope() == ArchiveLockScope.TRANSACTION && !Boolean.TRUE.equals(this.jdbcTemplate
                    .queryForObject(SQL_TRY_TRANSACTION_LOCK, Boolean.class, this.options.lockKey()))) {
                return LOCK_HELD_ELSEWHERE;
            }
            return this.pgmq.purgeArchive(queue, retention, batchSize);
        });
        return (batch != null) ? batch : 0;
    }

    private void reportOnce(String queue, String reason) {
        if (this.reportedQueues.add(queue)) {
            logger.warn("Archive cleanup skips queue '" + queue + "': it " + reason);
        }
    }

    private void notifyListener(Consumer<ArchiveCleanupListener> callback) {
        try {
            callback.accept(this.listener);
        }
        catch (RuntimeException ex) {
            logger.warn("An archive cleanup listener failed", ex);
        }
    }
}
