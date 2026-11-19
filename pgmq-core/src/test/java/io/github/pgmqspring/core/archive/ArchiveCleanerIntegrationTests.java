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
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import javax.sql.DataSource;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import io.github.pgmqspring.core.PgmqContainerSupport;
import io.github.pgmqspring.core.QueueNotFoundException;
import io.github.pgmqspring.core.RecordingOperations;
import io.github.pgmqspring.core.archive.ArchiveCleanupResult.Outcome;
import io.github.pgmqspring.core.client.PgmqTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.awaitility.Awaitility.await;

/** {@code purgeArchive} and the {@link ArchiveCleaner}: what is deleted, in which batches, and under which lock. */
class ArchiveCleanerIntegrationTests {

    private static final Duration RETENTION = Duration.ofDays(1);

    private static PgmqTemplate pgmq;

    private static DataSource dataSource;

    private static JdbcTemplate jdbc;

    @BeforeAll
    static void setUp() {
        pgmq = PgmqContainerSupport.template();
        dataSource = PgmqContainerSupport.dataSource();
        jdbc = PgmqContainerSupport.jdbc();
    }

    /** A key of its own per test, outside the 32-bit range, so tests never contend for one lock. */
    private static long lockKey() {
        return ThreadLocalRandom.current().nextLong(1L << 33, Long.MAX_VALUE);
    }

    private static ArchiveCleaner cleaner(int batchSize, long lockKey, ArchiveLockScope scope) {
        return new ArchiveCleaner(pgmq, dataSource, new ArchiveCleanupOptions(batchSize, lockKey, scope));
    }

    /** Archives {@code old} messages as if two days ago and {@code recent} ones now. */
    private static String archiveWith(int old, int recent) {
        String queue = PgmqContainerSupport.newQueue("archive");
        List<Long> oldIds = new ArrayList<>();
        for (int i = 0; i < old; i++) {
            oldIds.add(pgmq.send(queue, "old-" + i));
        }
        for (int i = 0; i < recent; i++) {
            pgmq.archive(queue, pgmq.send(queue, "recent-" + i));
        }
        pgmq.archive(queue, oldIds);
        for (Long id : oldIds) {
            jdbc.update("update pgmq.a_" + queue + " set archived_at = archived_at - interval '2 days' "
                    + "where msg_id = ?", id);
        }
        return queue;
    }

    private static int archived(String queue) {
        return PgmqContainerSupport.countRows("pgmq.a_" + queue);
    }

    private static int archivedRecently(String queue) {
        Integer count = jdbc.queryForObject("select count(*) from pgmq.a_" + queue
                + " where archived_at > now() - interval '1 hour'", Integer.class);
        return (count != null) ? count : 0;
    }

    private static boolean tryLock(Connection connection, String function, long key) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("select " + function + "(?::bigint)")) {
            statement.setLong(1, key);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }

    /**
     * Whether any session holds the lock. Asked of {@code pg_locks} rather than by trying the lock,
     * because the pool may hand back the very connection holding it, and advisory locks are
     * re-entrant within a session.
     */
    private static boolean held(long key) {
        Boolean held = jdbc.queryForObject("select exists (select 1 from pg_locks where locktype = 'advisory' "
                + "and objsubid = 1 and ((classid::bigint << 32) | objid::bigint) = ?::bigint)", Boolean.class, key);
        return Boolean.TRUE.equals(held);
    }

    @Test
    void purgeArchiveRemovesOnlyMessagesOlderThanTheRetentionOldestFirstUpToTheLimit() {
        String queue = archiveWith(5, 3);

        assertThat(pgmq.purgeArchive(queue, RETENTION, 2)).isEqualTo(2);
        assertThat(pgmq.purgeArchive(queue, RETENTION, 100)).isEqualTo(3);
        assertThat(pgmq.purgeArchive(queue, RETENTION, 100)).isZero();

        assertThat(archived(queue)).isEqualTo(3);
        assertThat(archivedRecently(queue)).isEqualTo(3);
        assertThat(pgmq.purgeArchive(queue, Duration.ZERO, 100)).isEqualTo(3);
        assertThat(PgmqContainerSupport.countRows("pgmq.q_" + queue)).isZero();
    }

    @Test
    void purgeArchiveRejectsAMissingQueueAndInvalidArguments() {
        String missing = PgmqContainerSupport.uniqueQueueName("no_archive");

        assertThatExceptionOfType(QueueNotFoundException.class)
                .isThrownBy(() -> pgmq.purgeArchive(missing, RETENTION, 10));
        assertThatIllegalArgumentException().isThrownBy(() -> pgmq.purgeArchive("q", Duration.ofSeconds(-1), 10));
        assertThatIllegalArgumentException().isThrownBy(() -> pgmq.purgeArchive("q", RETENTION, 0));
    }

    @Test
    void theCleanerDeletesInBatchesUntilNothingOldIsLeft() {
        String queue = archiveWith(10, 2);
        List<Integer> batches = new CopyOnWriteArrayList<>();
        ArchiveCleaner cleaner = cleaner(3, lockKey(), ArchiveLockScope.SESSION);
        cleaner.setListener(new ArchiveCleanupListener() {
            @Override
            public void onDeleted(String q, int deleted) {
                batches.add(deleted);
            }
        });

        ArchiveCleanupResult result = cleaner.clean(queue, RETENTION);

        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(result.deleted()).containsExactly(Map.entry(queue, 10L));
        assertThat(batches).containsExactly(3, 3, 3, 1);
        assertThat(archived(queue)).isEqualTo(2);
    }

    @Test
    void eachQueueKeepsItsOwnRetention() {
        String shortLived = archiveWith(4, 1);
        String longLived = archiveWith(4, 1);
        Map<String, Duration> retentions = new LinkedHashMap<>();
        retentions.put(shortLived, RETENTION);
        retentions.put(longLived, Duration.ofDays(30));

        ArchiveCleanupResult result = cleaner(100, lockKey(), ArchiveLockScope.SESSION).clean(retentions);

        assertThat(result.deleted()).containsExactly(Map.entry(shortLived, 4L));
        assertThat(archived(shortLived)).isEqualTo(1);
        assertThat(archived(longLived)).isEqualTo(5);
    }

    @Test
    void aQueueThatIsMissingOrFailsDoesNotStopTheOthers() {
        String missing = PgmqContainerSupport.uniqueQueueName("archive_missing");
        String broken = archiveWith(2, 0);
        String healthy = archiveWith(2, 0);
        RecordingOperations failing = new RecordingOperations(pgmq);
        failing.failNext(1, "purgeArchive"::equals);
        List<String> failures = new CopyOnWriteArrayList<>();
        ArchiveCleaner cleaner = new ArchiveCleaner(failing.proxy(), dataSource,
                new ArchiveCleanupOptions(100, lockKey(), ArchiveLockScope.SESSION));
        cleaner.setListener(new ArchiveCleanupListener() {
            @Override
            public void onQueueFailure(String queue, Throwable error) {
                failures.add(queue);
            }
        });
        Map<String, Duration> retentions = new LinkedHashMap<>();
        retentions.put(missing, RETENTION);
        retentions.put(broken, RETENTION);
        retentions.put(healthy, RETENTION);

        ArchiveCleanupResult result = cleaner.clean(retentions);

        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(result.deleted()).containsExactly(Map.entry(healthy, 2L));
        assertThat(failures).containsExactly(broken);
    }

    @Test
    void aRunIsSkippedWhileAnotherHoldsTheSessionLock() throws SQLException {
        String queue = archiveWith(3, 0);
        long key = lockKey();
        ArchiveCleaner cleaner = cleaner(100, key, ArchiveLockScope.SESSION);

        try (Connection other = dataSource.getConnection()) {
            assertThat(tryLock(other, "pg_try_advisory_lock", key)).isTrue();
            assertThat(cleaner.clean(queue, RETENTION).outcome()).isEqualTo(Outcome.SKIPPED);
            assertThat(archived(queue)).isEqualTo(3);
            tryLock(other, "pg_advisory_unlock", key);
        }

        assertThat(cleaner.clean(queue, RETENTION).deleted()).containsExactly(Map.entry(queue, 3L));
    }

    @Test
    void aRunIsSkippedWhileAnotherHoldsTheTransactionLock() throws SQLException {
        String queue = archiveWith(3, 0);
        long key = lockKey();
        ArchiveCleaner cleaner = cleaner(100, key, ArchiveLockScope.TRANSACTION);

        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            assertThat(tryLock(other, "pg_try_advisory_xact_lock", key)).isTrue();
            assertThat(cleaner.clean(queue, RETENTION).outcome()).isEqualTo(Outcome.SKIPPED);
            assertThat(archived(queue)).isEqualTo(3);
            other.rollback();
            other.setAutoCommit(true);
        }

        assertThat(cleaner.clean(queue, RETENTION).deleted()).containsExactly(Map.entry(queue, 3L));
    }

    @Test
    void theSessionLockIsReleasedWhenARunFails() throws SQLException {
        long key = lockKey();
        RecordingOperations failing = new RecordingOperations(pgmq);
        failing.failNext(1, "listQueues"::equals);
        ArchiveCleaner cleaner = new ArchiveCleaner(failing.proxy(), dataSource,
                new ArchiveCleanupOptions(100, key, ArchiveLockScope.SESSION));

        assertThatExceptionOfType(RuntimeException.class)
                .isThrownBy(() -> cleaner.clean(archiveWith(1, 0), RETENTION));

        assertThat(held(key)).as("lock released").isFalse();
    }

    @Test
    void aLockHolderWhoseBackendDiesDoesNotBlockTheNextRun() throws SQLException {
        String queue = archiveWith(2, 0);
        long key = lockKey();
        PostgreSQLContainer database = PgmqContainerSupport.container();
        Connection holder = DriverManager.getConnection(database.getJdbcUrl(), database.getUsername(),
                database.getPassword());
        assertThat(tryLock(holder, "pg_try_advisory_lock", key)).isTrue();
        int holderPid;
        try (PreparedStatement statement = holder.prepareStatement("select pg_backend_pid()");
                ResultSet result = statement.executeQuery()) {
            result.next();
            holderPid = result.getInt(1);
        }

        jdbc.queryForObject("select pg_terminate_backend(?)", Boolean.class, holderPid);

        ArchiveCleanupResult result = cleaner(100, key, ArchiveLockScope.SESSION).clean(queue, RETENTION);

        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(result.deleted()).containsExactly(Map.entry(queue, 2L));
    }

    @Test
    void aRunInterruptedBetweenBatchesStopsAndReleasesTheLock() throws SQLException {
        String queue = archiveWith(6, 0);
        long key = lockKey();
        ArchiveCleaner cleaner = cleaner(2, key, ArchiveLockScope.SESSION);
        cleaner.setListener(new ArchiveCleanupListener() {
            @Override
            public void onDeleted(String q, int deleted) {
                Thread.currentThread().interrupt();
            }
        });

        ArchiveCleanupResult result;
        try {
            result = cleaner.clean(queue, RETENTION);
        }
        finally {
            Thread.interrupted();
        }

        assertThat(result.outcome()).isEqualTo(Outcome.STOPPED);
        assertThat(result.deleted()).containsExactly(Map.entry(queue, 2L));
        assertThat(archived(queue)).isEqualTo(4);
        assertThat(held(key)).as("lock released").isFalse();
    }

    @Test
    void twoScheduledInstancesNeverCleanAtTheSameTimeAndDeleteEveryRowOnce() throws InterruptedException {
        String queue = archiveWith(30, 0);
        long key = lockKey();
        AtomicInteger cleaning = new AtomicInteger();
        AtomicInteger overlaps = new AtomicInteger();
        AtomicLong deleted = new AtomicLong();
        List<ArchiveCleanupScheduler> instances = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            ArchiveCleaner cleaner = cleaner(2, key, ArchiveLockScope.SESSION);
            cleaner.setListener(new ArchiveCleanupListener() {
                @Override
                public void onDeleted(String q, int batch) {
                    if (cleaning.incrementAndGet() > 1) {
                        overlaps.incrementAndGet();
                    }
                    deleted.addAndGet(batch);
                    try {
                        Thread.sleep(50);
                    }
                    catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                    cleaning.decrementAndGet();
                }
            });
            instances.add(new ArchiveCleanupScheduler(cleaner, Map.of(queue, RETENTION), Duration.ofMillis(100)));
        }
        try {
            instances.forEach(ArchiveCleanupScheduler::start);
            await().atMost(Duration.ofSeconds(30)).until(() -> archived(queue) == 0);
        }
        finally {
            instances.forEach(ArchiveCleanupScheduler::stop);
        }

        assertThat(overlaps).as("batches of the two instances overlapping").hasValue(0);
        assertThat(deleted).hasValue(30);
        assertThat(instances).noneMatch(ArchiveCleanupScheduler::isRunning);
    }

    @Test
    void invalidOptionsAreRejected() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new ArchiveCleanupOptions(0, ArchiveCleanupOptions.DEFAULT_LOCK_KEY,
                        ArchiveLockScope.SESSION));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new ArchiveCleanupOptions(10, 42, ArchiveLockScope.SESSION))
                .withMessageContaining("32-bit");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> cleaner(10, lockKey(), ArchiveLockScope.SESSION).clean("q", Duration.ZERO));
    }
}
