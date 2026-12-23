package com.wiggle.server.engine;

import com.wiggle.jdbc.JdbcStorage;
import com.wiggle.postgres.PostgresDialect;
import com.wiggle.tests.TestDb;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * {@link BacklogReportTest} on a real PostgreSQL, with partial indexes on the backlog. Opt-in:
 *
 * <pre>
 *   WIGGLE_TEST_PG_URL=jdbc:postgresql://localhost:5433/wiggle \
 *   WIGGLE_TEST_PG_USER=wiggle WIGGLE_TEST_PG_PASSWORD=wiggle \
 *     ./gradlew :tests:test --tests "com.wiggle.server.engine.PostgresBacklogReportTest"
 * </pre>
 */
@EnabledIfEnvironmentVariable(named = "WIGGLE_TEST_PG_URL", matches = ".+")
class PostgresBacklogReportTest extends BacklogReportTest {

    @Override protected JdbcStorage storage() {
        return new JdbcStorage(TestDb.url("PG"), TestDb.user("PG"), TestDb.password("PG"), 4, new PostgresDialect());
    }
}
