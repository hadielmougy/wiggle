package com.wiggle.postgres;

import com.wiggle.jdbc.JdbcStorage;
import com.wiggle.tests.TestDb;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Migration 41 on PostgreSQL, from a schema that ran full-text migration 30. Opt-in with
 *  {@code WIGGLE_TEST_PG_URL}; the user must be allowed to create databases. */
@EnabledIfEnvironmentVariable(named = "WIGGLE_TEST_PG_URL", matches = ".+")
class PostgresSearchTextRemovalTest {

    @Test @DisplayName("migration 41 drops the search text, its word vector and GIN index, and keeps the documents")
    void migrationOnPostgres() throws Exception {
        String db = "wiggle_fts_" + Long.toHexString(System.nanoTime());
        String base = TestDb.url("PG");
        String url = base.substring(0, base.lastIndexOf('/') + 1) + db;
        try (Connection admin = DriverManager.getConnection(base, TestDb.user("PG"), TestDb.password("PG"));
             Statement s = admin.createStatement()) {
            s.execute("CREATE DATABASE " + db);
        }
        try {
            try (Connection c = DriverManager.getConnection(url, TestDb.user("PG"), TestDb.password("PG"))) {
                c.setAutoCommit(false);
                List<JdbcStorage.Migration> before = new ArrayList<>();
                for (JdbcStorage.Migration m : JdbcStorage.MIGRATIONS) {
                    if (m.version() >= 41) break;
                    before.add(m.version() == 30 ? new JdbcStorage.Migration(m.version(), m.name(), m.sql()) : m);
                }
                JdbcStorage.runMigrations(c, before, new PostgresDialect());
                c.commit();
                try (Statement s = c.createStatement()) {
                    s.execute("INSERT INTO wf_search_doc (instance_id,workflow,version,status,correlation_id,text,"
                            + "created_at,updated_at) VALUES ('wfi.s0.a','w',1,'RUNNING','c','ada lovelace',1,1)");
                }
                c.commit();
                JdbcStorage.runMigrations(c, JdbcStorage.MIGRATIONS, new PostgresDialect());
                c.commit();
                try (Statement s = c.createStatement()) {
                    try (ResultSet rs = s.executeQuery("SELECT status FROM wf_search_doc WHERE instance_id='wfi.s0.a'")) {
                        rs.next();
                        assertEquals("RUNNING", rs.getString(1), "the document survives");
                    }
                    for (String column : List.of("text", "tsv")) {
                        try (ResultSet rs = c.getMetaData().getColumns(null, null, "wf_search_doc", column)) {
                            assertFalse(rs.next(), column + " is gone");
                        }
                    }
                    try (ResultSet rs = s.executeQuery("SELECT 1 FROM pg_indexes WHERE indexname='ix_search_doc_tsv'")) {
                        assertFalse(rs.next(), "the GIN index is gone");
                    }
                }
            }
        } finally {
            try (Connection admin = DriverManager.getConnection(base, TestDb.user("PG"), TestDb.password("PG"));
                 Statement s = admin.createStatement()) {
                s.execute("DROP DATABASE IF EXISTS " + db + " WITH (FORCE)");
            }
        }
    }
}
