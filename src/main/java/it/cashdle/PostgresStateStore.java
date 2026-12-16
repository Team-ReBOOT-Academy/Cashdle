package it.cashdle;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.flywaydb.core.Flyway;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.core.env.Environment;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import it.cashdle.PlatformEvents.RecommendationResult;
import it.cashdle.RecommendationMessage.Prepared;

final class PostgresStateStore {
    private final PGSimpleDataSource dataSource = new PGSimpleDataSource();
    private final JsonMapper json;
    private final KafkaSettings settings;
    private boolean migrated;

    PostgresStateStore(Environment env, JsonMapper json, KafkaSettings settings) {
        this.json = json;
        this.settings = settings;
        dataSource.setServerNames(new String[]{env.getProperty("DB_HOST", "127.0.0.1")});
        dataSource.setPortNumbers(new int[]{env.getProperty("DB_PORT", Integer.class, 5432)});
        dataSource.setDatabaseName(env.getProperty("DB_NAME", "cashdle"));
        dataSource.setUser(env.getProperty("DB_USER", "cashdle"));
        String password = env.getProperty("DB_PASSWORD");
        if (password == null || password.isBlank()) {
            throw new IllegalArgumentException("Missing environment variable DB_PASSWORD");
        }
        dataSource.setPassword(password);
        dataSource.setConnectTimeout(3);
        dataSource.setSocketTimeout(8);
    }

    Connection connect() throws SQLException {
        if (!migrated) {
            Flyway.configure().dataSource(dataSource).load().migrate();
            migrated = true;
        }
        Connection connection = dataSource.getConnection();
        try {
            connection.setAutoCommit(false);
            verifyIdentity(connection);
            connection.commit();
            return connection;
        } catch (SQLException | RuntimeException error) {
            try {
                connection.close();
            } catch (SQLException closing) {
                error.addSuppressed(closing);
            }
            throw error;
        }
    }

    private void verifyIdentity(Connection connection) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO strategy_identity (account_id, group_id, strategy_id, service_name)
                VALUES (?, ?, ?, ?) ON CONFLICT (singleton) DO NOTHING
                """)) {
            insert.setString(1, settings.accountId);
            insert.setString(2, settings.groupId);
            insert.setString(3, settings.strategyId);
            insert.setString(4, settings.serviceName);
            insert.executeUpdate();
        }
        try (var select = connection.createStatement();
             var row = select.executeQuery("SELECT account_id, group_id, strategy_id, service_name FROM strategy_identity")) {
            if (!row.next() || !settings.accountId.equals(row.getString("account_id"))
                    || !settings.groupId.equals(row.getString("group_id"))
                    || !settings.strategyId.equals(row.getString("strategy_id"))
                    || !settings.serviceName.equals(row.getString("service_name"))) {
                throw new SQLException("Database belongs to another strategy identity", "22023");
            }
        }
    }

    boolean saveCandle(Connection connection, ClosedCandle candle, String sourceEvent, long started)
            throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO candle (event_id, run_id, ticker, sequence_number, candle_time, event)
                VALUES (?, ?, ?, ?, CAST(? AS timestamptz), CAST(? AS jsonb))
                ON CONFLICT (event_id) DO NOTHING
                """)) {
            insert.setString(1, candle.eventId());
            insert.setString(2, candle.runId());
            insert.setString(3, candle.ticker());
            insert.setLong(4, candle.sequenceNumber());
            insert.setString(5, candle.candleTime().toString());
            insert.setString(6, sourceEvent);
            if (insert.executeUpdate() == 0) {
                return false;
            }
        }
        String runId = candle.runId();
        String ticker = candle.ticker();
        try (var insert = connection.prepareStatement("""
                INSERT INTO strategy_state (run_id, ticker) VALUES (?, ?)
                ON CONFLICT (run_id, ticker) DO NOTHING
                """)) {
            insert.setString(1, runId);
            insert.setString(2, ticker);
            insert.executeUpdate();
        }
        var strategy = new OpeningRangeReclaim();
        var previous = lockState(connection, runId, ticker);
        if (previous != null) {
            strategy.restore(runId, ticker, previous);
        }
        var decision = strategy.onCandle(candle);
        saveSnapshot(connection, runId, ticker, strategy.snapshot(runId, ticker));
        var prepared = RecommendationMessage.prepare(candle, settings, started, decision);
        try (var insert = connection.prepareStatement("""
                INSERT INTO recommendation (source_event_id, recommendation_id, event_id, message)
                VALUES (?, ?, ?, CAST(? AS jsonb))
                """)) {
            insert.setString(1, prepared.sourceEventId());
            insert.setObject(2, UUID.fromString(prepared.recommendationId()));
            insert.setObject(3, UUID.fromString(prepared.eventId()));
            insert.setString(4, encode(prepared));
            insert.executeUpdate();
        }
        return true;
    }

    private OpeningRangeReclaim.Snapshot lockState(Connection connection, String runId, String ticker)
            throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT snapshot FROM strategy_state WHERE run_id = ? AND ticker = ? FOR UPDATE
                """)) {
            select.setString(1, runId);
            select.setString(2, ticker);
            try (var row = select.executeQuery()) {
                String snapshot = row.next() ? row.getString(1) : null;
                return snapshot == null ? null : decode(snapshot, OpeningRangeReclaim.Snapshot.class);
            }
        }
    }

    private void saveSnapshot(Connection connection, String runId, String ticker,
                              OpeningRangeReclaim.Snapshot snapshot) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE strategy_state SET last_sequence_number = ?, snapshot = CAST(? AS jsonb)
                WHERE run_id = ? AND ticker = ?
                """)) {
            update.setLong(1, snapshot.lastSequence());
            update.setString(2, encode(snapshot));
            update.setString(3, runId);
            update.setString(4, ticker);
            update.executeUpdate();
        }
    }

    boolean saveResult(Connection connection, RecommendationResult result, String causationId) throws SQLException {
        String runId = result.runId();
        String ticker = result.instrument();
        try (var select = connection.prepareStatement("""
                SELECT 1 FROM recommendation r JOIN candle c ON c.event_id = r.source_event_id
                WHERE r.recommendation_id = ? AND r.event_id::text = ? AND c.event_id = ?
                    AND c.run_id = ? AND c.ticker = ? AND c.sequence_number = ?
                """)) {
            select.setObject(1, UUID.fromString(result.recommendationId()));
            select.setString(2, causationId);
            select.setString(3, result.sourceEventId());
            select.setString(4, runId);
            select.setString(5, ticker);
            select.setLong(6, result.sequenceNumber());
            try (var row = select.executeQuery()) {
                if (!row.next()) {
                    return false;
                }
            }
        }
        var previous = lockState(connection, runId, ticker);
        if (previous == null || result.sequenceNumber() <= previous.lastResultSequence()
                || result.sequenceNumber() > previous.lastSequence()) {
            return false;
        }
        var strategy = new OpeningRangeReclaim();
        strategy.restore(runId, ticker, previous);
        strategy.onPortfolioResult(runId, ticker, result.sequenceNumber(), result.accountPortfolio().positionQuantity());
        saveSnapshot(connection, runId, ticker, strategy.snapshot(runId, ticker));
        return true;
    }

    List<Prepared> pending(Connection connection) throws SQLException {
        try (var select = connection.createStatement();
             var rows = select.executeQuery("""
                     SELECT message FROM recommendation
                     WHERE published_at IS NULL ORDER BY delivery_order LIMIT 100
                     FOR UPDATE
                     """)) {
            var pending = new ArrayList<Prepared>();
            while (rows.next()) {
                pending.add(decode(rows.getString(1), Prepared.class));
            }
            return pending;
        }
    }

    void markPublished(Connection connection, List<Prepared> batch) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE recommendation SET published_at = now() WHERE recommendation_id = ?
                """)) {
            for (Prepared prepared : batch) {
                update.setObject(1, UUID.fromString(prepared.recommendationId()));
                update.addBatch();
            }
            update.executeBatch();
        }
    }

    private String encode(Object value) throws SQLException {
        try {
            return json.writeValueAsString(value);
        } catch (JacksonException error) {
            throw new SQLException("Unable to serialize persistent state", error);
        }
    }

    private <T> T decode(String value, Class<T> type) throws SQLException {
        try {
            return json.readValue(value, type);
        } catch (JacksonException error) {
            throw new SQLException("Unable to deserialize persistent state", error);
        }
    }
}
