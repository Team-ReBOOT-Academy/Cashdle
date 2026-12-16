package it.cashdle;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@EnabledIfEnvironmentVariable(named = "CASHDLE_RESTART_TEST", matches = "true")
class PostgresRecoveryIT {
    private static final String REQUEST = "account.registration.request";
    private static final String REGISTRATION = "account.registration.result";
    private static final String CANDLE = "market.candle.test";
    private static final String RECOMMENDATION = "strategy.recommendation.created";
    private static final String RESULT = "strategy.recommendation.result";
    private static final String TEST_BROKER = "127.0.0.1:19093";
    private static final String TEST_GROUP = "cashdle-local-stage5";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private ObjectNode fixture;
    private final Path jar = Path.of("target/cashdle-0.1.0.jar").toAbsolutePath();
    private KafkaConsumer<String, String> consumer;
    private KafkaProducer<String, String> producer;
    private Process service;
    private int starts;

    @Test
    void restoresWarmupOutboxAndPositionAfterServiceRestarts() throws Exception {
        require(Files.isRegularFile(jar), "Run mvn package to build the service before the restart test");
        fixture = (ObjectNode) JSON.readTree(Files.readString(Path.of("src/test/resources/events/candle.json")));
        Properties props = new Properties();
        props.put("bootstrap.servers", TEST_BROKER);
        try (var admin = Admin.create(props)) {
            admin.createTopics(List.of(REQUEST, REGISTRATION, CANDLE, RECOMMENDATION, RESULT, "account.service.heartbeat")
                    .stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(20, TimeUnit.SECONDS);
        }
        try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer());
             var producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
            var topics = List.of(new TopicPartition(REQUEST, 0), new TopicPartition(RECOMMENDATION, 0));
            consumer.assign(topics);
            consumer.seekToBeginning(topics);
            this.consumer = consumer;
            this.producer = producer;
            try {
                run();
            } finally {
                stop();
            }
        }
    }

    private void run() throws Exception {
        assertSql("SELECT count(*) FROM information_schema.tables WHERE table_schema='public'", "0");
        start();
        assertSql("SELECT count(*) FROM flyway_schema_history WHERE success AND version IN ('1','2')", "2");
        for (int seq = 1; seq <= 10; seq++) {
            candleAndCheck(seq, seq, "MAIN_SESSION_WARMUP", 100, 110, 102, "HOLD", seq);
        }
        awaitOffset(CANDLE, 10);
        assertSql("SELECT last_sequence_number FROM strategy_state", "10");
        stop();

        var env = new StandardEnvironment();
        var properties = new HashMap<String, Object>(childEnvironment());
        env.getPropertySources().addFirst(new MapPropertySource("restart-test", properties));
        var store = new PostgresStateStore(env, JSON, new KafkaSettings(env, "cashdle-test"));
        String raw = candle(11, 11, "MAIN_SESSION_WARMUP", 100, 110, 102);
        ClosedCandle next = ClosedCandle.fromJson(JSON.readTree(raw));
        String pendingId;
        try (var db = store.connect()) {
            store.saveCandle(db, next, raw, System.nanoTime());
            db.rollback();
            assertSql("SELECT count(*) FROM candle", "10");
            assertSql("SELECT last_sequence_number FROM strategy_state", "10");
            store.saveCandle(db, next, raw, System.nanoTime());
            db.commit();
            assertSql("SELECT count(*) FROM recommendation WHERE published_at IS NULL", "1");
            pendingId = query("SELECT recommendation_id FROM recommendation WHERE source_event_id='stage5-candle-11'");
        }
        start();
        var resumed = expectRecommendation(11, "HOLD", 11);
        require(pendingId.equals(resumed.path("payload").path("recommendationId").asString()), "outbox ID changed");
        send(CANDLE, candle(10, 10, "MAIN_SESSION_WARMUP", 100, 110, 102));
        send(CANDLE, raw);
        awaitOffset(CANDLE, 12);
        assertSql("SELECT count(*) FROM recommendation", "11");
        for (int seq = 12; seq <= 15; seq++) {
            candleAndCheck(seq, seq, "MAIN_SESSION_WARMUP", 100, 110, 102, "HOLD", seq);
        }
        var buy = candleAndCheck(16, 16, "MAIN_SESSION", 99, 104, 101, "BUY", 15);
        reportResult(buy, 10);
        awaitOffset(RESULT, 1);
        assertSql("SELECT snapshot->>'positionShares' FROM strategy_state", "10");
        stop();

        start();
        var sell = candleAndCheck(17, 500, "FLATTEN", 101, 105, 102, "SELL", 15);
        var metadata = sell.path("payload").path("metadata");
        require("CLOSE".equals(metadata.path("positionEffect").asString())
                && metadata.path("targetPosition").asInt() == 0, "missing CLOSE");
        reportResult(sell, 0);
        awaitOffset(RESULT, 2);
        var finalHold = candleAndCheck(18, 501, "FLATTEN", 101, 105, 102, "HOLD", 15);
        require(finalHold.path("payload").path("suggestedQuantity").asInt() == 0, "position not closed");
        awaitOffset(CANDLE, 19);
        assertSql("SELECT count(*) FROM recommendation WHERE published_at IS NOT NULL", "18");
        assertSql("SELECT count(*) FROM candle c JOIN recommendation r ON c.event_id=r.source_event_id", "18");
        assertSql("SELECT snapshot->>'positionShares' FROM strategy_state", "0");
        assertSql("SELECT last_sequence_number FROM strategy_state", "18");
        System.out.println("PASS: empty database -> Flyway V1/V2 -> atomic rollback -> restart at 10/15 -> original outbox ID at 11/15 -> two duplicates skipped -> BUY restored after another restart -> FLATTEN -> position 0");
    }

    private void start() throws Exception {
        String executable = System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java";
        String java = Path.of(System.getProperty("java.home"), "bin", executable).toString();
        Path log = Path.of("target/stage5-child-" + (++starts) + ".log");
        var process = new ProcessBuilder(java, "-jar", jar.toString())
                .redirectErrorStream(true).redirectOutput(log.toFile());
        process.environment().putAll(childEnvironment());
        service = process.start();
        JsonNode request = next(REQUEST);
        ObjectNode response = envelope(REGISTRATION, request);
        var payload = (ObjectNode) response.get("payload");
        payload.put("status", "REGISTERED");
        send(REGISTRATION, response.toString());
    }

    private static Map<String, String> childEnvironment() {
        return Map.ofEntries(
                Map.entry("DB_HOST", "127.0.0.1"),
                Map.entry("HOST", "127.0.0.1"),
                Map.entry("PORT", "18085"),
                Map.entry("KAFKA_ENABLED", "true"),
                Map.entry("KAFKA_BOOTSTRAP_SERVERS", TEST_BROKER),
                Map.entry("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
                Map.entry("KAFKA_USERNAME", "EXAMPLE-NOT-A-REAL-KEY"),
                Map.entry("KAFKA_GROUP_ID", TEST_GROUP),
                Map.entry("KAFKA_AUTO_OFFSET_RESET", "earliest"),
                Map.entry("ACCOUNT_ID", "student-test"),
                Map.entry("ACCOUNT_NAME", "Test Student"),
                Map.entry("GROUP_ID", "group-test"),
                Map.entry("STRATEGY_ID", "cashdle-opening-range-reclaim"),
                Map.entry("SERVICE_NAME", "cashdle-test"),
                Map.entry("CANDLE_TOPIC", CANDLE),
                Map.entry("KAFKA_REGISTRATION_REQUEST_TOPIC", REQUEST),
                Map.entry("KAFKA_REGISTRATION_RESULT_TOPIC", REGISTRATION),
                Map.entry("KAFKA_RECOMMENDATION_TOPIC", RECOMMENDATION),
                Map.entry("KAFKA_RECOMMENDATION_RESULT_TOPIC", RESULT),
                Map.entry("KAFKA_HEARTBEAT_TOPIC", "account.service.heartbeat"));
    }

    private void stop() throws Exception {
        if (service != null && service.isAlive()) {
            service.destroyForcibly();
            require(service.waitFor(10, TimeUnit.SECONDS), "app would not stop");
        }
    }

    private JsonNode candleAndCheck(int seq, int minute, String phase, int low, int high, int close,
                                   String signal, int warmed) throws Exception {
        send(CANDLE, candle(seq, minute, phase, low, high, close));
        return expectRecommendation(seq, signal, warmed);
    }

    private JsonNode expectRecommendation(int seq, String signal, int warmed) {
        JsonNode event = next(RECOMMENDATION);
        JsonNode payload = event.path("payload");
        require(("stage5-candle-" + seq).equals(payload.path("sourceEventId").asString()), "misordered or duplicate output: " + seq);
        require(signal.equals(payload.path("signal").asString()), "unexpected signal: " + seq);
        require(warmed == payload.path("metadata").path("openingCandles").asInt(), "warmup state lost: " + seq);
        return event;
    }

    private String candle(int seq, int minute, String phase, int low, int high, int close) {
        var event = (ObjectNode) fixture.deepCopy();
        event.put("eventId", "stage5-candle-" + seq);
        event.put("correlationId", "stage5-" + seq);
        var payload = (ObjectNode) event.get("payload");
        payload.put("sequenceNumber", seq);
        payload.put("candleTime", Instant.parse("2026-04-01T07:00:00Z").plusSeconds(60L * minute).toString());
        payload.put("sessionPhase", phase);
        payload.put("low", Integer.toString(low));
        payload.put("high", Integer.toString(high));
        payload.put("open", Integer.toString(close));
        payload.put("close", Integer.toString(close));
        return event.toString();
    }

    private void reportResult(JsonNode recommendation, int position) throws Exception {
        ObjectNode result = envelope(RESULT, recommendation);
        var payload = (ObjectNode) result.get("payload");
        payload.put("recommendationStatus", "ACCEPTED");
        payload.put("accountSignal", payload.path("signal").asString());
        var execution = payload.putObject("accountExecution");
        execution.put("status", "EXECUTED");
        execution.put("quantity", 10);
        payload.putObject("accountPortfolio").put("positionQuantity", position);
        send(RESULT, result.toString());
    }

    private ObjectNode envelope(String type, JsonNode request) {
        var response = JSON.createObjectNode();
        response.put("eventId", UUID.randomUUID().toString());
        response.put("eventType", type);
        response.put("schemaVersion", "1.0");
        response.put("occurredAt", Instant.now().toString());
        response.put("correlationId", request.path("correlationId").asString());
        response.put("causationId", request.path("eventId").asString());
        response.put("producer", "local-test-platform");
        response.set("payload", request.get("payload").deepCopy());
        return response;
    }

    private JsonNode next(String topic) {
        Instant deadline = Instant.now().plusSeconds(65);
        while (Instant.now().isBefore(deadline)) {
            for (var record : consumer.poll(Duration.ofMillis(200))) {
                if (topic.equals(record.topic())) {
                    return JSON.readTree(record.value());
                }
            }
        }
        throw new AssertionError("timed out waiting for " + topic + " after start " + starts);
    }

    private void send(String topic, String value) throws Exception {
        producer.send(new ProducerRecord<>(topic, "SBER", value)).get(5, TimeUnit.SECONDS);
    }

    private static void awaitOffset(String topic, long expected) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", TEST_BROKER))) {
            Instant deadline = Instant.now().plusSeconds(8);
            while (Instant.now().isBefore(deadline)) {
                var offsets = admin.listConsumerGroupOffsets(TEST_GROUP)
                        .partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS);
                var present = offsets.get(new TopicPartition(topic, 0));
                if (present != null && present.offset() >= expected) {
                    return;
                }
                Thread.sleep(100);
            }
            throw new AssertionError("missing Kafka offset " + topic + " " + expected);
        }
    }

    private static String query(String sql) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + System.getenv("DB_PORT") + "/" + System.getenv("DB_NAME");
        try (var connection = DriverManager.getConnection(url, System.getenv("DB_USER"), System.getenv("DB_PASSWORD"));
             var statement = connection.createStatement();
             var rows = statement.executeQuery(sql)) {
            require(rows.next(), "no SQL row");
            return rows.getString(1);
        }
    }

    private static void assertSql(String sql, String expected) throws Exception {
        require(expected.equals(query(sql)), "unexpected SQL result for " + sql);
    }

    private static void require(boolean valid, String why) {
        if (!valid) {
            throw new AssertionError(why);
        }
    }
}
