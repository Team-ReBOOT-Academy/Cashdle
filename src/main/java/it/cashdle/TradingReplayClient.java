package it.cashdle;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import org.flywaydb.core.api.FlywayException;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import static it.cashdle.PlatformEvents.*;

@Component
@ConditionalOnProperty(name = "cashdle.kafka.enabled", havingValue = "true")
class TradingReplayClient implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(TradingReplayClient.class);
    private static final Duration POLL = Duration.ofMillis(250);
    private static final Duration CLOSE = Duration.ofSeconds(1);
    private final KafkaSettings settings;
    private final PostgresStateStore store;
    private final JsonMapper json;
    private final String appVersion;
    private final String instanceId = UUID.randomUUID().toString();
    private final String startedAt = Instant.now().toString();
    private volatile Status status = new Status("UNKNOWN", "UNKNOWN", "UNKNOWN");
    private volatile boolean running;
    private Thread worker;
    private long candles;
    private long recommendations;
    private Long lastSequence;

    TradingReplayClient(Environment env, JsonMapper json,
                        @Value("${spring.application.name}") String serviceName,
                        @Value("${cashdle.version}") String appVersion) {
        this.settings = new KafkaSettings(env, serviceName);
        this.store = new PostgresStateStore(env, json, settings);
        this.json = json;
        this.appVersion = appVersion;
    }

    String serviceName() { return settings.serviceName; }

    Status status() { return status; }

    @Override
    public void start() {
        running = true;
        worker = Thread.ofPlatform().daemon().name("trading-replay").start(this::run);
    }

    @Override
    public void stop() {
        running = false;
        worker.interrupt();
        try {
            worker.join(6000);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() { return running; }

    private void run() {
        while (running) {
            try (Connection database = store.connect()) {
                status = new Status("UNKNOWN", "UNKNOWN", "UP");
                connect(database);
            } catch (SQLException | FlywayException error) {
                if (!running) {
                    return;
                }
                status = new Status("UNKNOWN", "UNKNOWN", "DOWN");
                LOG.atWarn().addKeyValue("event", "database_retry")
                        .addKeyValue("errorType", error.getClass().getSimpleName())
                        .addKeyValue("sqlState", error instanceof SQLException sql ? sql.getSQLState() : null)
                        .log("Повторное подключение к PostgreSQL");
            } catch (KafkaException | ExecutionException | TimeoutException error) {
                if (!running) {
                    return;
                }
                status = new Status("DOWN", "UNKNOWN", "UP");
                Throwable cause = error instanceof ExecutionException ? error.getCause() : error;
                LOG.atWarn().addKeyValue("event", "kafka_retry")
                        .addKeyValue("errorType", cause.getClass().getSimpleName())
                        .log("Повторное подключение к Kafka");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return;
            }
            if (running) {
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void connect(Connection database) throws InterruptedException, ExecutionException, TimeoutException, SQLException {
        var producer = new KafkaProducer<>(
                settings.producerProperties(), new StringSerializer(), new StringSerializer());
        try {
            var consumer = new KafkaConsumer<>(
                    settings.consumerProperties(), new StringDeserializer(), new StringDeserializer());
            try {
                exchange(consumer, producer, database);
            } finally {
                Thread.interrupted();
                consumer.close(CLOSE);
            }
        } finally {
            producer.close(CLOSE);
        }
    }

    private void exchange(KafkaConsumer<String, String> consumer, KafkaProducer<String, String> producer,
                          Connection database) throws InterruptedException, ExecutionException, TimeoutException, SQLException {
        Session session = new Session();
        consumer.subscribe(List.of(settings.registrationResultTopic, settings.candleTopic,
                        settings.recommendationResultTopic),
                new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    }

                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        if (!session.registered) {
                            consumer.pause(partitions.stream()
                                    .filter(partition -> !partition.topic().equals(settings.registrationResultTopic))
                                    .toList());
                        }
                    }
                });
        while (running) {
            var records = consumer.poll(POLL);
            for (var record : records) {
                handleRecord(record, session, consumer, database);
            }
            if (!records.isEmpty()) {
                database.commit();
            }
            if (session.registered) {
                publishPending(database, producer);
            }
            if (!records.isEmpty()) {
                consumer.commitSync(Duration.ofSeconds(2));
            }
            long now = System.nanoTime();
            if (session.registered && now >= session.nextHeartbeat) {
                send(producer, settings.heartbeatTopic, heartbeat(consumer));
                session.nextHeartbeat = now + Duration.ofSeconds(5).toNanos();
            } else if (!session.registered && !session.rejected && now >= session.nextRegistration
                    && consumer.assignment().stream()
                            .anyMatch(partition -> partition.topic().equals(settings.registrationResultTopic))) {
                send(producer, settings.registrationRequestTopic, session.request);
                status = new Status("UP", "UNKNOWN", "UP");
                session.nextRegistration = now + Duration.ofSeconds(10).toNanos();
                LOG.atInfo().addKeyValue("event", "registration_sent")
                        .addKeyValue("eventId", session.request.eventId())
                        .log("Запрос регистрации принят брокером");
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, String> record, Session session,
                              KafkaConsumer<String, String> consumer, Connection database) throws SQLException {
        try {
            if (record.topic().equals(settings.registrationResultTopic)) {
                if (record.value() != null) {
                    handleRegistration(decode(record.value(), RegistrationResult.class), session, consumer);
                }
            } else if (session.registered && record.topic().equals(settings.candleTopic)) {
                saveCandle(record.value(), database);
            } else if (session.registered && record.topic().equals(settings.recommendationResultTopic)
                    && record.value() != null) {
                handleRecommendationResult(decode(record.value(), RecommendationResult.class), database);
            }
        } catch (ClosedCandle.InvalidCandle error) {
            LOG.atWarn().addKeyValue("event", "invalid_candle").addKeyValue("field", error.getMessage())
                    .addKeyValue("topic", record.topic()).addKeyValue("offset", record.offset())
                    .log("Свеча не прошла проверку контракта");
        } catch (JacksonException error) {
            LOG.atWarn().addKeyValue("event", "invalid_kafka_json")
                    .addKeyValue("topic", record.topic()).addKeyValue("offset", record.offset())
                    .log("Сообщение Kafka пропущено из-за неверного JSON");
        }
    }

    private void handleRecommendationResult(Envelope<RecommendationResult> event, Connection database)
            throws SQLException {
        if (event == null || !event.matches(RECOMMENDATION_RESULT) || !event.payload().isFor(settings)) {
            return;
        }
        RecommendationResult result = event.payload();
        if (!store.saveResult(database, result, event.causationId())) {
            return;
        }
        int position = result.accountPortfolio().positionQuantity();
        if ("BUY".equals(result.accountSignal()) || "SELL".equals(result.accountSignal())) {
            Execution execution = result.accountExecution();
            LOG.atInfo().addKeyValue("event", "trade_result")
                    .addKeyValue("recommendationId", result.recommendationId())
                    .addKeyValue("sourceEventId", result.sourceEventId()).addKeyValue("runId", result.runId())
                    .addKeyValue("ticker", result.instrument()).addKeyValue("sequenceNumber", result.sequenceNumber())
                    .addKeyValue("signal", result.accountSignal())
                    .addKeyValue("executionStatus", execution == null ? "UNKNOWN" : execution.status())
                    .addKeyValue("executedShares", execution == null ? null : execution.quantity())
                    .addKeyValue("positionShares", position).log("Получен результат сделки от Trading Replay");
        }
    }

    private void handleRegistration(Envelope<RegistrationResult> response, Session session,
                                    KafkaConsumer<String, String> consumer) {
        if (session.registered || session.rejected || response == null
                || !response.matches(REGISTRATION_RESULT)
                || !session.request.eventId().equals(response.causationId())
                || !session.request.correlationId().equals(response.correlationId())
                || !response.payload().isFor(settings)) {
            return;
        }
        String decision = response.payload().status();
        if ("REGISTERED".equals(decision)) {
            session.registered = true;
            status = new Status("UP", "UP", "UP");
            consumer.resume(consumer.paused());
            LOG.atInfo().addKeyValue("event", "registration_accepted")
                    .addKeyValue("accountId", settings.accountId).addKeyValue("groupId", settings.groupId)
                    .addKeyValue("strategyId", settings.strategyId).addKeyValue("serviceName", settings.serviceName)
                    .log("Trading Replay подтвердил регистрацию");
        } else if ("REJECTED".equals(decision)) {
            session.rejected = true;
            status = new Status("UP", "DOWN", "UP");
            LOG.atWarn().addKeyValue("event", "registration_rejected")
                    .addKeyValue("reason", settings.safeReason(response.payload().reason()))
                    .log("Trading Replay отклонил регистрацию");
        }
    }

    private void saveCandle(String value, Connection database) throws SQLException {
        long start = System.nanoTime();
        ClosedCandle candle = ClosedCandle.fromJson(value == null ? null : json.readTree(value));
        if (!store.saveCandle(database, candle, value, start)) {
            LOG.atDebug().addKeyValue("event", "candle_duplicate").addKeyValue("eventId", candle.eventId())
                    .log("Рекомендация для свечи уже сохранена");
            return;
        }
        LOG.atInfo().addKeyValue("event", "candle_received")
                .addKeyValue("eventId", candle.eventId()).addKeyValue("correlationId", candle.correlationId())
                .addKeyValue("runId", candle.runId()).addKeyValue("ticker", candle.ticker())
                .addKeyValue("sequenceNumber", candle.sequenceNumber()).log("Получена закрытая свеча");

    }

    private void publishPending(Connection database, KafkaProducer<String, String> producer)
            throws SQLException, InterruptedException, ExecutionException, TimeoutException {
        var pending = store.pending(database);
        if (!pending.isEmpty()) {
            var deliveries = new ArrayList<Future<RecordMetadata>>(pending.size());
            for (var message : pending) {
                deliveries.add(publish(producer, settings.recommendationTopic, message.forKafka(settings)));
            }
            for (var delivery : deliveries) {
                delivery.get(6, TimeUnit.SECONDS);
            }
            store.markPublished(database, pending);
        }
        database.commit();
        for (var message : pending) {
            candles++;
            recommendations++;
            lastSequence = message.sequenceNumber();
            LOG.atInfo().addKeyValue("event", "recommendation_published")
                    .addKeyValue("recommendationId", message.recommendationId())
                    .addKeyValue("sourceEventId", message.sourceEventId()).addKeyValue("runId", message.runId())
                    .addKeyValue("ticker", message.ticker()).addKeyValue("sequenceNumber", lastSequence)
                    .addKeyValue("signal", message.decision().signal())
                    .addKeyValue("reason", message.decision().reason()).log("Kafka подтвердила публикацию рекомендации");
        }
    }

    private Envelope<Heartbeat> heartbeat(KafkaConsumer<String, String> consumer) {
        List<String> topics = consumer.assignment().stream().map(TopicPartition::topic)
                .filter(settings.candleTopic::equals).distinct().toList();
        return Envelope.create(HEARTBEAT, settings.serviceName,
                new Heartbeat(settings.platformKey(), settings.accountId, settings.groupId,
                        settings.strategyId, settings.serviceName, instanceId, "UP",
                        startedAt, Instant.now().toString(), candles, recommendations, lastSequence,
                        new HeartbeatMetadata(appVersion, topics)));
    }

    private void send(KafkaProducer<String, String> producer, String topic, Envelope<?> event)
            throws InterruptedException, ExecutionException, TimeoutException {
        publish(producer, topic, event).get(6, TimeUnit.SECONDS);
    }

    private Future<RecordMetadata> publish(KafkaProducer<String, String> producer, String topic, Envelope<?> event) {
        String value = json.writeValueAsString(event);
        return producer.send(new ProducerRecord<>(topic, settings.serviceName, value));
    }

    private <T> Envelope<T> decode(String value, Class<T> payloadType) {
        return json.readValue(value, json.getTypeFactory().constructParametricType(Envelope.class, payloadType));
    }

    record Status(String broker, String registration, String database) {
    }

    private class Session {
        private final Envelope<RegistrationRequest> request = Envelope.create(REGISTRATION_REQUEST,
                settings.serviceName, new RegistrationRequest(settings.platformKey(), settings.accountId,
                        settings.accountName, settings.groupId, settings.strategyId, settings.strategyName,
                        settings.serviceName));
        private long nextRegistration = System.nanoTime();
        private long nextHeartbeat = nextRegistration;
        private boolean registered;
        private boolean rejected;
    }
}
