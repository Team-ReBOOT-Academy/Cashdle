package it.cashdle;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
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
    private final JsonMapper json;
    private final String appVersion;
    private final String instanceId = UUID.randomUUID().toString();
    private final String startedAt = Instant.now().toString();
    private volatile Status status = new Status("UNKNOWN", "UNKNOWN");
    private volatile boolean running;
    private Thread worker;
    private long candles;
    private Long lastSequence;

    TradingReplayClient(Environment env, JsonMapper json,
                        @Value("${spring.application.name}") String serviceName,
                        @Value("${cashdle.version}") String appVersion) {
        this.settings = new KafkaSettings(env, serviceName);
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
            try {
                connect();
            } catch (KafkaException | ExecutionException | TimeoutException error) {
                if (!running) {
                    return;
                }
                status = new Status("DOWN", "UNKNOWN");
                Throwable cause = error instanceof ExecutionException ? error.getCause() : error;
                LOG.atWarn().addKeyValue("event", "kafka_retry")
                        .addKeyValue("errorType", cause.getClass().getSimpleName())
                        .log("Повторное подключение к Kafka");
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void connect() throws InterruptedException, ExecutionException, TimeoutException {
        var producer = new KafkaProducer<>(
                settings.producerProperties(), new StringSerializer(), new StringSerializer());
        try {
            var consumer = new KafkaConsumer<>(
                    settings.consumerProperties(), new StringDeserializer(), new StringDeserializer());
            try {
                exchange(consumer, producer);
            } finally {
                Thread.interrupted();
                consumer.close(CLOSE);
            }
        } finally {
            producer.close(CLOSE);
        }
    }

    private void exchange(KafkaConsumer<String, String> consumer, KafkaProducer<String, String> producer)
            throws InterruptedException, ExecutionException, TimeoutException {
        Session session = new Session();
        consumer.subscribe(List.of(settings.registrationResultTopic, settings.candleTopic),
                new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    }

                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        if (!session.registered) {
                            consumer.pause(partitions.stream()
                                    .filter(partition -> partition.topic().equals(settings.candleTopic))
                                    .toList());
                        }
                    }
                });
        while (running) {
            var records = consumer.poll(POLL);
            for (var record : records) {
                handleRecord(record, session, consumer);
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
                status = new Status("UP", "UNKNOWN");
                session.nextRegistration = now + Duration.ofSeconds(10).toNanos();
                LOG.atInfo().addKeyValue("event", "registration_sent")
                        .addKeyValue("eventId", session.request.eventId())
                        .log("Запрос регистрации принят брокером");
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, String> record, Session session,
                              KafkaConsumer<String, String> consumer) {
        if (record.value() == null) {
            return;
        }
        try {
            if (record.topic().equals(settings.registrationResultTopic)) {
                handleRegistration(decode(record.value(), RegistrationResult.class), session, consumer);
            } else if (session.registered) {
                logCandle(decode(record.value(), Candle.class));
            }
        } catch (JacksonException error) {
            LOG.atWarn().addKeyValue("event", "invalid_kafka_json")
                    .addKeyValue("topic", record.topic()).addKeyValue("offset", record.offset())
                    .log("Сообщение Kafka пропущено из-за неверного JSON");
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
            status = new Status("UP", "UP");
            consumer.resume(consumer.paused());
            LOG.atInfo().addKeyValue("event", "registration_accepted")
                    .addKeyValue("accountId", settings.accountId).addKeyValue("groupId", settings.groupId)
                    .addKeyValue("strategyId", settings.strategyId).addKeyValue("serviceName", settings.serviceName)
                    .log("Trading Replay подтвердил регистрацию");
        } else if ("REJECTED".equals(decision)) {
            session.rejected = true;
            status = new Status("UP", "DOWN");
            LOG.atWarn().addKeyValue("event", "registration_rejected")
                    .addKeyValue("reason", settings.safeReason(response.payload().reason()))
                    .log("Trading Replay отклонил регистрацию");
        }
    }

    private void logCandle(Envelope<Candle> event) {
        if (event == null || !event.matches(CANDLE_CLOSED) || !event.payload().hasLogFields()) {
            LOG.atWarn().addKeyValue("event", "invalid_candle").log("Неполное событие свечи");
            return;
        }
        Candle candle = event.payload();
        candles++;
        lastSequence = candle.sequenceNumber();
        LOG.atInfo().addKeyValue("event", "candle_received")
                .addKeyValue("eventId", event.eventId()).addKeyValue("correlationId", event.correlationId())
                .addKeyValue("runId", candle.runId()).addKeyValue("ticker", candle.instrument().ticker())
                .addKeyValue("sequenceNumber", lastSequence).log("Получена закрытая свеча");
    }

    private Envelope<Heartbeat> heartbeat(KafkaConsumer<String, String> consumer) {
        List<String> topics = consumer.assignment().stream().map(TopicPartition::topic)
                .filter(settings.candleTopic::equals).distinct().toList();
        return Envelope.create(HEARTBEAT, settings.serviceName,
                new Heartbeat(settings.platformKey(), settings.accountId, settings.groupId,
                        settings.strategyId, settings.serviceName, instanceId, "UP",
                        startedAt, Instant.now().toString(), candles, 0, lastSequence,
                        new HeartbeatMetadata(appVersion, topics)));
    }

    private void send(KafkaProducer<String, String> producer, String topic, Envelope<?> event)
            throws InterruptedException, ExecutionException, TimeoutException {
        String value = json.writeValueAsString(event);
        producer.send(new ProducerRecord<>(topic, settings.serviceName, value)).get(6, TimeUnit.SECONDS);
    }

    private <T> Envelope<T> decode(String value, Class<T> payloadType) {
        return json.readValue(value, json.getTypeFactory().constructParametricType(Envelope.class, payloadType));
    }

    record Status(String broker, String registration) {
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
