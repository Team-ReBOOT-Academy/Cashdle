package it.cashdle;

import java.util.Properties;
import java.util.Set;

import org.springframework.core.env.Environment;

final class KafkaSettings {
    final String accountId;
    final String accountName;
    final String groupId;
    final String strategyId;
    final String strategyName;
    final String serviceName;
    final String candleTopic;
    final String registrationRequestTopic;
    final String registrationResultTopic;
    final String heartbeatTopic;
    final String recommendationTopic;
    final String recommendationResultTopic;
    private final String broker;
    private final String kafkaGroupId;
    private final String offsetReset;
    private final String protocol;
    private final String username;
    private final String password;

    KafkaSettings(Environment env, String defaultServiceName) {
        broker = required(env, "KAFKA_BOOTSTRAP_SERVERS");
        kafkaGroupId = required(env, "KAFKA_GROUP_ID");
        offsetReset = env.getProperty("KAFKA_AUTO_OFFSET_RESET", "earliest");
        if (!Set.of("earliest", "latest").contains(offsetReset)) {
            throw new IllegalArgumentException("Invalid KAFKA_AUTO_OFFSET_RESET");
        }
        protocol = env.getProperty("KAFKA_SECURITY_PROTOCOL", "SASL_SSL");
        if (!Set.of("SASL_SSL", "PLAINTEXT").contains(protocol)) {
            throw new IllegalArgumentException("Invalid KAFKA_SECURITY_PROTOCOL");
        }
        username = required(env, "KAFKA_USERNAME");
        password = "SASL_SSL".equals(protocol) ? required(env, "KAFKA_PASSWORD") : "";
        accountId = required(env, "ACCOUNT_ID");
        accountName = required(env, "ACCOUNT_NAME");
        groupId = required(env, "GROUP_ID");
        strategyId = env.getProperty("STRATEGY_ID", "cashdle-opening-range-reclaim");
        strategyName = env.getProperty("STRATEGY_NAME", "Cashdle Opening Range Reclaim");
        serviceName = env.getProperty("SERVICE_NAME", defaultServiceName);
        candleTopic = required(env, "CANDLE_TOPIC");
        registrationRequestTopic = env.getProperty(
                "KAFKA_REGISTRATION_REQUEST_TOPIC", "account.registration.request");
        registrationResultTopic = env.getProperty(
                "KAFKA_REGISTRATION_RESULT_TOPIC", "account.registration.result");
        heartbeatTopic = env.getProperty("KAFKA_HEARTBEAT_TOPIC", "account.service.heartbeat");
        recommendationTopic = env.getProperty("KAFKA_RECOMMENDATION_TOPIC",
                PlatformEvents.RECOMMENDATION_CREATED);
        recommendationResultTopic = env.getProperty("KAFKA_RECOMMENDATION_RESULT_TOPIC",
                PlatformEvents.RECOMMENDATION_RESULT);
        if (Set.copyOf(java.util.List.of(candleTopic, registrationRequestTopic,
                registrationResultTopic, heartbeatTopic, recommendationTopic, recommendationResultTopic)).size() != 6) {
            throw new IllegalArgumentException("Kafka topics must be distinct");
        }
    }

    String platformKey() {
        return username;
    }

    Properties producerProperties() {
        Properties props = connectionProperties();
        props.setProperty("acks", "all");
        props.setProperty("enable.idempotence", "true");
        props.setProperty("request.timeout.ms", "3000");
        props.setProperty("delivery.timeout.ms", "5000");
        props.setProperty("max.block.ms", "1500");
        return props;
    }

    Properties consumerProperties() {
        Properties props = connectionProperties();
        props.setProperty("group.id", kafkaGroupId);
        props.setProperty("auto.offset.reset", offsetReset);
        props.setProperty("enable.auto.commit", "false");
        props.setProperty("allow.auto.create.topics", "false");
        props.setProperty("max.poll.records", "100");
        return props;
    }

    String safeReason(String reason) {
        if (reason == null || reason.isBlank()) {
            return "Платформа не указала причину";
        }
        String cleaned = redact(reason, username);
        cleaned = redact(cleaned, password).replaceAll("\\p{Cntrl}", " ");
        return cleaned.substring(0, Math.min(300, cleaned.length()));
    }

    private Properties connectionProperties() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", broker);
        props.setProperty("security.protocol", protocol);
        props.setProperty("client.id", serviceName);
        if ("SASL_SSL".equals(protocol)) {
            props.setProperty("sasl.mechanism", "SCRAM-SHA-256");
            props.setProperty("ssl.endpoint.identification.algorithm", "https");
            props.setProperty("sasl.jaas.config",
                    "org.apache.kafka.common.security.scram.ScramLoginModule required "
                            + "username=" + quote(username) + " password=" + quote(password) + ";");
        }
        return props;
    }

    private static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String redact(String text, String value) {
        return value.isEmpty() ? text : text.replace(value, "[скрыто]");
    }

    private static String required(Environment env, String name) {
        String value = env.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing environment variable " + name);
        }
        return value;
    }
}
