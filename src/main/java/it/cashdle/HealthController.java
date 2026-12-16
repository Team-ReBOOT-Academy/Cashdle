package it.cashdle;

import java.util.Map;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HealthController {
    private final String service;
    private final String version;
    private final ObjectProvider<TradingReplayClient> replayClient;

    public HealthController(
            @Value("${spring.application.name}") String service,
            @Value("${cashdle.version}") String version,
            ObjectProvider<TradingReplayClient> replayClient) {
        this.service = service;
        this.version = version;
        this.replayClient = replayClient;
    }

    @GetMapping(path = "/health", produces = MediaType.APPLICATION_JSON_VALUE)
    public HealthResponse health() {
        TradingReplayClient client = replayClient.getIfAvailable();
        if (client == null) {
            return new HealthResponse("UP", service, version, Map.of());
        }
        var status = client.status();
        boolean available = "UP".equals(status.broker()) && "UP".equals(status.registration())
                && "UP".equals(status.database());
        return new HealthResponse(available ? "UP" : "DEGRADED", client.serviceName(), version,
                Map.of("messageBroker", Map.of("status", status.broker()),
                        "registration", Map.of("status", status.registration()),
                        "database", Map.of("status", status.database())));
    }

    public record HealthResponse(
            String status,
            String service,
            String version,
            Map<String, Object> components) {
    }
}
