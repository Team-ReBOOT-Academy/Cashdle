package it.cashdle;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HealthController {
    private final String service;
    private final String version;

    public HealthController(
            @Value("${spring.application.name}") String service,
            @Value("${cashdle.version}") String version) {
        this.service = service;
        this.version = version;
    }

    @GetMapping(path = "/health", produces = MediaType.APPLICATION_JSON_VALUE)
    public HealthResponse health() {
        return new HealthResponse("UP", service, version, Map.of());
    }

    public record HealthResponse(
            String status,
            String service,
            String version,
            Map<String, Object> components) {
    }
}
