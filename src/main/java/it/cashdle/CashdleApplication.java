package it.cashdle;

import java.util.Map;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class CashdleApplication {
    public static void main(String[] args) {
        String host = System.getenv().getOrDefault("HOST", "127.0.0.1");
        String configuredPort = System.getenv().getOrDefault("PORT", "8080");
        int port = parsePort(configuredPort);

        SpringApplication application = new SpringApplication(CashdleApplication.class);
        application.setDefaultProperties(Map.of("server.address", host, "server.port", port));
        application.run(args);
    }

    private static int parsePort(String configuredPort) {
        String errorMessage = "PORT must be an integer between 1 and 65535";
        int port;
        try {
            port = Integer.parseInt(configuredPort.strip());
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(errorMessage);
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException(errorMessage);
        }
        return port;
    }
}
