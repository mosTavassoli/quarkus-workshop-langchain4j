package com.tripplanner.flow;

import com.fasterxml.jackson.databind.JsonNode;
import dev.streamjack.probe.FlowInInterceptor.KafkaObservation;
import dev.streamjack.probe.TrialRecorder;
import io.quarkiverse.flow.persistence.jpa.WorkflowInstanceRepository;
import io.quarkus.narayana.jta.QuarkusTransaction;
import io.restassured.response.Response;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.jboss.logmanager.ExtLogRecord;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static com.tripplanner.flow.RedeliveryTrial.*;
import static io.restassured.RestAssured.given;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class PersistentRedeliveryTrial {
    static final Path REPORT = Path.of("target", "probe-persistent-redelivery.json");
    static final String REJECTION = "Unknown or duplicate planning request";

    public static class FirstProfile extends RedeliveryTrial.FirstProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            var config = super.getConfigOverrides();
            config.putAll(Map.of(
                    "quarkus.datasource.devservices.enabled", "false",
                    "quarkus.datasource.jdbc.url", Objects.requireNonNull(System.getProperty(
                            PersistentRedeliveryServices.JDBC_URL), "Run with -Pzero-code-probe"),
                    "quarkus.datasource.username", PersistentRedeliveryServices.DB_USER,
                    "quarkus.datasource.password", PersistentRedeliveryServices.DB_PASSWORD,
                    "quarkus.hibernate-orm.schema-management.strategy", schemaStrategy()));
            return config;
        }

        String schemaStrategy() {
            return "drop-and-create";
        }
    }

    public static class SecondProfile extends FirstProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            var config = super.getConfigOverrides();
            config.put("mp.messaging.incoming.flow-in.pausable", "true");
            config.put("mp.messaging.incoming.flow-in.pausable.initially-paused", "true");
            config.put("mp.messaging.incoming.flow-in.pausable.late-subscription", "true");
            return config;
        }

        @Override
        String schemaStrategy() {
            return "none";
        }
    }

    static long checkpointCount(WorkflowInstanceRepository checkpoints, String instanceId) {
        return QuarkusTransaction.requiringNew().call(() -> checkpoints.count("instanceId", instanceId));
    }

    static String databaseId() {
        return Objects.requireNonNull(System.getProperty(PersistentRedeliveryServices.DATABASE_ID));
    }

    // Sample actual broker offsets without asserting the expected replay outcome.
    static BrokerState observeBroker() throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", System.getProperty(RedeliveryBroker.BOOTSTRAP)))) {
            String clusterId = admin.describeCluster().clusterId().get(10, SECONDS);
            var earliest = admin.listOffsets(Map.of(INPUT, OffsetSpec.earliest())).partitionResult(INPUT)
                    .get(10, SECONDS);
            var ends = admin.listOffsets(Map.of(INPUT, OffsetSpec.latest(), OUTPUT, OffsetSpec.latest()))
                    .all().get(10, SECONDS);
            var commit = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                    .get(10, SECONDS).get(INPUT);
            return new BrokerState(clusterId, GROUP, earliest.offset(), ends.get(INPUT).offset(),
                    ends.get(OUTPUT).offset(), commit == null ? null : commit.offset());
        }
    }

    static List<KafkaObservation> observations(TrialRecorder.Report report, String kind) {
        return report.events().stream().filter(event -> event.kind().equals(kind))
                .map(event -> (KafkaObservation) event.details()).toList();
    }

    static Map<String, HttpObservation> pendingEndpoints(String requestId, String instanceId) {
        return Map.of(
                "statusByRequestId", get("/trip/plan/status", Map.of("requestId", requestId)),
                "statusByInstanceId", get("/trip/plan/status", Map.of("instanceId", instanceId)),
                "latest", get("/trip/plan/latest", Map.of()));
    }

    static void verifyPending(Map<String, HttpObservation> endpoints, JsonNode original) {
        endpoints.forEach((name, response) -> {
            assertEquals(200, response.statusCode(), name);
            assertEquals(original, response.body(), name);
        });
    }

    static HttpObservation get(String path, Map<String, String> params) {
        return http(given().queryParams(params).get(path));
    }

    static HttpObservation http(Response response) {
        String text = response.asString();
        JsonNode body;
        try {
            body = text.isBlank() ? JSON.nullNode() : JSON.readTree(text);
        } catch (IOException notJson) {
            body = JSON.getNodeFactory().textNode(text);
        }
        return new HttpObservation(response.statusCode(), body);
    }

    record HttpObservation(int statusCode, JsonNode body) {}

    static final class RejectionLog extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger("io.quarkiverse.flow.tracing.TraceLoggerExecutionListener");
        private final ConcurrentLinkedQueue<String> lines = new ConcurrentLinkedQueue<>();

        RejectionLog() {
            logger.addHandler(this);
        }

        List<String> lines() {
            return List.copyOf(lines);
        }

        @Override
        public void publish(LogRecord record) {
            String message = record instanceof ExtLogRecord extended ? extended.getFormattedMessage() : record.getMessage();
            if (message != null && message.contains(REJECTION)) {
                lines.add(message);
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
