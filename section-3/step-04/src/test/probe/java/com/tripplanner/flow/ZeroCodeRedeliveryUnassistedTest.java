package com.tripplanner.flow;

import com.tripplanner.agentic.flow.TripPlanStore;
import dev.streamjack.probe.FlowInInterceptor.KafkaObservation;
import dev.streamjack.probe.TrialRecorder;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.reactive.messaging.ChannelRegistry;
import jakarta.inject.Inject;
import org.jboss.logmanager.ExtLogRecord;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static com.tripplanner.flow.RedeliveryTrial.*;
import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@QuarkusTest
@TestProfile(RedeliveryTrial.SecondProfile.class)
class ZeroCodeRedeliveryUnassistedTest {
    private static final Path CONTROL_REPORT = Path.of("target", "probe-redelivery-control.json");
    private static final Duration WATCH = Duration.ofSeconds(30);
    private static final String REJECTION = "Unknown or duplicate planning request";

    @Inject
    TrialRecorder recorder;
    @Inject
    TripPlanStore store;
    @Inject
    ChannelRegistry channels;

    @Test
    void observesTheRedeliveryWithoutRestoringTheRegistration() throws Exception {
        var first = JSON.readTree(FIRST_REPORT.toFile());
        var input = JSON.treeToValue(first.required("input"), KafkaObservation.class);
        var originalOutput = JSON.treeToValue(first.required("flowOut"), Output.class);
        String requestId = input.cloudEventId();
        var paused = channels.getPausable(INPUT.topic());
        assertTrue(paused.isPaused());
        assertTrue(recorder.snapshot(null, null, null).events().isEmpty(), "Expected a new app boot");
        assertNull(store.byRequestId(requestId), "Step 04 does not persist trip registrations");
        var before = brokerState(input.offset(), 1);
        assertEquals(JSON.treeToValue(first.required("broker"), BrokerState.class), before);

        try (var logs = new RejectionLog()) {
            paused.resume();
            await().atMost(Duration.ofSeconds(15)).until(() ->
                    recorder.snapshot(requestId, null, null).getCounts().deliveries() > 0);
            long watchStart = System.nanoTime();
            // Observe for the full interval even if the workflow has already returned a failure.
            Thread.sleep(WATCH);
            long watchMillis = Duration.ofNanos(System.nanoTime() - watchStart).toMillis();

            var byRequest = get("/trip/plan/status", Map.of("requestId", requestId));
            var byInstance = get("/trip/plan/status", Map.of("instanceId", originalOutput.instanceId()));
            var latest = get("/trip/plan/latest", Map.of());
            var after = brokerState(input.offset(), 1);
            assertEquals(before, after, "Kafka should still have only the original input and output and no input commit");
            assertEquals(List.of(originalOutput), readOutputs(1));
            var report = recorder.snapshot(requestId, null, null);
            var received = observations(report, "kafka_delivery");
            var second = delivery(2, received.getFirst(), after, null, report);
            var totals = JSON.createObjectNode();
            var secondCounts = JSON.valueToTree(report.getCounts());
            first.required("observations").required("counts").properties().forEach(entry ->
                    totals.put(entry.getKey(), entry.getValue().longValue()
                            + secondCounts.required(entry.getKey()).longValue()));
            totals.put("flowOutResults", after.flowOutEndOffset());
            totals.put("estimateRentalCalls", first.required("estimateRentalCalls").longValue()
                    + second.estimateRentalCalls());
            write(CONTROL_REPORT, Map.of(
                    "brokerImage", RedeliveryBroker.IMAGE,
                    "secondBootSetup", "No registration restored. One original POST only; no input resend, seek, or reset.",
                    "beforeSecondDelivery", before,
                    "afterWatch", after,
                    "watch", Map.of("millisecondsAfterObservedRedelivery", watchMillis,
                            "additionalDeliveries", report.getCounts().deliveries() - 1),
                    "rejectionLogs", List.copyOf(logs.lines),
                    "http", Map.of("originalPost", Map.of("statusCode", 200, "status", originalOutput.status()),
                            "statusByRequestId", byRequest, "statusByInstanceId", byInstance, "latest", latest,
                            "approval", "Not submitted. The app requires a known instance before sending a decision."),
                    "deliveries", List.of(first, second),
                    "totals", totals));

            assertEquals(new TrialRecorder.Counts(1, 1, 0, 0, 0, 0, 0, 0, 0), report.getCounts());
            assertEquals(List.of(input), received);
            assertEquals(List.of(input), observations(report, "kafka_ack"));
            assertTrue(logs.lines.stream().anyMatch(line -> line.startsWith("Task 'planTrip' failed")),
                    "The app should log the planning task rejection");
            assertEquals(new HttpObservation(404, "unknown_trip"), byRequest);
            assertEquals(new HttpObservation(404, "unknown_trip"), byInstance);
            assertEquals(new HttpObservation(204, null), latest);
        }
    }

    private static List<KafkaObservation> observations(TrialRecorder.Report report, String kind) {
        return report.events().stream().filter(event -> event.kind().equals(kind))
                .map(event -> (KafkaObservation) event.details()).toList();
    }

    private static HttpObservation get(String path, Map<String, String> params) {
        var response = given().queryParams(params).get(path);
        return new HttpObservation(response.statusCode(),
                response.statusCode() == 204 ? null : response.jsonPath().getString("error"));
    }

    private record HttpObservation(int statusCode, String errorCode) {}

    private static final class RejectionLog extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger("io.quarkiverse.flow.tracing.TraceLoggerExecutionListener");
        private final ConcurrentLinkedQueue<String> lines = new ConcurrentLinkedQueue<>();

        RejectionLog() {
            logger.addHandler(this);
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
