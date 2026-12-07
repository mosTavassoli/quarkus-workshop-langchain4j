package com.tripplanner.flow;

import com.tripplanner.model.TripApproval;
import dev.streamjack.probe.FlowInInterceptor.KafkaObservation;
import dev.streamjack.probe.TrialRecorder;
import io.quarkiverse.flow.persistence.jpa.WorkflowInstanceRepository;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.reactive.messaging.ChannelRegistry;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.tripplanner.flow.PersistentRedeliveryTrial.*;
import static com.tripplanner.flow.RedeliveryTrial.*;
import static io.restassured.RestAssured.given;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@QuarkusTest
@TestProfile(PersistentRedeliveryTrial.SecondProfile.class)
class PersistentRedeliverySecondTest {
    private static final Duration WATCH = Duration.ofSeconds(30);

    @Inject
    TrialRecorder recorder;
    @Inject
    ChannelRegistry channels;
    @Inject
    WorkflowInstanceRepository checkpoints;

    @Test
    void observesUnassistedRedeliveryThenApprovesTheOriginalInstance() throws Exception {
        var first = JSON.readTree(FIRST_REPORT.toFile());
        var firstDelivery = first.required("delivery");
        var input = JSON.treeToValue(firstDelivery.required("input"), KafkaObservation.class);
        var originalOutput = JSON.treeToValue(firstDelivery.required("flowOut"), Output.class);
        String requestId = input.cloudEventId();
        String instanceId = originalOutput.instanceId();
        var pending = first.required("planningPost").required("body");

        var paused = channels.getPausable(INPUT.topic());
        assertTrue(paused.isPaused());
        assertTrue(recorder.snapshot(null, null, null).events().isEmpty(), "Expected a new app boot");
        assertEquals(first.required("databaseId").asText(), databaseId());
        var before = observeBroker();
        assertEquals(JSON.treeToValue(firstDelivery.required("broker"), BrokerState.class), before);
        long checkpointBefore = checkpointCount(checkpoints, instanceId);
        var httpBefore = pendingEndpoints(requestId, instanceId);

        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("kafkaImage", RedeliveryBroker.IMAGE);
        evidence.put("postgresImage", PersistentRedeliveryServices.DB_IMAGE);
        evidence.put("inputCommitSettings", Map.of("enable.auto.commit", false, "commit-strategy", "ignore",
                "auto.offset.reset", "earliest"));
        evidence.put("boot1", first);
        evidence.put("boot2BeforeRedelivery", Map.of("databaseId", databaseId(), "broker", before,
                "http", httpBefore, "originalCheckpointCount", checkpointBefore));

        try (var logs = new RejectionLog()) {
            paused.resume();
            await().atMost(15, SECONDS).until(() -> snapshot(requestId, instanceId).getCounts().deliveries() > 0);
            long start = System.nanoTime();
            Thread.sleep(WATCH);
            long watchMillis = Duration.ofNanos(System.nanoTime() - start).toMillis();

            var httpAfter = pendingEndpoints(requestId, instanceId);
            var after = observeBroker();
            var replay = snapshot(requestId, instanceId);
            var outputs = readOutputs(Math.toIntExact(after.flowOutEndOffset()));
            var rejectionLogs = logs.lines();
            long checkpointAfter = checkpointCount(checkpoints, instanceId);
            evidence.put("boot2AfterRedelivery", Map.of(
                    "watchMillisecondsAfterObservedRedelivery", watchMillis,
                    "broker", after, "http", httpAfter, "flowOut", outputs, "originalCheckpointCount", checkpointAfter,
                    "newFlowOutRecords", after.flowOutEndOffset() - before.flowOutEndOffset(),
                    "rejectionLogs", rejectionLogs,
                    "observations", replay,
                    "estimateRentalCalls", replay.events().stream()
                            .filter(event -> event.details() instanceof dev.streamjack.probe.AiServiceObserver.ToolExecution tool
                                    && "estimateRental".equals(tool.toolName())).count()));
            evidence.put("approval", Map.of("attempted", false));
            write(PersistentRedeliveryTrial.REPORT, evidence);

            verifyPending(httpBefore, pending);
            verifyPending(httpAfter, pending);
            assertEquals(1, checkpointBefore);
            assertEquals(1, checkpointAfter);
            assertEquals(before, after, "Replay should not change Kafka log size or commit the input");
            assertEquals(List.of(originalOutput), outputs);
            assertEquals(new TrialRecorder.Counts(1, 1, 0, 0, 0, 0, 0, 0, 0), replay.getCounts());
            assertEquals(List.of(input), observations(replay, "kafka_delivery"));
            assertEquals(List.of(input), observations(replay, "kafka_ack"));
            assertTrue(rejectionLogs.stream().anyMatch(line -> line.startsWith("Task 'planTrip' failed")),
                    "Expected the planning task to reject the redelivery");
        }

        verifyApproval(requestId, instanceId, originalOutput, evidence);
    }

    private void verifyApproval(String requestId, String instanceId, Output originalOutput,
                                Map<String, Object> evidence) throws Exception {
        Map<String, Object> approval = new LinkedHashMap<>();
        evidence.put("approval", approval);
        approval.put("attempted", true);
        try {
            var submission = http(given().contentType("application/json")
                    .body(new TripApproval(instanceId, "approved", "")).put("/trip/approve"));
            approval.put("submission", submission);
            assertEquals(202, submission.statusCode(), submission.body().toString());
            assertEquals("decision_submitted", submission.body().required("status").asText());
            await().atMost(15, SECONDS).until(() -> {
                var status = get("/trip/plan/status", Map.of("instanceId", instanceId));
                approval.put("status", status);
                return status.statusCode() == 200 && "confirmed".equals(status.body().path("status").asText());
            });
            var confirmed = ((HttpObservation) approval.get("status")).body();
            assertEquals(requestId, confirmed.required("requestId").asText());
            assertEquals(instanceId, confirmed.required("instanceId").asText());
            assertTrue(confirmed.required("confirmation").isObject());
            await().atMost(10, SECONDS).until(() -> snapshot(requestId, instanceId).getCounts().acks() >= 2);
            var outputs = readOutputs(2);
            approval.put("flowOut", outputs);
            assertEquals(originalOutput, outputs.getFirst());
            assertEquals(new Output(OUTPUT.topic(), OUTPUT.partition(), originalOutput.offset() + 1,
                    "com.tripplanner.booking.finalized", requestId, instanceId, "confirmed"), outputs.getLast());
        } finally {
            approval.put("boot2CumulativeObservations", snapshot(requestId, instanceId));
            write(PersistentRedeliveryTrial.REPORT, evidence);
        }
        assertEquals(new TrialRecorder.Counts(2, 2, 0, 0, 0, 0, 0, 0, 0),
                snapshot(requestId, instanceId).getCounts(), "Approval must not replan");
    }

    private TrialRecorder.Report snapshot(String requestId, String instanceId) {
        return recorder.snapshot(requestId, instanceId, null);
    }
}
