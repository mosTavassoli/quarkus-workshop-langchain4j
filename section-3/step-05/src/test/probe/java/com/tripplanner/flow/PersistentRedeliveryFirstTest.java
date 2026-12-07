package com.tripplanner.flow;

import dev.streamjack.probe.TrialRecorder;
import io.quarkiverse.flow.persistence.jpa.WorkflowInstanceRepository;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.tripplanner.flow.PersistentRedeliveryTrial.*;
import static com.tripplanner.flow.RedeliveryTrial.*;
import static io.restassured.RestAssured.given;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

@QuarkusTest
@TestProfile(PersistentRedeliveryTrial.FirstProfile.class)
class PersistentRedeliveryFirstTest {
    @Inject
    TrialRecorder recorder;
    @Inject
    WorkflowInstanceRepository checkpoints;

    @Test
    void leavesOneUncommittedInputAndOnePersistedApprovalWait() throws Exception {
        assertEquals(204, get("/trip/plan/latest", Map.of()).statusCode());
        var post = http(given().contentType("application/json").body(TRIP).post("/trip/plan"));
        assertEquals(200, post.statusCode(), post.body().toString());
        var pending = post.body();
        assertEquals("awaiting_approval", pending.required("status").asText());
        assertEquals("EUR65/day", pending.at("/plan/costs/vehiclePerDay").asText());

        String instanceId = pending.required("instanceId").asText();
        var report = completed(recorder, pending.required("requestId").asText(), instanceId);
        var input = verifyDelivery(report);
        var output = readOutputs(1).getFirst();
        verifyOutput(output, report);
        await().atMost(10, SECONDS).until(() -> checkpointCount(checkpoints, instanceId) == 1);
        write(FIRST_REPORT, Map.of(
                "delivery", delivery(1, input, brokerState(input.offset(), 1), output, report),
                "planningPost", post,
                "databaseId", databaseId(),
                "originalCheckpointCount", checkpointCount(checkpoints, instanceId)));
    }
}
