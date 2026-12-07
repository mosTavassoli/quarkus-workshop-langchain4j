package com.tripplanner.flow;

import dev.streamjack.probe.TrialRecorder;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static com.tripplanner.flow.RedeliveryTrial.*;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;

@QuarkusTest
@TestProfile(RedeliveryTrial.FirstProfile.class)
class ZeroCodeRedeliveryFirstTest {
    @Inject
    TrialRecorder recorder;

    @Test
    void submitsTheOnlyInputAndLeavesItUncommitted() throws Exception {
        var response = given().contentType("application/json").body(TRIP).post("/trip/plan")
                .then().statusCode(200).body("status", equalTo("awaiting_approval"))
                .body("plan.costs.vehiclePerDay", equalTo("EUR65/day")).extract();
        var report = completed(recorder, response.path("requestId"), response.path("instanceId"));
        var input = verifyDelivery(report);
        var output = readOutputs(1).getFirst();
        verifyOutput(output, report);
        write(FIRST_REPORT, delivery(1, input, brokerState(input.offset(), 1), output, report));
    }
}
