package com.tripplanner.flow;

import com.tripplanner.agentic.flow.TripPlanStore;
import com.tripplanner.model.TripPlanStatus;
import dev.streamjack.probe.FlowInInterceptor.KafkaObservation;
import dev.streamjack.probe.TrialRecorder;
import io.quarkus.arc.ClientProxy;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.reactive.messaging.ChannelRegistry;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static com.tripplanner.flow.RedeliveryTrial.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@QuarkusTest
@TestProfile(RedeliveryTrial.SecondProfile.class)
class ZeroCodeRedeliverySecondTest {
    @Inject
    TrialRecorder recorder;
    @Inject
    TripPlanStore store;
    @Inject
    ChannelRegistry channels;

    @Test
    void receivesTheSameInputFromKafkaAfterRestart() throws Exception {
        var first = JSON.readTree(FIRST_REPORT.toFile());
        var originalInput = JSON.treeToValue(first.required("input"), KafkaObservation.class);
        long offset = originalInput.offset();
        String requestId = originalInput.cloudEventId();
        var paused = channels.getPausable(INPUT.topic());
        assertTrue(paused.isPaused());
        assertTrue(recorder.snapshot(null, null, null).events().isEmpty(), "Expected a new app boot");
        assertNull(store.byRequestId(requestId), "Step 04 does not persist trip registrations");
        var beforeSecondDelivery = brokerState(offset, 1);
        assertEquals(JSON.treeToValue(first.required("broker"), BrokerState.class), beforeSecondDelivery);

        restorePendingRegistration(requestId);
        paused.resume();
        var status = store.awaitPlan(requestId, Duration.ofSeconds(30));
        assertNotNull(status, "Second delivery did not produce an accepted planning result");
        assertEquals("awaiting_approval", status.status());
        assertEquals("EUR65/day", status.plan().costs().vehiclePerDay());
        var report = completed(recorder, requestId, status.instanceId());
        var input = verifyDelivery(report);
        assertEquals(originalInput, input);
        var outputs = readOutputs(2);
        assertEquals(JSON.treeToValue(first.required("flowOut"), Output.class), outputs.getFirst());
        var secondOutput = outputs.getLast();
        verifyOutput(secondOutput, report);
        assertNotEquals(outputs.getFirst().instanceId(), secondOutput.instanceId());
        assertEquals(outputs.getFirst().offset() + 1, secondOutput.offset());

        var second = delivery(2, input, brokerState(offset, 2), secondOutput, report);
        var totals = JSON.createObjectNode();
        var secondCounts = JSON.valueToTree(report.getCounts());
        first.required("observations").required("counts").properties().forEach(entry ->
                totals.put(entry.getKey(), entry.getValue().longValue()
                        + secondCounts.required(entry.getKey()).longValue()));
        totals.put("flowOutResults", outputs.size());
        totals.put("estimateRentalCalls", first.required("estimateRentalCalls").longValue() + second.estimateRentalCalls());
        write(REPORT, Map.of(
                "brokerImage", RedeliveryBroker.IMAGE,
                "attribution", "One trip and one flow-in delivery per app boot; observer events grouped by app boot. "
                        + "Tool events match AI service invocation IDs. Model listener events have no Kafka coordinates; "
                        + "this does not attribute events across concurrent trips.",
                "secondBootSetup", "Restored only the pending in-memory registration for the original request "
                        + "while flow-in was paused. No second POST, producer send, offset seek, or reset on flow-in.",
                "beforeSecondDelivery", beforeSecondDelivery,
                "deliveries", List.of(first, second),
                "totals", totals));
    }

    @SuppressWarnings("unchecked")
    private void restorePendingRegistration(String requestId) throws ReflectiveOperationException {
        // Test fixture only. The normal store binding, workflow and real tool then run unchanged.
        TripPlanStore target = ClientProxy.unwrap(store);
        var field = TripPlanStore.class.getDeclaredField("requests");
        field.setAccessible(true);
        var requests = (Map<String, TripPlanStatus>) field.get(target);
        synchronized (target) {
            assertNull(requests.put(requestId, new TripPlanStatus(requestId, null, TRIP, "planning",
                    null, null, null, null)));
        }
    }
}
