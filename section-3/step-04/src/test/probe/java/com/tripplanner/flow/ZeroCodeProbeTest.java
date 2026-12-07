package com.tripplanner.flow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.tripplanner.model.TripRequest;
import dev.streamjack.probe.AiServiceObserver.Invocation;
import dev.streamjack.probe.AiServiceObserver.ToolExecution;
import dev.streamjack.probe.FlowInInterceptor.KafkaObservation;
import dev.streamjack.probe.ModelObserver;
import dev.streamjack.probe.TrialRecorder;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@QuarkusTest
@TestProfile(ZeroCodeProbeTest.KafkaProfile.class)
class ZeroCodeProbeTest {
    @Inject
    TrialRecorder recorder;

    @Test
    void recordsOneTripPlanningRun() throws IOException {
        recorder.reset();
        var response = given().contentType("application/json")
                .body(new TripRequest("Loire Valley", "2027-05-10", 1, "family", 4, "economy", "gardens"))
                .post("/trip/plan");
        String requestId = response.path("requestId");
        String instanceId = response.path("instanceId");
        String status = response.path("status");
        TrialRecorder.Report report;
        try {
            // The POST cannot return awaiting_approval before the store consumes the flow-out result.
            response.then().statusCode(200).body("status", equalTo("awaiting_approval"))
                    .body("plan.costs.vehiclePerDay", equalTo("EUR65/day"));
            await().atMost(Duration.ofSeconds(5)).until(() -> recorder.snapshot(requestId, instanceId, status)
                    .getCounts().acks() > 0);
        } finally {
            report = recorder.snapshot(requestId, instanceId, status);
            recorder.writeJson(Path.of("target", "probe-report.json"), report);
        }

        var counts = report.getCounts();
        assertEquals(1, counts.deliveries());
        var delivery = observations(report, "kafka_delivery", KafkaObservation.class).findFirst().orElseThrow();
        assertEquals("flow-in", delivery.topic());
        assertEquals(requestId, delivery.cloudEventId());
        assertTrue(delivery.partition() >= 0 && delivery.offset() >= 0);
        assertEquals(List.of(delivery), observations(report, "kafka_ack", KafkaObservation.class).toList());
        assertEquals(0, counts.nacks());
        assertEquals(13, counts.modelCalls());
        assertEquals(counts.modelCalls(), counts.modelResponses());
        assertEquals(0, counts.modelErrors());
        List<ModelObserver.Request> requests = observations(report, "model_request", ModelObserver.Request.class).toList();
        assertEquals(Set.of("gpt-4o", "gpt-4.1"),
                requests.stream().map(ModelObserver.Request::model).collect(Collectors.toSet()));
        assertEquals(requests.stream().map(ModelObserver.Request::callId).collect(Collectors.toSet()),
                observations(report, "model_response", ModelObserver.Response.class)
                        .map(ModelObserver.Response::callId).collect(Collectors.toSet()));

        assertEquals(10, counts.aiServicesStarted());
        assertEquals(10, counts.aiServicesCompleted());
        Set<Invocation> started = observations(report, "ai_service_started", Invocation.class)
                .collect(Collectors.toSet());
        assertEquals(started, observations(report, "ai_service_completed", Invocation.class).collect(Collectors.toSet()));
        List<ToolExecution> tools = observations(report, "tool_executed", ToolExecution.class).toList();
        assertEquals(List.of("activate_skill", "activate_skill", "estimateRental"),
                tools.stream().map(ToolExecution::toolName).sorted().toList());
        assertTrue(tools.stream().map(ToolExecution::invocation).allMatch(started::contains));
    }

    private static <T> Stream<T> observations(TrialRecorder.Report report, String kind, Class<T> type) {
        return report.events().stream().filter(event -> event.kind().equals(kind))
                .map(event -> type.cast(event.details()));
    }

    public static class KafkaProfile implements QuarkusTestProfile {
        @Override
        public boolean disableGlobalTestResources() {
            return true; // Exclude the workshop's global in-memory resource.
        }

        @Override
        public List<TestResourceEntry> testResources() {
            return List.of(new TestResourceEntry(OpenAiStub.class));
        }

        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.ofEntries(
                    Map.entry("mp.messaging.incoming.flow-in.connector", "smallrye-kafka"),
                    Map.entry("mp.messaging.incoming.flow-in.auto.offset.reset", "earliest"),
                    Map.entry("mp.messaging.incoming.flow-out-consumer.connector", "smallrye-kafka"),
                    Map.entry("mp.messaging.outgoing.flow-in-producer.connector", "smallrye-kafka"),
                    Map.entry("mp.messaging.outgoing.flow-out.connector", "smallrye-kafka"),
                    Map.entry("quarkus.kafka.devservices.enabled", "true"),
                    Map.entry("quarkus.kafka.devservices.shared", "false"),
                    Map.entry("quarkus.kafka.devservices.provider", "upstream-kafka-native"),
                    Map.entry("quarkus.kafka.devservices.image-name", "docker.io/apache/kafka-native:4.2.0"),
                    Map.entry("quarkus.kafka.devservices.topic-partitions.flow-in", "1"),
                    Map.entry("quarkus.kafka.devservices.topic-partitions.flow-out", "1"),
                    Map.entry("trip.planning.timeout", "PT30S"));
        }
    }

    public static class OpenAiStub implements QuarkusTestResourceLifecycleManager {
        private final ObjectMapper json = new ObjectMapper();
        private HttpServer server;

        @Override
        public Map<String, String> start() {
            try {
                server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            server.createContext("/v1/chat/completions", this::handle);
            server.start();
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
            return Map.of(
                    "quarkus.langchain4j.openai.base-url", url,
                    "quarkus.langchain4j.openai.api-key", "stub-key",
                    "quarkus.langchain4j.openai.enhancedModel.base-url", url,
                    "quarkus.langchain4j.openai.enhancedModel.api-key", "stub-key");
        }

        @Override
        public void stop() {
            if (server != null) {
                server.stop(0);
            }
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                byte[] body;
                int status;
                try {
                    if (!"POST".equals(exchange.getRequestMethod())
                            || !"Bearer stub-key".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                        throw new IllegalArgumentException("Expected a POST with the dummy stub key");
                    }
                    body = json.writeValueAsBytes(completion(json.readTree(exchange.getRequestBody())));
                    status = 200;
                } catch (IllegalArgumentException e) {
                    body = json.writeValueAsBytes(Map.of("error", Map.of("message", e.getMessage())));
                    status = 400;
                }
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, body.length);
                exchange.getResponseBody().write(body);
            }
        }

        private ObjectNode completion(JsonNode request) throws IOException {
            String prompt = "";
            JsonNode last = null;
            for (JsonNode message : request.path("messages")) {
                if (message.path("role").asText().equals("user")) {
                    prompt = message.path("content").asText();
                }
                last = message;
            }
            boolean afterTool = last != null && last.path("role").asText().equals("tool");
            ObjectNode message = json.createObjectNode().put("role", "assistant");
            if (prompt.contains("You are a travel cost estimation expert")) {
                if (afterTool) {
                    JsonNode quote = json.readTree(last.path("content").asText());
                    int dailyRate = quote.path("dailyRate").asInt();
                    int rentalTotal = quote.path("rentalTotal").asInt();
                    if (dailyRate != 65 || rentalTotal != 65) {
                        throw new IllegalArgumentException("Expected the fictional one-day estate quote");
                    }
                    message.put("content", json.writeValueAsString(Map.of("vehiclePerDay", "EUR" + dailyRate + "/day",
                            "fuel", "EUR20", "tolls", "EUR0", "accommodation", "EUR0", "food", "EUR40",
                            "activities", "EUR15", "total", "EUR" + (rentalTotal + 75))));
                } else {
                    tool(request, message, "estimateRental", """
                            {"category":"estate","days":1}""");
                }
            } else if (prompt.contains("You are an expert trip itinerary planner")) {
                if (afterTool) {
                    message.put("content", """
                            {"routeOverview":"Tours to Villandry","itinerary":[{"day":1,"title":"Garden visit",
                            "description":"Visit the gardens at Villandry.","overnightStop":"Tours"}]}""");
                } else {
                    tool(request, message, "activate_skill", """
                            {"skill_name":"family-trip"}""");
                }
            } else if (prompt.contains("You are a vehicle specialist")) {
                if (afterTool) {
                    message.put("content", vehicle("Standard estate"));
                } else {
                    tool(request, message, "activate_skill", """
                            {"skill_name":"vehicle-selection"}""");
                }
            } else if (prompt.contains("You are a vehicle recommendation specialist")) {
                message.put("content", vehicle("Roomy estate"));
            } else if (prompt.contains("evaluator for road trip vehicles")) {
                // Score 7 triggers a revision with enhancedModel; 9 exits after reevaluation.
                int score = prompt.contains("Roomy estate") ? 9 : 7;
                message.put("content", """
                        {"score":%d,"suggestions":"Allow room for four travelers and their luggage."}""".formatted(score));
            } else {
                throw new IllegalArgumentException("No deterministic fixture for this agent prompt");
            }
            ObjectNode response = json.createObjectNode()
                    .put("id", "chatcmpl-" + UUID.randomUUID())
                    .put("object", "chat.completion")
                    .put("created", 1)
                    .put("model", request.path("model").asText());
            response.putObject("usage").put("prompt_tokens", 10).put("completion_tokens", 5).put("total_tokens", 15);
            response.putArray("choices").addObject().put("index", 0)
                    .put("finish_reason", message.has("tool_calls") ? "tool_calls" : "stop")
                    .set("message", message);
            return response;
        }

        private static String vehicle(String model) {
            return """
                    {"type":"estate","model":"%s","reasoning":"Seats four with luggage.","guardrailOverride":""}"""
                    .formatted(model);
        }

        private static void tool(JsonNode request, ObjectNode message, String name, String arguments) {
            for (JsonNode offered : request.path("tools")) {
                if (name.equals(offered.path("function").path("name").asText())) {
                    message.putNull("content").putArray("tool_calls").addObject()
                            .put("id", "call_" + UUID.randomUUID()).put("type", "function")
                            .putObject("function").put("name", name).put("arguments", arguments);
                    return;
                }
            }
            throw new IllegalArgumentException("Expected offered tool: " + name);
        }
    }
}
