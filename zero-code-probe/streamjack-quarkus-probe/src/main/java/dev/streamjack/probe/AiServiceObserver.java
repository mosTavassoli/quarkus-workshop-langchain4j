package dev.streamjack.probe;

import dev.langchain4j.invocation.InvocationContext;
import dev.langchain4j.observability.api.event.AiServiceCompletedEvent;
import dev.langchain4j.observability.api.event.AiServiceStartedEvent;
import dev.langchain4j.observability.api.event.ToolExecutedEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

import java.util.UUID;

@ApplicationScoped
public class AiServiceObserver {
    @Inject
    TrialRecorder recorder;

    void serviceStarted(@Observes AiServiceStartedEvent event) {
        recorder.record("ai_service_started", invocation(event.invocationContext()));
    }

    void serviceCompleted(@Observes AiServiceCompletedEvent event) {
        recorder.record("ai_service_completed", invocation(event.invocationContext()));
    }

    void toolExecuted(@Observes ToolExecutedEvent event) {
        recorder.record("tool_executed", new ToolExecution(invocation(event.invocationContext()),
                event.request().id(), event.request().name()));
    }

    private static Invocation invocation(InvocationContext context) {
        return new Invocation(context.invocationId(), context.interfaceName(), context.methodName());
    }

    public record Invocation(UUID invocationId, String interfaceName, String methodName) {}
    public record ToolExecution(Invocation invocation, String toolCallId, String toolName) {}
}
