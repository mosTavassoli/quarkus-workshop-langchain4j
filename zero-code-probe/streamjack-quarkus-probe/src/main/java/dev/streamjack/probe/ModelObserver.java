package dev.streamjack.probe;

import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.model.chat.listener.ChatModelErrorContext;
import dev.langchain4j.model.chat.listener.ChatModelListener;
import dev.langchain4j.model.chat.listener.ChatModelRequestContext;
import dev.langchain4j.model.chat.listener.ChatModelResponseContext;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.FinishReason;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.util.List;
import java.util.UUID;

@ApplicationScoped
public class ModelObserver implements ChatModelListener {
    private static final Object CALL_ID = new Object();

    @Inject
    TrialRecorder recorder;

    @Override
    public void onRequest(ChatModelRequestContext context) {
        UUID id = UUID.randomUUID();
        context.attributes().put(CALL_ID, id);
        recorder.record("model_request", new Request(id, context.modelProvider().name(),
                context.chatRequest().modelName(), context.chatRequest().messages().size()));
    }

    @Override
    public void onResponse(ChatModelResponseContext context) {
        ChatResponse response = context.chatResponse();
        var usage = response.tokenUsage();
        recorder.record("model_response", new Response((UUID) context.attributes().get(CALL_ID),
                response.modelName(), response.finishReason(), usage == null ? null : usage.inputTokenCount(),
                usage == null ? null : usage.outputTokenCount(), response.aiMessage().toolExecutionRequests()
                        .stream().map(ToolExecutionRequest::name).toList()));
    }

    @Override
    public void onError(ChatModelErrorContext context) {
        recorder.record("model_error", new Error((UUID) context.attributes().get(CALL_ID),
                context.error().getClass().getName()));
    }

    public record Request(UUID callId, String provider, String model, int messageCount) {}
    public record Response(UUID callId, String model, FinishReason finishReason, Integer inputTokens,
                           Integer outputTokens, List<String> requestedTools) {}
    public record Error(UUID callId, String errorType) {}
}
