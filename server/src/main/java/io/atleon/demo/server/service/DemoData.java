package io.atleon.demo.server.service;

import io.atleon.demo.avro.LlmResponse;
import io.atleon.demo.avro.UserPrompt;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

public final class DemoData {

    private static final List<String> USER_IDS = List.of("alice", "bob", "charlie");

    private static final List<PromptResponse> PROMPT_RESPONSES = List.of(
            new PromptResponse(
                    "Suggest a name for a coffee shop.",
                    "How about 'The Daily Grind'? It is a warm, memorable name for a neighborhood coffee shop."),
            new PromptResponse(
                    "Write a short poem about the rain.",
                    "Rain taps softly on the street,\n"
                            + "Silver drops in steady beat,\n"
                            + "Clouds move on and leave the light,\n"
                            + "Everything feels clean and bright."),
            new PromptResponse(
                    "Suggest three ways to take a break from work.",
                    "Take a short walk, stretch for a few minutes, or make a cup of tea away from your screen."));

    private static final Duration RESPONSE_DELAY = Duration.ofSeconds(2);

    private DemoData() {}

    public static UserPrompt userPrompt(long sequence) {
        var userId = USER_IDS.get(Math.floorMod(sequence, USER_IDS.size()));
        var promptResponse = PROMPT_RESPONSES.get(Math.floorMod(sequence / USER_IDS.size(), PROMPT_RESPONSES.size()));
        return new UserPrompt(userId, UUID.randomUUID().toString(), promptResponse.promptText());
    }

    /**
     * Simulates one blocking LLM call for the whole batch. Responses follow the input order
     * and preserve each prompt's user and prompt IDs.
     */
    public static Collection<LlmResponse> llmResponses(Collection<UserPrompt> userPrompts) throws IOException {
        var results = userPrompts.stream()
                .map(it -> new LlmResponse(it.getUserId(), it.getPromptId(), responseText(it)))
                .toList();
        simulateLlmResponseDelay();
        return results;
    }

    /**
     * Simulates a blocking LLM call for one prompt and preserves its user and prompt IDs.
     */
    public static LlmResponse llmResponse(UserPrompt prompt) throws IOException {
        var result = new LlmResponse(prompt.getUserId(), prompt.getPromptId(), responseText(prompt));
        simulateLlmResponseDelay();
        return result;
    }

    private static String responseText(UserPrompt prompt) {
        return PROMPT_RESPONSES.stream()
                .filter(it -> it.promptText().equals(prompt.getPromptText()))
                .map(PromptResponse::responseText)
                .findFirst()
                .orElseThrow();
    }

    private static void simulateLlmResponseDelay() throws IOException {
        try {
            Thread.sleep(RESPONSE_DELAY);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("LLM response interrupted", e);
        }
    }

    private record PromptResponse(String promptText, String responseText) {}
}
