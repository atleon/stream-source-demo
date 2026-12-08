# stream-source-demo

Demonstrates Spring Stream Source's imperative `Source` and `Sink` APIs backed by
Atleon's reactive Kafka receiver and sender. Simulated user prompts are processed
with blocking LLM calls on a virtual thread, preserving acknowledgement through
response publication.

## Build and run

Requires **JDK 25**. No external Kafka broker or LLM credentials are needed.

```sh
./mvnw -nsu clean package
java -jar server/target/server-0.1.0-SNAPSHOT.jar
```

## Follow the prompts and responses

The application starts generating prompts automatically, rotating through three
users (`alice`, `bob`, and `charlie`) and canned prompts. Watch the console for
`Producing user prompt` and `Producing LLM response` messages. Each response
preserves its prompt's `userId` and `promptId`, so the pair can be matched in the
logs. These messages describe processing before publication is confirmed.

Prompt generation waits five seconds after each send completes before generating
the next prompt. `DemoData` simulates each LLM call with a two-second blocking delay. Change
`task.user.prompt.generation.interval` to adjust the generation interval, or set
`task.user.prompt.generation.enabled=false` to disable generation. Press **Ctrl+C**
to stop the application.

## How it works

`api-avro` defines `UserPrompt` and `LlmResponse` and generates their Java classes
during the build. `server` runs Spring Boot with an embedded Kafka broker and an
in-memory schema registry at `mock://demo`.

`UserPromptGenerationTask` publishes prompts to `user-prompts`, keyed by user ID.
`LlmStream` consumes them in the `llm-stream` consumer group, adapts the reactive
receiver to a blocking `Source`, and processes prompts sequentially on a virtual
thread. Responses are sent to `llm-response` with the same key.

`AloSinks` bridges imperative sends to a shared reactive sending pipeline through
a bounded `BlockingQueueExchange`:

- **`sendItemized`:** Used by prompt generation. Each `send` waits for Kafka
  acknowledgement before returning.
- **`sendAlo`:** Used by response processing. Each `send` enqueues the response
  while preserving the input's acknowledgement callbacks. Successful publication
  acknowledges the original prompt; a full queue blocks until space is available.

Kafka offsets are committed based on acknowledged inputs. Processing failures
negatively acknowledge the prompt, and terminated streams are not automatically
restarted. The broker and registry are temporary, so restarting the application
starts a fresh demo.
