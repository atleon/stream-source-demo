# stream-source-demo

Demonstrates Spring Stream Source's imperative `Source` and `Sink` APIs backed by
Atleon's reactive Kafka receiver and sender. Simulated user prompts are processed
with blocking LLM calls on virtual threads, using either a hybrid reactive and
imperative pipeline or a fully imperative processing loop. Both preserve
acknowledgement through response publication.

## Build and run

Requires **JDK 25**. No external Kafka broker or LLM credentials are needed.

```sh
./mvnw -nsu clean package
java -jar server/target/server-0.1.0-SNAPSHOT.jar
```

The default profile is `hybrid`. To run the imperative implementation instead:

```sh
java -jar server/target/server-0.1.0-SNAPSHOT.jar --spring.profiles.active=imperative
```

Use `--spring.profiles.active=hybrid,imperative` to run both implementations. Each
independently processes every prompt and publishes its own response to the same
output topic.

## Follow the prompts and responses

The application starts generating prompts automatically, rotating through three
users (`alice`, `bob`, and `charlie`) and canned prompts. Both modes log
`Producing user prompt`; imperative mode also logs `Producing LLM response`.
These messages precede publication confirmation. Hybrid mode publishes responses
without logging each one. Responses preserve their prompt's `userId` and `promptId`.

Prompt generation waits five seconds after each send completes before generating
the next prompt. `DemoData` simulates each LLM call with a two-second blocking
delay. Change `task.user.prompt.generation.interval` to adjust the generation
interval, or set `task.user.prompt.generation.enabled=false` to disable generation.
Press **Ctrl+C** to stop the application.

## How it works

`api-avro` defines `UserPrompt` and `LlmResponse` and generates their Java classes
during the build. `server` runs Spring Boot with an embedded Kafka broker and an
in-memory schema registry at `mock://demo`.

`UserPromptGenerationTask` publishes prompts to `user-prompts`, keyed by user ID.
It uses `AloSinks.sendItemized`, which waits for Kafka acknowledgement before
returning from each send. The processors use separate consumer groups,
`hybrid-llm-stream` and `imperative-llm-stream`, and publish responses to
`llm-response` with the original key.

- **Hybrid:** `HybridLlmStream` groups prompts by user and processes each user's
  prompts sequentially. Set `stream.hybrid.llm.concurrency` to allow multiple user
  groups to run concurrently (default: 1). Blocking processing writes responses
  to a `BlockingQueueExchange`, adapted back into the reactive sending pipeline.
  Atleon carries acknowledgements through the pipeline and resubscribes on errors.
- **Imperative:** `ImperativeLlmStream` adapts the receiver to a blocking `Source`
  and processes all prompts sequentially on one virtual thread. Responses go
  through `AloSinks.sendAlo`, which enqueues them while preserving the input's
  acknowledgement callbacks. A full queue blocks until space is available.
  A terminated stream is not automatically restarted.

In both modes, successful response publication acknowledges the original prompt,
and Kafka offsets are committed based on acknowledged inputs. The broker and
registry are temporary, so restarting the application starts a fresh demo.
