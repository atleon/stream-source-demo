# stream-source-demo

Demo project for Kafka-backed Spring Stream Source integration with Atleon,
using simulated LLM prompts and responses.

## Build and run

Requires **JDK 25**.

```sh
./mvnw -nsu clean package
java -jar server/target/server-0.1.0-SNAPSHOT.jar
```

Run `./mvnw spotless:apply` to format Java sources with Palantir Java Format.
Formatting is checked automatically during `./mvnw verify`.

## Project structure

- `api-avro` defines `UserPrompt` and `LlmResponse` and generates their Java classes
  during the build. Both messages carry a user ID and prompt ID; `UserPrompt`
  contains the prompt text, and `LlmResponse` contains the response text.
- `server` runs Spring Boot with an embedded Kafka broker and an in-memory schema
  registry at `mock://demo`. It creates the `user-prompts` and `llm-responses` topics.
- `DemoData` creates canned prompts for three users, keyed by user ID, and returns
  the corresponding canned response after a two-second blocking delay. Responses
  retain the originating user and prompt IDs. No LLM credentials are needed.
- `UserPromptGenerationTask` queues one prompt every five seconds, rotating
  through users and canned prompts. Configure `task.user.prompt.generation.interval`
  to change the fixed delay between executions.

## Publishing through a Stream Source sink

The scheduled task builds an Atleon `KafkaSender` and connects `PublisherSink` to
its stream-based `send` method. The sink puts records into a bounded Stream Source
`BlockingQueueExchange`. Its source side is adapted to a reactive publisher, which
feeds one long-lived Kafka send pipeline on a background virtual thread.

`Sink.send` returns after local enqueueing, without waiting for Kafka. A `Queued`
log records that handoff; a separate `Published` log reports Kafka confirmation
with producer `acks=all`. Sending may continue while the scheduler generates more
prompts. The buffer holds up to `task.user.prompt.generation.buffer-capacity`
records (128 by default), in addition to records already in flight in the sender.
A full buffer rejects the new prompt and logs the failure rather than blocking
the scheduler.

Fixed-delay executions never overlap, so the task needs no lock. On shutdown,
Spring stops scheduled executions, the task completes the sink, and it waits up
to 30 seconds for queued and in-flight sends before closing the sender. A timeout
or interruption cancels the remaining work.

A terminal sending error is logged and closes the sink; subsequent submissions
are rejected until the application restarts. Queued records are held in memory,
so cancellation, pipeline failure, or process termination can lose accepted but
unpublished prompts.

The application currently publishes prompts; the canned response helper is
available for the next integration step. The broker and schema registry are
temporary, so restarting the application starts a fresh demo.
