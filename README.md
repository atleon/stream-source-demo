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

The application generates prompts for `alice`, `bob`, and `charlie` in rotation.
Match each `Producing user prompt` log entry to `Producing LLM response` entries
by `promptId`. Each response preserves the prompt's `userId`, and the logger name
identifies the stream that processed it. Both streams log the response before
sending it to Kafka. Kafka acknowledges publication asynchronously.

Prompt generation waits five seconds after each send completes before generating
the next prompt. `DemoData` simulates each LLM call with a two-second blocking
delay. Change `task.user.prompt.generation.interval` to adjust the generation
interval, or set `task.user.prompt.generation.enabled=false` to disable generation.
Press **Ctrl+C** to stop the application.

`LagLoggingTask` queries each enabled consumer group's lag every five seconds.
Set `task.lag.logging.interval` to change that interval. The first
`Total lag for consumerGroup=...` entries can show zero even with prompts waiting
because Kafka has no committed offset for the group yet. After the first commit,
lag includes work in progress and completed prompts awaiting an offset commit.

## Scale processing with concurrency

Run both implementations with a one-second prompt generation delay and hybrid
concurrency set to 1:

```sh
java -jar server/target/server-0.1.0-SNAPSHOT.jar \
  --spring.profiles.active=hybrid,imperative \
  --task.user.prompt.generation.interval=PT1S \
  --stream.hybrid.llm.concurrency=1
```

Each simulated LLM call takes two seconds. The imperative stream processes one
prompt at a time, so increasing generation to roughly one prompt per second
exceeds its capacity of roughly one prompt every two seconds and starts accruing
consumer lag. With the default batch size of 1, the hybrid stream also accrues lag
at concurrency 1. Watch the lag grow for both consumer groups.

Stop the application, then restart with hybrid concurrency increased to 3:

```sh
java -jar server/target/server-0.1.0-SNAPSHOT.jar \
  --spring.profiles.active=hybrid,imperative \
  --task.user.prompt.generation.interval=PT1S \
  --stream.hybrid.llm.concurrency=3
```

`HybridLlmStream` can now process the three users concurrently while preserving
sequential processing within each user. It has enough processing capacity to keep
up with generation: hybrid lag should stay bounded while imperative lag keeps
growing. Small lag fluctuations are expected because processing and offset
commits take time. Restarting resets the embedded broker, so each command starts
a fresh comparison.

## Process prompts in micro-batches

The hybrid approach can collect several prompts for the same user into one LLM
call. Configure `stream.hybrid.llm.batch.size` (default: 1) and
`stream.hybrid.llm.batch.duration` (default: `PT0.1S`) to control batch formation.
Each batch shares a single simulated two-second call, so three prompts in one
batch take about two seconds of LLM processing rather than six. This amortizes
call overhead and improves throughput alongside concurrency across users.

Larger batch sizes or buffering windows can add latency while collecting prompts.
Choose a size above 1 and a window or generation rate that produces multi-prompt
batches to see the benefit. Processing remains ordered within each user, and a
batch's inputs are acknowledged after all its responses are successfully published.

## How it works

`api-avro` defines `UserPrompt` and `LlmResponse` and generates their Java classes
during the build. `server` runs Spring Boot with an embedded Kafka broker and an
in-memory schema registry at `mock://demo`.

`UserPromptGenerationTask` publishes prompts to `user-prompts`, keyed by user ID.
It uses `AloSinks.sendItemized`, which waits for Kafka acknowledgement before
returning from each send. The processors use separate consumer groups,
`hybrid-llm-stream` and `imperative-llm-stream`, and publish responses to
`llm-response`, keyed by the response's user ID.

- **Hybrid** — `HybridLlmStream` processes batches sequentially for each user.
  `stream.hybrid.llm.concurrency` limits how many users it processes at once
  (default 1). Each batch gets a `LazyIterationSource`. `ReactorAdapter.publishing`
  reads from it on a virtual thread as the sender requests responses. The first
  read triggers one blocking LLM call for the whole batch. Atleon resubscribes
  on errors.
- **Imperative** — `ImperativeLlmStream` reads prompts from a blocking `Source`
  and processes them sequentially on one virtual thread. `AloSinks.send` queues
  each response with the prompt's acknowledgement callbacks. A full queue
  blocks the processing thread until space is available. If the sending pipeline
  fails, the stream stops even when waiting for the next prompt. It does not
  restart automatically.

In both modes, inputs are acknowledged after successful response publication,
and Kafka offsets are committed based on acknowledged inputs. The broker and
registry are temporary, so restarting the application starts a fresh demo.
