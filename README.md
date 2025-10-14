# Stream-Weaver

Stream-Weaver is a multi-application platform for exploring JSON/Avro schemas and validating data flows that rely on them. The repository now ships four focused products that all reuse a single shared workflow so that fixes to schema loading, normalization, validation, and delivery logic automatically benefit the entire suite.

## Applications

| App | Name                                           | Purpose                                                                                                                          | Key Overrides                                                                             |
| --- | ---------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| A   | **Stream-Weaver Schema-Studio**                | Upload or link to a schema, inspect the normalized AST, and export validated data to JSON or Avro.                               | Baseline workflow.                                                                        |
| B   | **Stream-Weaver Kafka-Schema-Registry-Viewer** | Pull schemas from a registry-like source and render the same AST/field specs without allowing file uploads.                      | Overrides **A1** (schema fetch) to read by subject from the registry.                     |
| C   | **Stream-Weaver Kafka-Producer**               | Validate producer payloads using the shared pipeline before handing them to an intermediary transport.                           | Inherits B’s fetch logic and overrides **A6** to push validated records to the transport. |
| D   | **Stream-Weaver Kafka-Consumer**               | Validate incoming records, reuse the shared renderer for observability, and forward the payload via the producer delivery stage. | Extends C by consuming data directly (**D1**) and reusing C’s delivery (**D6**).          |

## Project layout

```
stream_weaver/
  core/                # Shared workflow (A1–A6) and supporting helpers
  apps/                # Flask blueprints for each product + specialised workflows
static/                 # Shared front-end assets
templates/              # HTML templates for the apps
```

The `stream_weaver.core.SchemaWorkflow` class encapsulates the complete pipeline:

1. **A1 – fetch**: pull schema bytes from file, URL, inline text, or an override such as the registry.
2. **A2 – detect**: determine JSON vs Avro and parse into ordered structures.
3. **A3 – normalize**: flatten references/named types and build an ordered AST for the UI.
4. **A4 – field specs**: produce deterministic field specifications used for inline validation and coercion.
5. **A5 – validate data**: coerce and validate outgoing payloads.
6. **A6 – deliver**: emit downloads (App A/B) or hand off to an external transport (App C/D).

Apps B–D subclass or compose the workflow to change only the stages that differ while reusing the rest of the pipeline. This arrangement means any change to the shared core must pass the full test matrix before landing.

Schema-Studio accepts both raw schema definitions and Avro object container files (`.avro`). When a container is uploaded—or a URL ending in `.avro` is provided—the backend reads the embedded schema and exposes the first record as the initial `populated` payload so that the UI immediately renders real data alongside the inferred schema.

## JavaScript bundling

The front-end assets are authored as individual modules under
`static/js/`. Use the bundling script to concatenate those modules into the
single `static/app.js` file served by Flask:

```bash
python build/js_bundle.py
```

The pytest suite invokes this script automatically via `tests/conftest.py`, so
CI and local test runs always exercise the latest bundle. Run the command
manually whenever you edit a module and want to launch the development server
or execute the Node-based front-end tests under `tests/js/`.

## Running the apps

The default `app.py` entry point registers all four blueprints. Start the server with:

```bash
python build/js_bundle.py
flask --app app run
```

Or start it directly while choosing a port for multi-instance development:

```bash
python build/js_bundle.py
python app.py --port 7000
```

Omit the `--port` flag to stick with the default of `5000`.

- Visit `http://localhost:5000/` to choose from all four applications.
- `http://localhost:5000/schema-studio/` launches Schema-Studio (App A).
- `http://localhost:5000/kafka-registry-schema-viewer/` lists registry subjects and documents the API.
- `http://localhost:5000/kafka-producer/` shows how to send validated records via the producer.
- `http://localhost:5000/kafka-consumer/` explains the consumer endpoint that validates and forwards payloads.

To run a single app in isolation, call `create_app(enable=("schema_studio",))` (or the corresponding blueprint name) and expose it via your preferred WSGI server.

## Testing

The pytest suite exercises:

- shared workflow behaviour (`tests/test_workflow.py`),
- the existing field-spec and export validation logic,
- HTTP endpoints for all four applications (`tests/test_apps.py`),
- every schema fixture under `tests/schemas/` via
  `tests/test_sample_schemas.py` so new schemas are validated
  automatically.

Run the full suite with:

```bash
pytest
```

Pytest rebuilds `static/app.js` before the tests start, so you do not need to
call the bundler separately for the Python test matrix. If you are running the
Node-based tests directly (for example via `npm test` in `tests/js/`), execute
`python build/js_bundle.py` first to ensure the bundle reflects the latest
module edits.

All apps rely on the same schema core, so any regression in shared code will surface across these tests before shipping.

## Front-end consumer preview state

The Kafka consumer UI keeps its preview bookkeeping in a singleton object named
`consumerState`. The object is declared with block scope to avoid creating
implicit globals, and then deliberately re-exposed as
`globalThis.consumerState`. This keeps the state reachable from browser dev
tools and the Node-based front-end tests while ensuring that build tooling can
detect accidental reassignments of the binding itself.

Subscribe acknowledgements such as `"subscribed"` are treated as schema updates rather than renderable messages. The handler clears both the preview and tree panes until a payload `instance` or derived preview value is available. Contributors should avoid reintroducing synthetic prefill when the backend delivers metadata-only events.

## Kafka topic resolution

The Kafka producer and consumer now delegate topic lookups to the **Topic Subject
Mapping (TSM) routine**. TSM inspects the connected Schema Registry session,
classifies the discovered subjects, and walks through every topic candidate that
the transport can infer or that data contracts/configuration specify.

* **Key subjects** end in the configured key suffixes and are tracked separately
  so that key/value pairs remain visible to the UI.
* **Value subjects** end in the configured value suffixes and represent the primary schema for a message.
* **Generic subjects** have no recognised suffix; they are still hydrated, but
  the UI presents them as unqualified candidates until a topic is confirmed.
* **Dropped subjects** are recorded when TSM cannot find a usable topic (for
  example, because no partitions are reported or every candidate was filtered
  out). Dropped entries remain in the payload so that operators can spot the
  gaps and fill them in with manual overrides.

TSM returns a snapshot containing the chosen topic per subject, the list of
candidates with their strategies (data-contract, configured, inferred), partition
counts, and schema scaffolds. The snapshot is hydrated in two phases: the first
five topics are resolved immediately and the remaining subjects are streamed to
an asynchronous worker that fetches the latest schemas in the background.【F:stream_weaver/apps/topic_mapping.py†L249-L335】【F:stream_weaver/apps/topic_mapping.py†L588-L709】

Both Kafka-facing UIs call `GET /kafka-producer/api/topics` (and the consumer
variant at `/kafka-consumer/api/topics`) once a registry session is available.
The response seeds the topic dropdown, caches the subject/topic map, and updates
the status badges that label key, value, generic, or dropped subjects. When an
operator focuses a specific topic, the UI follows up with
`GET /kafka-producer/api/topics/<topic>` or `/kafka-consumer/api/topic-subjects`
to retrieve the fully hydrated subject metadata, falling back to background
worker results if the schema fetch is still in flight.【F:stream_weaver/apps/kafka_producer.py†L197-L318】【F:stream_weaver/apps/kafka_consumer.py†L2093-L2178】

Legacy heuristics that pre-date TSM remain available behind `TSM_OLD` markers so
we can validate the new pipeline in production and retire the flagged code paths
once the rollout is complete.【F:stream_weaver/apps/topics.py†L7-L360】【F:stream_weaver/apps/kafka_consumer.py†L1231-L1233】
