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

Subscribe acknowledgements such as `"subscribed"` are treated as schema updates rather than renderable messages. The handler clears both the preview and tree panes until a payload `instance` or derived preview value is available, so contributors should avoid reintroducing synthetic prefill when the backend delivers metadata-only events.

## Kafka topic resolution

The Kafka producer transport resolves a target topic using the following precedence:

1. **Explicit override** – A topic supplied by the caller always wins so that
   manual inputs in the UI or API can bypass inference when necessary.
2. **Schema Registry subject heuristics** – Subject names are inspected for
   `-key`/`-value` suffixes, and
   record-name fragments (`orders-com.example.Order` → `orders`).
3. **Subject-specific configuration** – Environment variables shaped as
   `STREAM_WEAVER_KAFKA_TOPIC_<SUBJECT>` (where `<SUBJECT>` is upper-cased and
   converted to underscores) or client properties named
   `streamweaver.producer.topic.<subject>`.
4. **Producer defaults** – Client properties (`streamweaver.producer.topic` or
   `topic`) followed by `STREAM_WEAVER_KAFKA_TOPIC`.
5. **Topic prefixes** – Property `streamweaver.producer.topic_prefix` first,
   falling back to `STREAM_WEAVER_KAFKA_TOPIC_PREFIX` and concatenating the
   normalised subject (letters/numbers, dots, underscores, and hyphens).

Leave the topic input empty to rely entirely on automatic resolution.
