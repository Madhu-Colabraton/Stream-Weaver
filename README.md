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

### CLI options

The `app.py` entry point accepts a few additional flags to tailor the runtime:

- `--http-debug` exposes the HTTP debug pane in every application so you can
  inspect request/response payloads while developing features.
- `--schema-cache-dir /path/to/cache` overrides where schema downloads are
  stored on disk. The default is `<cwd>/tmpSchemas`, matching the directory that
  the registry session store prepares when no explicit path is supplied.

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

## Topic Subject Mapping (TSM)

The Kafka producer and consumer apps now share the **Topic Subject Mapping**
(TSM) routine to build a consistent, registry-aware view of available subjects
and the topics they should publish to. The UI panels draw directly from the TSM
payload, so the behaviour demonstrated in the browser matches the JSON emitted
by the endpoints below.

### Subject classes

TSM enumerates all visible subjects and classifies them before resolving any
topics.

- **Key subjects** cover entries whose names end in the configured key suffixes
  (for example, `-key`). They are returned separately so the producer can
  pre-fill record keys and the consumer can tag key payloads in the preview.
- **Value subjects** (the default class) are the primary sources of schema
  information for topic hydration and payload validation.
- **Generic subjects** include any entry that does not match the configured
  suffixes. They are surfaced in the UI but remain unbound to a topic until the
  strategy detection stage produces a candidate.
- **Dropped subjects** represent entries that could not be matched to a live
  topic (for example, because every candidate topic reports zero partitions or
  the registry lacks metadata entirely). They are listed so that readers know
  why a subject disappeared from the topic tables.

### Strategy detection and topic selection

For each subject, TSM inspects the registry payload to discover declared
strategies and embedded topic hints:

1. **Data contract metadata** – The routine scans `metadata` and
   `schemaMetadata` sections for `topic` declarations. If a contract lists a
   topic, that value wins and the strategy is reported as `data-contract`.
2. **Registry strategy hints** – Declared `subjectNameStrategy` values steer the
   inference helpers so that subject-prefix and record-name strategies generate
   the expected topic candidates.
3. **Transport configuration** – Client properties exposed by the registry
   session (such as `streamweaver.producer.topic.<subject>`) and configured
   defaults are evaluated next. They surface as `configured` strategies when
   chosen.
4. **Kafka transport inference** – The Kafka transport falls back to naming
   conventions (e.g. `<subject>-value` → `<subject>`) when no explicit guidance
   exists. These candidates are tagged with their originating inference strategy
   (record name, topic name, etc.).

TSM collates every discovered candidate and records the winning topic and
strategy per subject. The consumer and producer UIs display this history so that
operators can see why a given topic was selected and which alternatives remain
available for manual overrides.

### Background hydration

After the initial classification, TSM hydrates the first five topics immediately
to prime the schema cache for UI interactions. Any remaining topics are queued
for a background worker that continues to hydrate schemas and refresh the cache
without blocking HTTP responses. Subsequent API calls reuse this warmed cache,
keeping the UI responsive even when the registry contains hundreds of subjects.

### Kafka producer API flow

The producer application exposes a set of topic-driven endpoints backed by TSM:

- `GET /kafka-producer/api/topics` builds (or reuses) a TSM snapshot for the
  current registry session and returns the full classification, candidate topic
  lists, and partition counts. The UI calls this endpoint whenever the session
  selector changes to refresh the complete mapping. Subject filter query
  parameters are ignored; the snapshot always reflects the full set of subjects
  registered on the server.
- `GET /kafka-producer/api/topics/<topic>` retrieves the hydrated view for a
  single topic, including the subjects that map to it and the schema versions
  already cached by the background worker.
- `GET /kafka-producer/api/subjects/<subject>/schemas` and
  `GET /kafka-producer/api/subjects/<subject>/schemas/<version>` expose the
  scaffolded schema payloads resolved during hydration. The UI uses these
  responses to fill the schema tree and to preview historic versions without
  running duplicate registry calls.
- `POST /kafka-producer/api/send` sends validated payloads. It honours the
  topic chosen by TSM unless the request explicitly overrides the topic or
  partition inside the `kafka` object, ensuring UI guidance and transport
  behaviour stay aligned.

### Kafka consumer API flow

The consumer experience uses the same TSM snapshot to keep subscriptions in
sync with the producer:

- `GET /kafka-consumer/api/topics` returns the topic and subject tables for the
  active session, mirroring the producer payload so both interfaces show the
  same topic ordering and classification lists.
- `GET /kafka-consumer/api/topic-subjects` filters the snapshot to the topics
  requested by the UI. The response drives the preview panes and makes it clear
  which subjects contribute schemas for each subscription.
- `POST /kafka-consumer/api/subscribe` accepts the chosen topic and optional key
  subject and opens a transport subscription using the resolved topic. Follow-up
  calls to `POST /kafka-consumer/api/next` and `POST /kafka-consumer/api/consume`
  stream records while preserving the registry context returned earlier by TSM.
- `POST /kafka-consumer/api/unsubscribe` detaches the consumer using the same
  session-bound identifiers so that background workers can stop hydrating topics
  that are no longer displayed.

### Legacy heuristics

The previous heuristic-based resolution logic has been removed. All
integrations should rely on the deterministic TSM workflow and associated
endpoints described above.
