# Stream-Weaver

Stream-Weaver is a multi-application platform for exploring JSON/Avro schemas and validating data flows that rely on them. The repository now ships four focused products that all reuse a single shared workflow so that fixes to schema loading, normalization, validation, and delivery logic automatically benefit the entire suite.

## Applications

| App | Name | Purpose | Key Overrides |
| --- | ---- | ------- | ------------- |
| A | **Stream-Weaver Schema-Studio** | Upload or link to a schema, inspect the normalized AST, and export validated data to JSON or Avro. | Baseline workflow. |
| B | **Stream-Weaver Kafka-Schema-Registry-Viewer** | Pull schemas from a registry-like source and render the same AST/field specs without allowing file uploads. | Overrides **A1** (schema fetch) to read by subject from the registry. |
| C | **Stream-Weaver Kafka-Producer** | Validate producer payloads using the shared pipeline before handing them to an intermediary transport. | Inherits B’s fetch logic and overrides **A6** to push validated records to the transport. |
| D | **Stream-Weaver Kafka-Consumer** | Validate incoming records, reuse the shared renderer for observability, and forward the payload via the producer delivery stage. | Extends C by consuming data directly (**D1**) and reusing C’s delivery (**D6**). |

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

## Running the apps

The default `app.py` entry point registers all four blueprints. Start the server with:

```bash
flask --app app run
```

Or start it directly while choosing a port for multi-instance development:

```bash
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
- HTTP endpoints for all four applications (`tests/test_apps.py`).

Run the full suite with:

```bash
pytest
```

All apps rely on the same schema core, so any regression in shared code will surface across these tests before shipping.
