# Limitations Overview

The platform generally resolves schema references. In edge cases with cyclical or very deep references, expansion may fail as the process stops after a set number of passes to avoid infinite loops, surfacing an error instead.

Similarly, the Kafka producer workflow expects a flattened schema structure in each request. This schema is threaded through to the queued record, so we cannot deliver bare inline payloads without an accompanying schema definition.

The topic catalogue now exposes cached topics and schema identifiers without inferring subject mappings. The `/kafka-producer/api/topics` endpoint returns the available topics with partition counts plus the schema metadata stored in the cache. Provide the schema identifier explicitly when sending or consuming records because the UI no longer decorates topics with subject guesses.

When you load a definition that only lists fields (for example, a bare `fields` array from Avro or a JSON snippet that only declares `properties`), Stream-Weaver now creates a temporary wrapper around those fields inside the [Schema Studio workflow](../pane-inventory.md#pane-availability-by-app) so that the editor and export flows have a valid top-level schema to operate on.【F:stream_weaver/core/workflow.py†L526-L606】 JSON snippets get a synthetic `type: object`; Avro lists are wrapped in a placeholder record named `StreamWeaverRecord`, and the UI keeps showing the original field list so you always know what you uploaded.【F:stream_weaver/core/workflow.py†L538-L606】 That wrapper is tagged as temporary and is stripped back off before validation, export, or delivery so the payloads you download match the field-only source you supplied.【F:stream_weaver/core/workflow.py†L216-L320】【F:stream_weaver/core/workflow.py†L432-L466】

The platform still has to guess whether that wrapper should behave like JSON Schema or Avro. It scores the document based on keywords and type markers for each format with the following rules:

*   **Avro** is chosen if its score is at least 3.0 and is at least 2 points higher than the JSON score.
*   **JSON Schema** is chosen if its score is at least 0.5 and is at least 1 point higher than the Avro score.
*   In other cases of mixed or low signals, the system defaults to JSON.

Ambiguous payloads might therefore render under the wrong schema kind until you tweak the definition, so double-check the preview before exporting.【F:server/schema_detect.py†L45-L118】
