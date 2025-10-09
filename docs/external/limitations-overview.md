# Limitations Overview

The platform generally resolves schema references. In edge cases with cyclical or very deep references, expansion may fail as the process stops after a set number of passes to avoid infinite loops, surfacing an error instead.

Similarly, the Kafka producer workflow expects a flattened schema structure in each request. This schema is threaded through to the queued record, so we cannot deliver bare inline payloads without an accompanying schema definition.

When you load a definition that only lists fields (for example, a bare `fields` array from Avro or a JSON snippet that only declares `properties`), Stream-Weaver now creates a temporary wrapper around those fields inside the [Schema Studio workflow](../pane-inventory.md#pane-availability-by-app) so that the editor and export flows have a valid top-level schema to operate on. The platform still has to guess whether that wrapper should behave like JSON Schema or Avro by scoring familiar keywords and type names, so ambiguous documents might render under the wrong schema kind until you adjust them.【F:server/schema_detect.py†L8-L140】 The wrapper is only used for editing and export previews—the source document you supplied is left untouched.
