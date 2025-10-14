# Known Limitations (Internal)

- Reference flattening stops after 25 iterations; if cyclic or deeply nested links persist beyond that limit, we raise errors instead of resolving them fully.
- JSON Schema `$ref` handling only follows HTTP(S) URLs or in-document fragments, performs unauthenticated GET requests, and caps each download at 5 MB, so other transport schemes, authenticated endpoints, or larger documents are unsupported.
- Schema ingestion enforces a 5 MB ceiling for uploaded files and remote fetches; larger payloads are rejected before parsing.
- Avro named-type expansion relies solely on definitions within the same document and stops after the 25-pass limit, leaving cross-file references or unresolved cycles unexpanded.
- Avro object containers are previewed with their embedded schema and, at most, the first record; additional records are not surfaced in the UI preview.
- Schema inference examines only the first record (or first non-null array entry) of JSON payloads and returns nothing when no suitable sample is found, limiting support for empty or heterogeneous inputs.
- The Kafka producer endpoint requires a schema kind plus a flattened schema object and passes that schema through to the queued record, so schema-less inline messages are currently unsupported.
- Topic Subject Mapping snapshots hydrate the first five topics immediately and queue the rest for the background worker. Calls to `/kafka-producer/api/topics`, `/kafka-producer/api/topics/<topic>`, or `/kafka-consumer/api/topic-subjects` may therefore show "generic" or "dropped" subjects temporarily until the asynchronous fetchers finish.
- Schema Registry connections accept only HTTP(S) URLs and USER_INFO basic-auth credentials parsed from property files; other credential sources or protocols are rejected.
- Field-only schema definitions (documents that expose just `properties`/`fields` without a container object or record) are now wrapped in a temporary envelope during the [Schema Studio workflow](../pane-inventory.md#pane-availability-by-app) so that editing/export continues to operate on a valid top-level schema.【F:stream_weaver/core/workflow.py†L538-L606】 JSON-only payloads get a synthetic `type: object` applied, while Avro field arrays are wrapped in a placeholder record called `StreamWeaverRecord`; both cases capture the original shape as `display_schema` so the editor continues to show the raw field list.【F:stream_weaver/core/workflow.py†L538-L606】 The envelope metadata is marked as temporary and is automatically peeled away again before validation, export, or delivery so the final payload reflects the exact document an operator supplied.【F:stream_weaver/core/workflow.py†L180-L320】【F:stream_weaver/core/workflow.py†L432-L478】

  The workflow still has to guess whether the wrapper should behave like JSON Schema or Avro. It scores the incoming document for JSON keywords versus Avro type markers and accepts the kind based on the following rules:
  *   `json` wins if its score is ≥ 0.5 and it beats the `avro` score by ≥ 1 point.
  *   `avro` wins if its score is ≥ 3.0 and it beats the `json` score by ≥ 2 points.
  *   Documents with mixed or low signals that do not meet these criteria fall back to `json`.
  
  This can cause ambiguous payloads to render under the wrong schema kind until the definition is adjusted.【F:server/schema_detect.py†L45-L110】 Because the temporary envelope never overwrites the stored source, operators should carefully compare the preview and exported payloads when working with bare field lists.
