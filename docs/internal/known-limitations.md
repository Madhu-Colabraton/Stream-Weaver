# Known Limitations (Internal)

- Reference flattening stops after 25 iterations; if cyclic or deeply nested links persist beyond that limit, we raise errors instead of resolving them fully.
- JSON Schema `$ref` handling only follows HTTP(S) URLs or in-document fragments, performs unauthenticated GET requests, and caps each download at 5 MB, so other transport schemes, authenticated endpoints, or larger documents are unsupported.
- Schema ingestion enforces a 5 MB ceiling for uploaded files and remote fetches; larger payloads are rejected before parsing.
- Avro named-type expansion relies solely on definitions within the same document and stops after the 25-pass limit, leaving cross-file references or unresolved cycles unexpanded.
- Avro object containers are previewed with their embedded schema and, at most, the first record; additional records are not surfaced in the UI preview.
- Schema inference examines only the first record (or first non-null array entry) of JSON payloads and returns nothing when no suitable sample is found, limiting support for empty or heterogeneous inputs.
- The Kafka producer endpoint requires a schema kind plus a flattened schema object and passes that schema through to the queued record, so schema-less inline messages are currently unsupported.
- Schema Registry connections accept only HTTP(S) URLs and USER_INFO basic-auth credentials parsed from property files; other credential sources or protocols are rejected.
- Field-only schema definitions (documents that expose just `properties`/`fields` without a container object or record) are wrapped in a temporary envelope during the [Schema Studio workflow](../pane-inventory.md#pane-availability-by-app) so that editing/export uses a valid top-level schema. The workflow guesses whether that envelope should be JSON Schema or Avro via heuristic scoring that favours JSON keywords and Avro type markers, so ambiguous documents may still be misclassified.【F:server/schema_detect.py†L8-L140】 The envelope never overwrites the fetched document and is stripped back out before export, which means operators must review the preview payloads carefully when working with bare field lists.
