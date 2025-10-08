# Pane inventory and control behaviors

This document summarizes the shared UI panes across the Stream-Weaver apps and records the app-specific control behaviors that matter when refactoring shared templates or workflows.

## Pane availability by app

| Pane              | Schema Studio            | Registry Viewer          | Kafka Producer         | Kafka Consumer         | Notes                                                                                                                                                                                                                           |
| ----------------- | ------------------------ | ------------------------ | ---------------------- | ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Load Schema       | ✅                       | —                        | —                      | —                      | File/URL inputs for loading schemas appear only in Schema Studio, which now also accepts Avro object container files (uploads or `.avro` URLs) and extracts the embedded schema + first record for the initial tree generation. |
| Status Message    | ✅                       | ✅                       | ✅                     | ✅                     | Shared status bar with Regenerate + primary action buttons in every app.                                                                                                                                                        |
| Schema Tree       | ✅ (hidden until schema) | ✅ (hidden until schema) | ✅ (hidden until data) | ✅ (hidden until data) | All apps hide the tree until schema or message data is available. Schema-only loads prefill the first render once.                                                                                                              |
| Client Properties | —                        | ✅                       | ✅                     | ✅                     | Upload + Load/Connect buttons bootstrap registry connectivity.                                                                                                                                                                  |
| My App Properties | —                        | —                        | ✅                     | ✅                     | JSON or Avro upload with optional message/Kafka header toggles.                                                                                                                                                                 |
| Schema Registry   | —                        | ✅                       | ✅                     | ✅                     | Subject + schema selectors with metadata badges.                                                                                                                                                                                |
| Kafka Topics      | —                        | —                        | ✅                     | ✅                     | Producer and consumer both use dropdowns; consumer retains offset mode controls.                                                                                                                                                |
| Message Preview   | —                        | —                        | ✅                     | ✅                     | Shared preview layout with tooltip toggle.                                                                                                                                                                                      |
| HTTP Debug        | ✅                       | ✅                       | ✅                     | ✅                     | Included as a partial in every page when HTTP debug mode is enabled.                                                                                                                                                            |

## Control variations

- **Auto-population and regeneration** – All apps now share the same workflow. When only a schema is supplied (for example, via a registry lookup or an Avro container without payload data) the first tree render is auto-populated with deterministic sample values and that prefill is not repeated automatically. When schema and data arrive together (from producer uploads, consumer fetches, or pre-seeded registry records), the UI renders the provided data verbatim with no synthetic prefill. The Regenerate action is available in every app and re-runs the auto-population step only when there is no real data attached to the schema.
- **JSON null defaults** – Schema fields that declare `default: null` now surface the literal `'null'` string during the first schema-only render so the default remains visible in the tree. Regenerate mode still skips schema defaults, so a subsequent regenerate run will produce fresh samples instead of reusing the literal `'null'` value.
- **Kafka producer vs. consumer** – Both apps reuse the message preview pane, but diverge slightly in controls: the producer focuses on message composition (topic, optional key, payload preview), whereas the consumer emphasises subscription management (topic dropdown, offset mode, Subscribe/Next buttons).
- **Kafka consumer polling nuance** – Kafka responses that contain multiple records are split on the Python side before they reach the shared preview pane. This ensures that the UI continues to receive a single schema+payload pair per render cycle even when the backend poll batches messages, and keeps the consumer aligned with the schema-only prefill logic used elsewhere.
- **Schema registry metadata** – The registry-aware apps share subject/version selectors and metadata badges, enabling a single control flow for registry navigation once the client properties are connected.

## Template factoring opportunities

- Status message panes share identical structure across all apps.
- The Kafka producer and consumer use an identical message preview layout.
- The schema tree container is common to every page and always starts hidden until data is ready.

The accompanying template changes factor these repeated fragments into reusable macros so that future UI tweaks propagate consistently across all apps.
