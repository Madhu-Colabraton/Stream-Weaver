# Pane inventory and control behaviors

This document summarizes the shared UI panes across the Stream-Weaver apps and records the app-specific control behaviors that matter when refactoring shared templates or workflows.

## Pane availability by app

| Pane | Schema Studio | Registry Viewer | Kafka Producer | Kafka Consumer | Notes |
| --- | --- | --- | --- | --- | --- |
| Load Schema | ✅ | — | — | — | File/URL inputs for loading schemas appear only in Schema Studio, which now also accepts Avro object container files (uploads or `.avro` URLs) and extracts the embedded schema + first record. |
| Status Message | ✅ | ✅ | ✅ | ✅ | Shared status bar with Regenerate + primary action buttons. |
| Schema Tree | ✅ (hidden until schema) | ✅ (hidden until schema) | ✅ (hidden until data) | ✅ (hidden until data) | All apps hide the tree until schema or message data is available. |
| Client Properties | — | ✅ | ✅ | ✅ | Upload + Load/Connect buttons bootstrap registry connectivity. |
| My App Properties | — | — | ✅ | ✅ | JSON or Avro upload with optional message/Kafka header toggles. |
| Schema Registry | — | ✅ | ✅ | ✅ | Subject + schema selectors with metadata badges. |
| Kafka Topics | — | — | ✅ | ✅ | Producer and consumer both use dropdowns; consumer retains offset mode controls. |
| Message Preview | — | — | ✅ | ✅ | Shared preview layout with tooltip toggle. |
| HTTP Debug | ✅ | ✅ | ✅ | ✅ | Included as a partial in every page when HTTP debug mode is enabled. |

## Control variations

- **Auto-population helpers** – Schema Studio, the registry viewer, and the producer all enable deterministic field prefill in the tree pane. The consumer skips this step so that consumed records are rendered without synthetic fallback values.
- **Regenerate button** – Disabled entirely in the consumer because automatic value generation is not supported; other apps share the Regenerate handler to rebuild tree content.
- **Kafka producer vs. consumer** – Both apps reuse the message preview pane, but diverge slightly in controls: the producer focuses on message composition (topic, optional key, payload preview), whereas the consumer emphasises subscription management (topic dropdown, offset mode, Subscribe/Next buttons).
- **Schema registry metadata** – The registry-aware apps share subject/version selectors and metadata badges, enabling a single control flow for registry navigation once the client properties are connected.

## Template factoring opportunities

- Status message panes share identical structure across all apps.
- The Kafka producer and consumer use an identical message preview layout.
- The schema tree container is common to every page and always starts hidden until data is ready.

The accompanying template changes factor these repeated fragments into reusable macros so that future UI tweaks propagate consistently across all apps.
