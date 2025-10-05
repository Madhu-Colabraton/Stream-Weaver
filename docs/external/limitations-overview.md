# Limitations Overview

The platform generally resolves schema references. In edge cases with cyclical or very deep references, expansion may fail as the process stops after a set number of passes to avoid infinite loops, surfacing an error instead.

Similarly, the Kafka producer workflow expects a flattened schema structure in each request. This schema is threaded through to the queued record, so we cannot deliver bare inline payloads without an accompanying schema definition.

