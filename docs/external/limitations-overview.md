# Limitations Overview

While the platform generally resolves schema references, there may be edge cases where cyclical or very deep references cannot be completely expanded because the process intentionally stops after a set number of passes and surfaces an error instead of looping forever.

Similarly, the Kafka producer workflow presently expects a flattened schema structure in each request and threads that schema through to the queued record, so at this time we are not in a position to deliver bare inline payloads without an accompanying schema definition.

