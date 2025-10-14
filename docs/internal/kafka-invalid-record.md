# Diagnosing `INVALID_RECORD` send failures in the Kafka consumer

When the Kafka consumer forwards a record back to the producer transport it reuses the
same pipeline as the producer UI. The consumer normalizes the message payload, decodes
Confluent Avro values, and captures the Schema Registry identifier associated with the
record before exposing it to the front-end.

A send request coming from the consumer ultimately invokes the producer endpoint,
which validates the payload against the flattened schema and hands it to the shared
`ProducerWorkflow` implementation. The workflow will re-encode Avro payloads by
prepending the Confluent magic byte and the recorded schema identifier, ensuring that
the replayed message is compatible with the Schema Registry entry that was originally
read.

The final hop is handled by `KafkaTransport`, which hands the encoded payload to the
configured Kafka backend. If the broker rejects the write, it surfaces the error string
returned by the client library in the acknowledgement payload.

A `KafkaError{code=INVALID_RECORD,...}` response therefore indicates that the broker’s
own validation (for example, Confluent Schema Validation) refused the record. The
in-memory store still records the message, but the Kafka acknowledgement carries the
failure reason.

## Investigation checklist

* Confirm that the schema identifier in the consumer payload matches the Schema
  Registry entry for the topic subject. Replays will use this ID when re-encoding the
  Avro payload.
* Verify whether the Kafka cluster enforces broker-side schema validation or other
  topic-level record constraints. Any discrepancy between the recorded schema and the
  cluster configuration will surface as `INVALID_RECORD` during the dispatch stage.
* Inspect the consumer payload headers for additional requirements (such as
  application-specific validation) that may need to be preserved when resending.
* Consult the Topic Subject Mapping APIs when confirming the producer topic. `GET /kafka-producer/api/topics` returns the latest snapshot, while `GET /kafka-producer/api/topics/<topic>` and `/kafka-consumer/api/topic-subjects` surface the hydrated subject metadata. Because only the first five topics are fetched eagerly, expect "generic" or "dropped" badges until the background worker finishes resolving the remaining subjects.【F:stream_weaver/apps/topic_mapping.py†L588-L709】【F:stream_weaver/apps/kafka_consumer.py†L2093-L2178】
