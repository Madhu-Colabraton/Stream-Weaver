const { test } = require("node:test");
const assert = require("node:assert/strict");

const { loadAppSandbox } = require("./helpers/app_sandbox");

function prepareKafkaConsumerSandbox() {
  const sandbox = loadAppSandbox({ dataset: { app: "kafka-consumer" } });
  const { document } = sandbox;
  const appRoot = document.body;
  if (appRoot && appRoot.dataset) {
    appRoot.dataset.app = "kafka-consumer";
  }
  return sandbox;
}

test("consumer subscribe omits partition when not manually selected", () => {
  const sandbox = prepareKafkaConsumerSandbox();
  const {
    document,
    storeRegistryTopicsFromResponse,
    populateKafkaPartitionOptionsForTopic,
    syncConsumerControls,
    collectConsumerDispatchDetail,
    resolveConsumerRequestDetail,
    buildConsumerRequestPayload,
  } = sandbox;

  const kafkaTopicInput = document.getElementById("kafkaTopic");
  const kafkaPartitionInput = document.getElementById("kafkaPartition");

  kafkaTopicInput.value = "orders";
  storeRegistryTopicsFromResponse({
    topics: ["orders"],
    topic_partitions: { orders: 3 },
  });

  populateKafkaPartitionOptionsForTopic("orders");
  syncConsumerControls();

  const detail = collectConsumerDispatchDetail();
  detail.session = "sess-1";
  const resolved = resolveConsumerRequestDetail(detail);
  const payload = buildConsumerRequestPayload(resolved);

  assert.equal(resolved.partition, "");
  assert.equal(resolved.partitionProvided, false);
  assert.equal(
    Object.prototype.hasOwnProperty.call(payload, "partition"),
    false,
  );
});

test("consumer subscribe includes partition when manually selected", () => {
  const sandbox = prepareKafkaConsumerSandbox();
  const {
    document,
    storeRegistryTopicsFromResponse,
    populateKafkaPartitionOptionsForTopic,
    syncConsumerControls,
    collectConsumerDispatchDetail,
    resolveConsumerRequestDetail,
    buildConsumerRequestPayload,
  } = sandbox;

  const kafkaTopicInput = document.getElementById("kafkaTopic");
  const kafkaPartitionInput = document.getElementById("kafkaPartition");

  kafkaTopicInput.value = "payments";
  storeRegistryTopicsFromResponse({
    topics: ["payments"],
    topic_partitions: { payments: 4 },
  });

  populateKafkaPartitionOptionsForTopic("payments");
  kafkaPartitionInput.value = "2";
  kafkaPartitionInput.dispatchEvent("change");
  syncConsumerControls();

  const detail = collectConsumerDispatchDetail();
  detail.session = "sess-2";
  const resolved = resolveConsumerRequestDetail(detail);
  const payload = buildConsumerRequestPayload(resolved);

  assert.equal(resolved.partition, "2");
  assert.equal(resolved.partitionProvided, true);
  assert.equal(payload.partition, 2);
});
