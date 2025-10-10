const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");
const { createStubElement, loadAppSandbox } = require("./helpers/app_sandbox");

function loadConsumerSandbox() {
  const previewSection = createStubElement({ classList: ["preview-section"] });

  return loadAppSandbox({
    dataset: { app: "kafka-consumer" },
    initialElements: {
      kafkaMessagePreview: {
        textContent: "",
        classList: [],
        dataset: {},
        style: {},
      },
      kafkaPreviewTooltip: {
        textContent: "",
        classList: [],
      },
      kafkaMessageIdLabel: {
        textContent: "",
        hidden: true,
        attributes: { "aria-hidden": "true" },
      },
      kafkaPreviewToggle: {
        classList: [],
      },
      btnSend: { classList: [] },
      btnExport: { classList: [] },
      btnRegenerate: { classList: [] },
    },
    documentOverrides: {
      querySelector: (selector) =>
        selector === ".preview-section" ? previewSection : null,
    },
  });
}

test("consumer send restores registry context for replayed message", async () => {
  const sandbox = loadConsumerSandbox();
  const consumerState = sandbox.consumerState;

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";

  consumerState.renderedMessageActive = true;
  consumerState.renderedMessageValue = {
    Address: "Address_884592",
    Name: "Name_508902",
    Pincode: -1933539660,
  };
  const previewText = JSON.stringify(consumerState.renderedMessageValue);
  consumerState.renderedPreviewText = previewText;
  consumerState.renderedPreviewTip = previewText;

  const flattenedSchema = { name: "myVersionSample" };
  const metadata = {
    subject: "myVersionSample-value",
    session: "KSvZPHbm3ySnd5fHfTILZQ",
    version: 3,
    schema_id: 100004,
    group_id: "colabraton-consumers",
  };
  vm.runInContext("CURRENT.kind = 'record';", sandbox);
  vm.runInContext(
    `CURRENT.flattened_schema = ${JSON.stringify(flattenedSchema)};`,
    sandbox,
  );
  vm.runInContext(`CURRENT.metadata = ${JSON.stringify(metadata)};`, sandbox);

  const requests = [];
  sandbox.fetch = async (url, options) => {
    requests.push({ url, options });
    return {
      ok: true,
      json: async () => ({ status: "queued" }),
    };
  };

  await sandbox.handleSendClick();

  assert.equal(requests.length, 1);
  const [{ url, options }] = requests;
  assert.equal(url, "/kafka-producer/api/send");
  assert.equal(options.method, "POST");
  assert.equal(
    options.headers && options.headers["Content-Type"],
    "application/json",
  );

  const payload = JSON.parse(options.body);
  assert.equal(payload.subject, "myVersionSample-value");
  assert.equal(payload.session, "KSvZPHbm3ySnd5fHfTILZQ");
  assert.deepEqual(payload.instance, {
    Address: "Address_884592",
    Name: "Name_508902",
    Pincode: -1933539660,
  });
  assert.equal(payload.version, 3);
  assert.equal(
    JSON.stringify(payload.schema_metadata),
    JSON.stringify(metadata),
  );
  assert.equal(payload.kind, "record");
  assert.deepEqual(payload.flattened_schema, flattenedSchema);

  const currentMetadata = vm.runInContext("CURRENT.metadata", sandbox);
  assert.equal(
    JSON.stringify(currentMetadata),
    JSON.stringify(metadata),
  );

  assert.deepEqual(consumerState.renderedMessageValue, {
    Address: "Address_884592",
    Name: "Name_508902",
    Pincode: -1933539660,
  });
  assert.ok(
    !Object.prototype.hasOwnProperty.call(
      consumerState.renderedMessageValue,
      "subject",
    ),
  );
});

test("consumer send populates kafka transport from metadata when inputs empty", async () => {
  const sandbox = loadConsumerSandbox();
  const consumerState = sandbox.consumerState;

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";

  consumerState.renderedMessageActive = true;
  consumerState.renderedMessageValue = {
    Address: "Address_100001",
    Name: "Name_200002",
    Pincode: 1234,
  };
  const previewText = JSON.stringify(consumerState.renderedMessageValue);
  consumerState.renderedPreviewText = previewText;
  consumerState.renderedPreviewTip = previewText;

  const flattenedSchema = { name: "myVersionSample" };
  const metadata = {
    subject: "myVersionSample-value",
    session: "KSvZPHbm3ySnd5fHfTILZQ",
    version: 3,
    schema_id: 100004,
    topic: "myVersionSample",
    partition: "0",
    key: "TestKey",
    transport: { topic: "myVersionSample", partition: "0", key: "TestKey" },
  };

  vm.runInContext("CURRENT.kind = 'record';", sandbox);
  vm.runInContext(
    `CURRENT.flattened_schema = ${JSON.stringify(flattenedSchema)};`,
    sandbox,
  );
  vm.runInContext(`CURRENT.metadata = ${JSON.stringify(metadata)};`, sandbox);

  sandbox.document.getElementById("kafkaTopic").value = "";
  sandbox.document.getElementById("kafkaPartition").value = "";
  sandbox.document.getElementById("kafkaKey").value = "";

  const requests = [];
  sandbox.fetch = async (url, options) => {
    requests.push({ url, options });
    return {
      ok: true,
      json: async () => ({ status: "queued" }),
    };
  };

  await sandbox.handleSendClick();

  assert.equal(requests.length, 1);
  const [{ options }] = requests;
  const payload = JSON.parse(options.body);

  assert.deepEqual(payload.kafka, {
    topic: "myVersionSample",
    partition: 0,
    key: "TestKey",
  });
});

test("consumer transport keeps existing envelope intact", () => {
  const sandbox = loadConsumerSandbox();

  const flattenedSchema = { name: "myVersionSample" };
  const metadata = {
    subject: "meta-subject",
    session: "meta-session",
    version: 11,
  };

  vm.runInContext("CURRENT.kind = 'record';", sandbox);
  vm.runInContext(
    `CURRENT.flattened_schema = ${JSON.stringify(flattenedSchema)};`,
    sandbox,
  );
  vm.runInContext(`CURRENT.metadata = ${JSON.stringify(metadata)};`, sandbox);

  const previewPayload = {
    subject: "preview-subject",
    session: "preview-session",
    version: 5,
    instance: { foo: "bar" },
    schema_metadata: {
      subject: "preview-subject",
      session: "preview-session",
      version: 5,
    },
  };

  const originalPreview = JSON.parse(JSON.stringify(previewPayload));

  const result = sandbox.buildPayloadForTransport(previewPayload);

  assert.equal(result.subject, "preview-subject");
  assert.equal(result.session, "preview-session");
  assert.equal(result.version, 5);
  assert.equal(result.kind, "record");
  assert.equal(
    JSON.stringify(result.flattened_schema),
    JSON.stringify(flattenedSchema),
  );
  assert.equal(
    JSON.stringify(result.schema_metadata),
    JSON.stringify(metadata),
  );
  assert.strictEqual(result.instance, previewPayload.instance);
  assert.deepEqual(previewPayload, originalPreview);
});
