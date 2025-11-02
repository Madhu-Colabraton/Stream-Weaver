const { test } = require("node:test");
const assert = require("node:assert/strict");
const { existsSync, readFileSync } = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const { createStubElement, loadAppSandbox } = require("./helpers/app_sandbox");

const PROJECT_ROOT = path.resolve(__dirname, "..", "..");
const APP_PATH = path.join(PROJECT_ROOT, "static", "app.js");
const APP_SOURCE = existsSync(APP_PATH)
  ? readFileSync(APP_PATH, "utf8")
  : "";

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
      kafkaTopic: { tagName: "SELECT" },
      kafkaPartition: { tagName: "SELECT" },
      kafkaOffsetMode: { tagName: "SELECT" },
      btnSubscribe: { classList: [] },
      btnNext: { classList: [] },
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

test("consumer retains last preview when next response is empty", async () => {
  const sandbox = loadConsumerSandbox();
  if (typeof sandbox.clearKafkaPreview !== "function") {
    sandbox.clearKafkaPreview = () => {};
  }
  const { document, clearKafkaPreview, handleConsumerMessageEvent } = sandbox;
  const kafkaMessagePreview = document.getElementById("kafkaMessagePreview");
  const kafkaMessageIdLabel = document.getElementById("kafkaMessageIdLabel");
  const placeholder = vm.runInContext("KAFKA_PREVIEW_PLACEHOLDER", sandbox);
  const consumerState = vm.runInContext("consumerState", sandbox);

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";

  let latestInstance = null;
  sandbox.populateFieldsFromProvided = (instance) => {
    latestInstance = instance ? JSON.parse(JSON.stringify(instance)) : null;
  };
  sandbox.buildInstanceFromForm = () =>
    latestInstance ? { ...latestInstance } : {};

  clearKafkaPreview();
  assert.equal(kafkaMessagePreview.textContent, placeholder);
  assert.equal(consumerState.renderedMessageActive, false);
  assert.equal(kafkaMessageIdLabel.textContent, "");
  assert.equal(kafkaMessageIdLabel.getAttribute("hidden"), "");
  assert.equal(kafkaMessageIdLabel.getAttribute("aria-hidden"), "true");

  await handleConsumerMessageEvent({
    detail: {
      status: "empty",
      topic: "topic_0",
      subject: "topic_0-value",
    },
  });

  assert.equal(kafkaMessagePreview.textContent, placeholder);
  assert.equal(consumerState.renderedMessageActive, false);
  assert.equal(kafkaMessageIdLabel.getAttribute("hidden"), "");

  await handleConsumerMessageEvent({
    detail: {
      status: "ok",
      topic: "topic_0",
      partition: 0,
      subject: "topic_0-value",
      session: "session-123",
      message_id: 37,
      payload: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        session: "session-123",
        schema: {
          kind: "record",
          metadata: { subject: "topic_0-value", version: 6 },
        },
        instance: { greeting: "hello", id: 42 },
        metadata: {
          subject: "topic_0-value",
          session: "session-123",
          version: 6,
        },
        message_id: 37,
      },
    },
  });


  assert.notEqual(kafkaMessagePreview.textContent, placeholder);
  assert.equal(kafkaMessagePreview.textContent, '{"greeting":"hello","id":42}');
  assert.equal(kafkaMessageIdLabel.textContent, "Message ID: 37");
  assert.equal(kafkaMessageIdLabel.getAttribute("hidden"), undefined);
  assert.equal(kafkaMessageIdLabel.getAttribute("aria-hidden"), "false");
  assert.equal(consumerState.renderedMessageActive, true);

  const previewResult = sandbox.refreshKafkaPreview();
  assert.equal(previewResult.ok, true);
  assert.equal(previewResult.messageId, 37);
  const previewPayloadClone = JSON.parse(JSON.stringify(previewResult.payload));
  assert.deepEqual(previewPayloadClone, { greeting: "hello", id: 42 });

  const previewAfterMessage = kafkaMessagePreview.textContent;

  await handleConsumerMessageEvent({
    detail: {
      status: "empty",
      topic: "topic_0",
      subject: "topic_0-value",
    },
  });

  assert.equal(kafkaMessagePreview.textContent, previewAfterMessage);
  assert.equal(consumerState.renderedMessageActive, true);
  assert.equal(kafkaMessageIdLabel.textContent, "Message ID: 37");
  assert.equal(kafkaMessageIdLabel.getAttribute("aria-hidden"), "false");
  const previewResultAfterEmpty = sandbox.refreshKafkaPreview();
  assert.equal(previewResultAfterEmpty.ok, true);
  assert.equal(previewResultAfterEmpty.messageId, 37);
  const payloadAfterEmptyClone = JSON.parse(
    JSON.stringify(previewResultAfterEmpty.payload),
  );
  assert.deepEqual(payloadAfterEmptyClone, { greeting: "hello", id: 42 });
});

test("consumer preview falls back to instance when payload value is null", async () => {
  const sandbox = loadConsumerSandbox();
  if (typeof sandbox.clearKafkaPreview !== "function") {
    sandbox.clearKafkaPreview = () => {};
  }
  const { document, clearKafkaPreview, handleConsumerMessageEvent } = sandbox;
  const kafkaMessagePreview = document.getElementById("kafkaMessagePreview");
  const kafkaMessageIdLabel = document.getElementById("kafkaMessageIdLabel");

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";

  let latestInstance = null;
  sandbox.populateFieldsFromProvided = (instance) => {
    latestInstance = instance ? JSON.parse(JSON.stringify(instance)) : null;
  };
  sandbox.buildInstanceFromForm = () =>
    latestInstance ? { ...latestInstance } : {};

  clearKafkaPreview();

  await handleConsumerMessageEvent({
    detail: {
      status: "ok",
      topic: "topic_0",
      partition: 0,
      subject: "topic_0-value",
      session: "session-123",
      payload: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        session: "session-123",
        value: null,
        payload: {
          value: null,
          instance: { greeting: "hi", id: 7 },
        },
        message_id: "abc-1",
      },
      instance: { greeting: "hi", id: 7 },
    },
  });

  assert.equal(kafkaMessagePreview.textContent, '{"greeting":"hi","id":7}');
  assert.equal(kafkaMessageIdLabel.textContent, "Message ID: abc-1");
});

test("consumer preview caches instance before populating tree", async () => {
  const sandbox = loadConsumerSandbox();
  if (typeof sandbox.clearKafkaPreview !== "function") {
    sandbox.clearKafkaPreview = () => {};
  }
  const { document, clearKafkaPreview, handleConsumerMessageEvent } = sandbox;
  const kafkaMessagePreview = document.getElementById("kafkaMessagePreview");
  const kafkaMessageIdLabel = document.getElementById("kafkaMessageIdLabel");

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";

  let latestInstance = null;
  sandbox.populateFieldsFromProvided = (instance) => {
    latestInstance = instance ? JSON.parse(JSON.stringify(instance)) : null;
    if (instance && typeof instance === "object") {
      instance.toJSON = () => null; // mutate to simulate downstream alteration
      Object.keys(instance).forEach((key) => {
        instance[key] = `mutated:${key}`;
      });
    }
  };
  sandbox.buildInstanceFromForm = () =>
    latestInstance ? { ...latestInstance } : {};

  clearKafkaPreview();

  await handleConsumerMessageEvent({
    detail: {
      status: "ok",
      topic: "topic_0",
      partition: 0,
      subject: "topic_0-value",
      session: "session-123",
      payload: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        session: "session-123",
        value: null,
        payload: {
          value: null,
          instance: { greeting: "hi", id: 7 },
        },
        instance: { greeting: "hi", id: 7 },
        message_id: "xyz-2",
      },
      instance: { greeting: "hi", id: 7 },
    },
  });

  assert.equal(kafkaMessagePreview.textContent, '{"greeting":"hi","id":7}');
  assert.equal(kafkaMessageIdLabel.textContent, "Message ID: xyz-2");
});

test("consumer derives instance from preview payload when instance missing", async () => {
  const sandbox = loadConsumerSandbox();
  const { renderKafkaConsumerRecord } = sandbox;

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";

  let capturedInstance = null;
  sandbox.populateFieldsFromProvided = (instance) => {
    capturedInstance = instance ? JSON.parse(JSON.stringify(instance)) : instance;
  };

  vm.runInContext(
    `renderMergedFormTree = (function () {
      return function renderMergedFormTree(options = {}) {
        globalThis.__capturedRenderOptions = options;
      };
    })();
    globalThis.renderMergedFormTree = renderMergedFormTree;`,
    sandbox,
  );

  const derivedInstance = { greeting: "derived", id: 99 };
  const payload = {
    status: "ok",
    topic: "topic_0",
    subject: "topic_0-value",
    session: "session-abc",
    schema: {
      kind: "record",
      metadata: { subject: "topic_0-value", version: 1 },
      fields: [
        { name: "greeting", type: "string" },
        { name: "id", type: "int" },
      ],
    },
    payload: derivedInstance,
    metadata: {
      subject: "topic_0-value",
      session: "session-abc",
    },
    message_id: "derived-1",
  };

  const result = await renderKafkaConsumerRecord({
    payload,
    detail: {
      status: "ok",
      payload,
    },
  });

  const capturedOptions = sandbox.__capturedRenderOptions;

  assert.equal(result, true);
  assert.ok(capturedInstance);
  assert.equal(capturedInstance.greeting, "derived");
  assert.equal(capturedInstance.id, 99);
  assert.ok(payload.instance);
  assert.equal(payload.instance.greeting, "derived");
  assert.equal(payload.instance.id, 99);
  assert.ok(payload.validated_instance);
  assert.equal(payload.validated_instance.greeting, "derived");
  assert.equal(payload.validated_instance.id, 99);
  assert.ok(payload.payload);
  assert.ok(payload.payload.instance);
  assert.equal(payload.payload.instance.greeting, "derived");
  assert.equal(payload.payload.instance.id, 99);
  assert.ok(payload.payload.validated_instance);
  assert.equal(payload.payload.validated_instance.greeting, "derived");
  assert.equal(payload.payload.validated_instance.id, 99);
  assert.ok(capturedOptions);
  assert.equal(capturedOptions.disablePrefill, true);
  assert.equal(capturedOptions.skipPrefill, true);
  assert.equal(capturedOptions.prefillMode, "skip");
});

test("consumer reuses subscribed topic when response omits topic", async () => {
  const sandbox = loadConsumerSandbox();
  const { document, handleConsumerMessageEvent, buildPayloadForTransport } = sandbox;

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";
  sandbox.populateFieldsFromProvided = () => {};

  const kafkaTopicInput = document.getElementById("kafkaTopic");
  const consumerState = vm.runInContext("consumerState", sandbox);
  consumerState.subscribed = true;
  consumerState.subscribedTopic = "subscribed-topic";
  consumerState.subscribedTopicId = 313;

  await handleConsumerMessageEvent({
    detail: {
      status: "ok",
      partition: 4,
      subject: "topic_0-value",
      session: "session-xyz",
      payload: {
        status: "ok",
        schema: {
          kind: "record",
          metadata: { subject: "topic_0-value", version: 4 },
          fields: [
            { name: "greeting", type: "string" },
            { name: "id", type: "int" },
          ],
        },
        payload: { instance: { greeting: "hey", id: 12 } },
        metadata: { subject: "topic_0-value", session: "session-xyz" },
        message_id: "missing-topic-1",
      },
    },
  });

  assert.equal(kafkaTopicInput.value, "313");
  assert.equal(kafkaTopicInput.dataset.topicName, "subscribed-topic");
  assert.equal(consumerState.selectedTopic, "subscribed-topic");
  assert.equal(consumerState.selectedTopicId, 313);

  const renderedValue = vm.runInContext("consumerState.renderedMessageValue", sandbox);
  const transportPayload = buildPayloadForTransport(renderedValue);
  assert.ok(transportPayload);
  assert.equal(transportPayload.kafka.topic, "subscribed-topic");
});

test("consumer message without topic id applies subscribed topic to send payload", async () => {
  const sandbox = loadConsumerSandbox();
  const { document, handleConsumerMessageEvent, buildPayloadForTransport } = sandbox;
  const kafkaTopicInput = document.getElementById("kafkaTopic");

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";
  sandbox.populateFieldsFromProvided = () => {};

  const derivedInstance = { greeting: "topic-hi", id: 21 };
  const messagePayload = {
    status: "ok",
    topic: "topic_0",
    subject: "topic_0-value",
    session: "session-xyz",
    schema: {
      kind: "record",
      metadata: { subject: "topic_0-value", version: 3 },
      fields: [
        { name: "greeting", type: "string" },
        { name: "id", type: "int" },
      ],
    },
    payload: derivedInstance,
    metadata: { subject: "topic_0-value", session: "session-xyz" },
    message_id: "send-topic-1",
  };

  await handleConsumerMessageEvent({
    detail: {
      status: "ok",
      topic: "topic_0",
      partition: 2,
      subject: "topic_0-value",
      session: "session-xyz",
      payload: messagePayload,
    },
  });

  const consumerState = vm.runInContext("consumerState", sandbox);
  assert.equal(kafkaTopicInput.value, "topic_0");
  assert.equal(consumerState.selectedTopic, "topic_0");
  assert.equal(consumerState.selectedTopicId, null);

  const renderedValue = vm.runInContext("consumerState.renderedMessageValue", sandbox);
  assert.ok(renderedValue);
  const transportPayload = buildPayloadForTransport(renderedValue);
  assert.ok(transportPayload);
  assert.equal(transportPayload.kafka.topic, "topic_0");
});

test("consumer preview preserves bigint payloads without mutation bleed-through", async () => {
  const sandbox = loadConsumerSandbox();
  if (typeof sandbox.clearKafkaPreview !== "function") {
    sandbox.clearKafkaPreview = () => {};
  }
  const {
    document,
    clearKafkaPreview,
    handleConsumerMessageEvent,
    refreshKafkaPreview,
  } = sandbox;
  const kafkaMessagePreview = document.getElementById("kafkaMessagePreview");
  const kafkaMessageIdLabel = document.getElementById("kafkaMessageIdLabel");
  const consumerState = vm.runInContext("consumerState", sandbox);
  const kafkaPreviewTooltip = document.getElementById("kafkaPreviewTooltip");

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.renderMergedFormTree = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => "info";
  sandbox.populateFieldsFromProvided = () => {};
  sandbox.applyKafkaPreviewText = (text) => {
    kafkaMessagePreview.textContent = text;
  };
  sandbox.setKafkaPreviewTip = (text) => {
    if (kafkaPreviewTooltip) {
      kafkaPreviewTooltip.textContent = text;
    }
  };

  clearKafkaPreview();

  const bigintValue = 9007199254740993n;
  const baseInstance = {
    metrics: {
      count: bigintValue,
      nested: { flag: true },
    },
    tags: ["alpha"],
  };

  await handleConsumerMessageEvent({
    detail: {
      status: "ok",
      topic: "topic_0",
      partition: 0,
      subject: "topic_0-value",
      session: "session-123",
      payload: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        session: "session-123",
        payload: {
          instance: baseInstance,
        },
        instance: baseInstance,
        message_id: "big-int-1",
      },
      instance: baseInstance,
    },
  });

  assert.equal(consumerState.renderedMessageValue.metrics.count, bigintValue);
  assert.equal(consumerState.renderedMessageValue.metrics.nested.flag, true);
  assert.equal(Array.isArray(consumerState.renderedMessageValue.tags), true);
  assert.equal(consumerState.renderedMessageValue.tags.length, 1);
  assert.equal(consumerState.renderedMessageValue.tags[0], "alpha");
  assert.equal(
    consumerState.renderedMessageValue.tags.includes("mutated"),
    false,
  );
  assert.equal(
    Object.is(consumerState.renderedMessageValue, baseInstance),
    false,
  );
  assert.equal(
    Object.is(consumerState.renderedMessageValue.metrics, baseInstance.metrics),
    false,
  );

  baseInstance.metrics.count = 1n;
  baseInstance.metrics.nested.flag = false;
  baseInstance.tags.push("mutated");

  assert.equal(consumerState.renderedMessageValue.metrics.count, bigintValue);
  assert.equal(consumerState.renderedMessageValue.metrics.nested.flag, true);
  assert.equal(consumerState.renderedMessageValue.tags.length, 1);
  assert.equal(consumerState.renderedMessageValue.tags[0], "alpha");
  assert.equal(
    consumerState.renderedMessageValue.tags.includes("mutated"),
    false,
  );

  assert.equal(
    kafkaMessagePreview.textContent,
    '{"metrics":{"count":"9007199254740993","nested":{"flag":true}},"tags":["alpha"]}',
  );
  assert.equal(kafkaMessageIdLabel.textContent, "Message ID: big-int-1");

  const previewResult = refreshKafkaPreview();
  assert.equal(previewResult.ok, true);
  assert.equal(typeof previewResult.payload.metrics.count, "bigint");
  assert.equal(previewResult.payload.metrics.count, bigintValue);
  assert.equal(Array.isArray(previewResult.payload.tags), true);
  assert.equal(previewResult.payload.tags.length, 1);
  assert.equal(previewResult.payload.tags[0], "alpha");
});

test("consumer next button highlights on message status and resets afterwards", () => {
  const sandbox = loadConsumerSandbox();
  const { document, setStatus } = sandbox;
  const btnNext = document.getElementById("btnNext");

  assert.equal(btnNext.classList.contains("consumer-next-has-message"), false);

  setStatus("Message received for topic_0.", "ok");
  assert.equal(btnNext.classList.contains("consumer-next-has-message"), true);

  setStatus("No messages available for topic_0.", "info");
  assert.equal(btnNext.classList.contains("consumer-next-has-message"), false);

  setStatus("Subscribed to partition 0 of “topic_0”.", "ok");
  assert.equal(btnNext.classList.contains("consumer-next-has-message"), false);
});

test(
  "consumer infers schema kind from metadata when missing and populates provided values",
  async () => {
    const sandbox = loadConsumerSandbox();
    const {
      populateFieldsFromProvided: originalPopulateFieldsFromProvided = () => {},
      ensureConsumerSchemaForMessage: originalEnsureConsumerSchemaForMessage = async () => ({
        ok: false,
      }),
      populateKafkaPartitionOptionsForTopic: originalPopulateKafkaPartitionOptionsForTopic = () => {},
      refreshRecordSummarySnapshots: originalRefreshRecordSummarySnapshots = () => {},
      refreshAppPropertiesBindings: originalRefreshAppPropertiesBindings = () => {},
      setStatus: originalSetStatus = () => {},
      buildAckMessages: originalBuildAckMessages = () => [],
      assessKafkaAckStatus: originalAssessKafkaAckStatus = () => "ok",
    } = sandbox;

    sandbox.populateKafkaPartitionOptionsForTopic = () => {};
    sandbox.refreshRecordSummarySnapshots = () => {};
    sandbox.refreshAppPropertiesBindings = () => {};
    sandbox.setStatus = () => {};
    sandbox.buildAckMessages = () => [];
    sandbox.assessKafkaAckStatus = () => "ok";

    vm.runInContext(
      `
        (function captureRenderMergedFormTree() {
          const originalRender = renderMergedFormTree;
          renderMergedFormTree = function renderMergedFormTree(options = {}) {
            if (!Array.isArray(globalThis.__testRenderCalls)) {
              globalThis.__testRenderCalls = [];
            }
            globalThis.__testRenderCalls.push(options);
          };
          globalThis.renderMergedFormTree = renderMergedFormTree;
          globalThis.__restoreRenderMergedFormTree = () => {
            renderMergedFormTree = originalRender;
            globalThis.renderMergedFormTree = originalRender;
            delete globalThis.__restoreRenderMergedFormTree;
          };
        })();
      `,
      sandbox,
    );

    let populatedInstance = null;
    let populateOptions = null;
    sandbox.populateFieldsFromProvided = (instance, options = {}) => {
      populatedInstance = instance ? JSON.parse(JSON.stringify(instance)) : instance;
      populateOptions = { ...options };
      return { ok: true };
    };

    const instance = { greeting: "hello", id: 42 };
    const schemaFields = [
      { path: "greeting", name: "greeting", type: "string" },
      { path: "id", name: "id", type: "int" },
    ];
    const schemaMetadata = { schema_type: "json", subject: "topic_0-value" };

    let ensureCalls = 0;
    sandbox.ensureConsumerSchemaForMessage = async () => {
      ensureCalls += 1;
      return {
        ok: true,
        data: {
          metadata: { ...schemaMetadata },
          fields: schemaFields,
          ast: { type: "record" },
        },
      };
    };

    vm.runInContext(
      `
        CURRENT.kind = null;
        CURRENT.metadata = {};
        CURRENT.fields = [];
        CURRENT.ast = null;
        CURRENT.flattened_schema = null;
        consumerState.renderedMessageActive = false;
      `,
      sandbox,
    );

    const entry = {
      payload: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        metadata: { subject: "topic_0-value" },
        schema: {
          metadata: { ...schemaMetadata },
          fields: schemaFields,
          flattened_schema: { properties: { greeting: { type: "string" } } },
        },
        instance,
      },
      detail: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        metadata: { subject: "topic_0-value" },
        schema: {
          metadata: { ...schemaMetadata },
          fields: schemaFields,
        },
        instance,
      },
    };

    try {
      const result = await sandbox.renderKafkaConsumerRecord(entry);
      assert.equal(result, true);
      const renderCalls = vm.runInContext(
        "Array.isArray(__testRenderCalls) ? __testRenderCalls.slice() : []",
        sandbox,
      );
      assert.ok(renderCalls.length >= 1, "renderMergedFormTree should run for consumer message");
      assert.ok(renderCalls[0], "consumer render should supply render options");
      assert.equal(
        renderCalls[0].disablePrefill,
        true,
        "consumer render should disable prefill when populating existing data",
      );
      assert.equal(
        renderCalls[0].skipPrefill,
        true,
        "consumer render should skip prefill when instance data exists",
      );
      assert.equal(
        renderCalls[0].prefillMode,
        "skip",
        "consumer render should force skip prefill mode for provided instances",
      );
      assert.deepEqual(
        populatedInstance,
        instance,
        "populateFieldsFromProvided should receive the provided instance",
      );
      assert.equal(
        populateOptions && populateOptions.allowPrefillFallbacks,
        false,
        "populateFieldsFromProvided should disable fallback-prefill when data is provided",
      );
      const populatedMap = populateOptions && populateOptions.populatedMap;
      assert.ok(
        populatedMap && typeof populatedMap.entries === "function",
        "populate options should include the populated value map",
      );
      const populatedEntries = Array.from(populatedMap.entries()).map(([key, entry]) => [
        key,
        entry && entry.value,
      ]);
      assert.deepEqual(
        populatedEntries,
        [
          ["greeting", "hello"],
          ["id", 42],
        ],
        "populated map should expose the provided values",
      );
      assert.equal(ensureCalls >= 1, true, "ensureConsumerSchemaForMessage should be invoked");
      const currentKind = vm.runInContext("CURRENT.kind", sandbox);
      assert.equal(currentKind, "json");
      const metadataSchemaType = vm.runInContext("CURRENT.metadata.schema_type", sandbox);
      assert.equal(metadataSchemaType, "json");
      const metadataSchemaTypeCamel = vm.runInContext("CURRENT.metadata.schemaType", sandbox);
      assert.equal(metadataSchemaTypeCamel, "json");
    } finally {
      sandbox.populateFieldsFromProvided = originalPopulateFieldsFromProvided;
      sandbox.ensureConsumerSchemaForMessage = originalEnsureConsumerSchemaForMessage;
      sandbox.populateKafkaPartitionOptionsForTopic = originalPopulateKafkaPartitionOptionsForTopic;
      sandbox.refreshRecordSummarySnapshots = originalRefreshRecordSummarySnapshots;
      sandbox.refreshAppPropertiesBindings = originalRefreshAppPropertiesBindings;
      sandbox.setStatus = originalSetStatus;
      sandbox.buildAckMessages = originalBuildAckMessages;
      sandbox.assessKafkaAckStatus = originalAssessKafkaAckStatus;
      vm.runInContext(
        "if (typeof __restoreRenderMergedFormTree === 'function') { __restoreRenderMergedFormTree(); }",
        sandbox,
      );
      loadAppSandbox.cache = null;
    }
  },
);

test('consumer populates tree from JSON string payloads', async () => {
  const sandbox = loadConsumerSandbox();
  const { renderKafkaConsumerRecord } = sandbox;

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => 'ok';
  sandbox.populateKafkaPartitionOptionsForTopic = () => {};

  vm.runInContext(
    `
      (function captureStringPayloadRender() {
        const originalRender = renderMergedFormTree;
        renderMergedFormTree = function renderMergedFormTree(options = {}) {
          globalThis.__stringPayloadRenderOptions = options;
        };
        globalThis.__restoreStringPayloadRender = () => {
          renderMergedFormTree = originalRender;
          delete globalThis.__stringPayloadRenderOptions;
          delete globalThis.__restoreStringPayloadRender;
        };
      })();
    `,
    sandbox,
  );

  let populatedInstance = null;
  sandbox.populateFieldsFromProvided = (instance) => {
    populatedInstance = instance ? JSON.parse(JSON.stringify(instance)) : instance;
    if (instance && typeof instance === 'object') {
      const keys = Object.keys(instance);
      return { total: keys.length, applied: keys.length, missing: [] };
    }
    return { total: 0, applied: 0, missing: [] };
  };

  const payloadInstance = { name: 'Ada', age: 37, timestamp: 1700000000000 };
  const schemaFields = [
    { path: 'name', name: 'name', type: 'string' },
    { path: 'age', name: 'age', type: 'int' },
    { path: 'timestamp', name: 'timestamp', type: 'long' },
  ];

  const payload = {
    status: 'ok',
    topic: 'topic_0',
    subject: 'topic_0-value',
    schema: {
      kind: 'record',
      fields: schemaFields,
      metadata: { subject: 'topic_0-value', schema_type: 'avro' },
    },
    payload: { value: JSON.stringify(payloadInstance) },
    metadata: { subject: 'topic_0-value', schema_type: 'AVRO' },
    message_id: 'json-1',
  };

  try {
    const result = await renderKafkaConsumerRecord({
      payload,
      detail: { status: 'ok', payload },
    });

    assert.equal(result, true);
    assert.deepEqual(populatedInstance, payloadInstance);
    const capturedOptions = sandbox.__stringPayloadRenderOptions;
    assert.ok(capturedOptions);
    assert.equal(capturedOptions.disablePrefill, true);
    assert.equal(capturedOptions.skipPrefill, true);
    assert.equal(capturedOptions.prefillMode, 'skip');
  } finally {
    sandbox.populateFieldsFromProvided = () => {};
    vm.runInContext(
      "if (typeof __restoreStringPayloadRender === 'function') { __restoreStringPayloadRender(); }",
      sandbox,
    );
    loadAppSandbox.cache = null;
  }
});

test('consumer logs debug when no structured instance is available for tree population', async () => {
  const sandbox = loadConsumerSandbox();
  const { renderKafkaConsumerRecord } = sandbox;

  sandbox.releaseAppPropsMessageHeaderLocks = () => {};
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.updateSchemaMetadataDisplay = () => {};
  sandbox.setStatus = () => {};
  sandbox.buildAckMessages = () => [];
  sandbox.assessKafkaAckStatus = () => 'info';
  sandbox.populateKafkaPartitionOptionsForTopic = () => {};
  sandbox.populateFieldsFromProvided = () => ({ total: 0, applied: 0, missing: [] });
  sandbox.renderMergedFormTree = () => {};

  const logs = [];
  const originalConsoleDebug = console.debug;
  console.debug = (...args) => {
    logs.push(args);
  };

  const payload = {
    status: 'ok',
    topic: 'topic_0',
    subject: 'topic_0-value',
    schema: {
      kind: 'record',
      fields: [
        { path: 'name', name: 'name', type: 'string' },
        { path: 'age', name: 'age', type: 'int' },
      ],
      metadata: { subject: 'topic_0-value', schema_type: 'json' },
    },
    payload: { value: 'raw-binary-data' },
    metadata: { subject: 'topic_0-value', schema_type: 'json' },
    message_id: 'log-1',
  };

  try {
    await renderKafkaConsumerRecord({
      payload,
      detail: { status: 'ok', payload },
    });
  } finally {
    console.debug = originalConsoleDebug;
    loadAppSandbox.cache = null;
  }

  const sawLog = logs.some(([message]) => {
    if (typeof message !== 'string') {
      return false;
    }
    if (message.includes('no structured instance found')) {
      return true;
    }
    return message.includes('populated values were not applied to tree');
  });
  assert.equal(sawLog, true);
});

test(
  "consumer infers schema kind from metadata when missing and populates provided values",
  async () => {
    const sandbox = loadConsumerSandbox();
    const {
      populateFieldsFromProvided: originalPopulateFieldsFromProvided = () => {},
      ensureConsumerSchemaForMessage: originalEnsureConsumerSchemaForMessage = async () => ({
        ok: false,
      }),
      populateKafkaPartitionOptionsForTopic: originalPopulateKafkaPartitionOptionsForTopic = () => {},
      refreshRecordSummarySnapshots: originalRefreshRecordSummarySnapshots = () => {},
      refreshAppPropertiesBindings: originalRefreshAppPropertiesBindings = () => {},
      setStatus: originalSetStatus = () => {},
      buildAckMessages: originalBuildAckMessages = () => [],
      assessKafkaAckStatus: originalAssessKafkaAckStatus = () => "ok",
    } = sandbox;

    sandbox.populateKafkaPartitionOptionsForTopic = () => {};
    sandbox.refreshRecordSummarySnapshots = () => {};
    sandbox.refreshAppPropertiesBindings = () => {};
    sandbox.setStatus = () => {};
    sandbox.buildAckMessages = () => [];
    sandbox.assessKafkaAckStatus = () => "ok";

    vm.runInContext(
      `
        (function captureRenderMergedFormTree() {
          const originalRender = renderMergedFormTree;
          renderMergedFormTree = function renderMergedFormTree(options = {}) {
            if (!Array.isArray(globalThis.__testRenderCalls)) {
              globalThis.__testRenderCalls = [];
            }
            globalThis.__testRenderCalls.push(options);
          };
          globalThis.renderMergedFormTree = renderMergedFormTree;
          globalThis.__restoreRenderMergedFormTree = () => {
            renderMergedFormTree = originalRender;
            globalThis.renderMergedFormTree = originalRender;
            delete globalThis.__restoreRenderMergedFormTree;
          };
        })();
      `,
      sandbox,
    );

    let populatedInstance = null;
    let populateOptions = null;
    sandbox.populateFieldsFromProvided = (instance, options = {}) => {
      populatedInstance = instance ? JSON.parse(JSON.stringify(instance)) : instance;
      populateOptions = { ...options };
      return { ok: true };
    };

    const instance = { greeting: "hello", id: 42 };
    const schemaFields = [
      { path: "greeting", name: "greeting", type: "string" },
      { path: "id", name: "id", type: "int" },
    ];
    const schemaMetadata = { schema_type: "json", subject: "topic_0-value" };

    let ensureCalls = 0;
    sandbox.ensureConsumerSchemaForMessage = async () => {
      ensureCalls += 1;
      return {
        ok: true,
        data: {
          metadata: { ...schemaMetadata },
          fields: schemaFields,
          ast: { type: "record" },
        },
      };
    };

    vm.runInContext(
      `
        CURRENT.kind = null;
        CURRENT.metadata = {};
        CURRENT.fields = [];
        CURRENT.ast = null;
        CURRENT.flattened_schema = null;
        consumerState.renderedMessageActive = false;
      `,
      sandbox,
    );

    const entry = {
      payload: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        metadata: { subject: "topic_0-value" },
        schema: {
          metadata: { ...schemaMetadata },
          fields: schemaFields,
          flattened_schema: { properties: { greeting: { type: "string" } } },
        },
        instance,
      },
      detail: {
        status: "ok",
        topic: "topic_0",
        partition: 0,
        subject: "topic_0-value",
        metadata: { subject: "topic_0-value" },
        schema: {
          metadata: { ...schemaMetadata },
          fields: schemaFields,
        },
        instance,
      },
    };

    try {
      const result = await sandbox.renderKafkaConsumerRecord(entry);
      assert.equal(result, true);
      const renderCalls = vm.runInContext(
        "Array.isArray(__testRenderCalls) ? __testRenderCalls.slice() : []",
        sandbox,
      );
      assert.ok(renderCalls.length >= 1, "renderMergedFormTree should run for consumer message");
      assert.ok(renderCalls[0], "consumer render should supply render options");
      assert.equal(
        renderCalls[0].disablePrefill,
        true,
        "consumer render should disable prefill when populating existing data",
      );
      assert.equal(
        renderCalls[0].skipPrefill,
        true,
        "consumer render should skip prefill when instance data exists",
      );
      assert.equal(
        renderCalls[0].prefillMode,
        "skip",
        "consumer render should force skip prefill mode for provided instances",
      );
      assert.deepEqual(
        populatedInstance,
        instance,
        "populateFieldsFromProvided should receive the provided instance",
      );
      assert.equal(
        populateOptions && populateOptions.allowPrefillFallbacks,
        false,
        "populateFieldsFromProvided should disable fallback-prefill when data is provided",
      );
      const populatedMap = populateOptions && populateOptions.populatedMap;
      assert.ok(
        populatedMap && typeof populatedMap.entries === "function",
        "populate options should include the populated value map",
      );
      const populatedEntries = Array.from(populatedMap.entries()).map(([key, entry]) => [
        key,
        entry && entry.value,
      ]);
      assert.deepEqual(
        populatedEntries,
        [
          ["greeting", "hello"],
          ["id", 42],
        ],
        "populated map should expose the provided values",
      );
      assert.equal(ensureCalls >= 1, true, "ensureConsumerSchemaForMessage should be invoked");
      const currentKind = vm.runInContext("CURRENT.kind", sandbox);
      assert.equal(currentKind, "json");
      const metadataSchemaType = vm.runInContext("CURRENT.metadata.schema_type", sandbox);
      assert.equal(metadataSchemaType, "json");
      const metadataSchemaTypeCamel = vm.runInContext("CURRENT.metadata.schemaType", sandbox);
      assert.equal(metadataSchemaTypeCamel, "json");
    } finally {
      sandbox.populateFieldsFromProvided = originalPopulateFieldsFromProvided;
      sandbox.ensureConsumerSchemaForMessage = originalEnsureConsumerSchemaForMessage;
      sandbox.populateKafkaPartitionOptionsForTopic = originalPopulateKafkaPartitionOptionsForTopic;
      sandbox.refreshRecordSummarySnapshots = originalRefreshRecordSummarySnapshots;
      sandbox.refreshAppPropertiesBindings = originalRefreshAppPropertiesBindings;
      sandbox.setStatus = originalSetStatus;
      sandbox.buildAckMessages = originalBuildAckMessages;
      sandbox.assessKafkaAckStatus = originalAssessKafkaAckStatus;
      vm.runInContext(
        "if (typeof __restoreRenderMergedFormTree === 'function') { __restoreRenderMergedFormTree(); }",
        sandbox,
      );
      loadAppSandbox.cache = null;
    }
  },
);
