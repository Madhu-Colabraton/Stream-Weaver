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
      kafkaPreviewTooltip: { textContent: "", classList: [] },
      kafkaMessageIdLabel: {
        textContent: "",
        hidden: true,
        attributes: { "aria-hidden": "true" },
      },
      kafkaPreviewToggle: { classList: [] },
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

function installRenderCapture(sandbox, { includeFieldPaths = false } = {}) {
  const payloadBuilder = includeFieldPaths
    ? `
        let fieldPaths = [];
        if (typeof CURRENT === 'object' && CURRENT && Array.isArray(CURRENT.fields)) {
          fieldPaths = CURRENT.fields.map((field) => {
            if (!field) {
              return null;
            }
            if (field.path && typeof field.path === 'string') {
              return field.path;
            }
            if (field.name && typeof field.name === 'string') {
              return field.name;
            }
            return null;
          });
        }
        globalThis.__testRenderCalls.push({ options: recordedOptions, fieldPaths });
      `
    : `globalThis.__testRenderCalls.push(recordedOptions);`;

  vm.runInContext(
    `
      (function captureRenderMergedFormTree() {
        const originalRender = renderMergedFormTree;
        renderMergedFormTree = function renderMergedFormTree(options) {
          if (!Array.isArray(globalThis.__testRenderCalls)) {
            globalThis.__testRenderCalls = [];
          }
          let recordedOptions = options;
          if (options && typeof options === 'object') {
            recordedOptions = { ...options };
          }
          ${payloadBuilder}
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
}

function readRenderCalls(sandbox) {
  return vm.runInContext(
    "Array.isArray(__testRenderCalls) ? __testRenderCalls.slice() : []",
    sandbox,
  );
}

function restoreRenderCapture(sandbox) {
  vm.runInContext(
    "if (typeof __restoreRenderMergedFormTree === 'function') { __restoreRenderMergedFormTree(); }",
    sandbox,
  );
}

test(
  "consumer schema+data render disables prefill and regenerate refreshes every field",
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
    sandbox.enforceFormValidity = () => ({ ok: true });

    installRenderCapture(sandbox, { includeFieldPaths: true });

    let populatedInstance = null;
    sandbox.populateFieldsFromProvided = (instance) => {
      populatedInstance = instance ? JSON.parse(JSON.stringify(instance)) : instance;
      return { ok: true };
    };

    const instance = { greeting: "hello", id: 42 };
    const schemaFields = [
      { path: "greeting", name: "greeting", type: "string" },
      { path: "id", name: "id", type: "int" },
    ];

    let ensureCalls = 0;
    sandbox.ensureConsumerSchemaForMessage = async () => {
      ensureCalls += 1;
      return {
        ok: true,
        data: {
          metadata: { schema_type: "json", subject: "topic_0-value" },
          fields: schemaFields,
          flattened_schema: { properties: { greeting: { type: "string" }, id: { type: "int" } } },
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
          metadata: { schema_type: "json", subject: "topic_0-value" },
          fields: schemaFields,
          flattened_schema: { properties: { greeting: { type: "string" } } },
        },
        instance,
      },
    };

    try {
      const result = await sandbox.renderKafkaConsumerRecord(entry);
      assert.equal(result, true);
      assert.equal(ensureCalls >= 1, true);
      const renderCalls = readRenderCalls(sandbox);
      assert.ok(renderCalls.length >= 1);
      const firstRender = renderCalls[0];
      assert.ok(firstRender, "render should capture options");
      assert.equal(firstRender.options && firstRender.options.disablePrefill, true);
      assert.equal(firstRender.options && firstRender.options.skipPrefill, true);
      assert.equal(firstRender.options && firstRender.options.prefillMode, "skip");
      assert.deepEqual(firstRender.fieldPaths, ["greeting", "id"]);
      assert.deepEqual(populatedInstance, instance);

      const regenResult = await sandbox.regenerateFormValues();
      assert.equal(regenResult.ok, true);
      const renderCallsAfter = readRenderCalls(sandbox);
      assert.ok(renderCallsAfter.length >= 2);
      const lastRender = renderCallsAfter[renderCallsAfter.length - 1];
      assert.equal(lastRender && lastRender.options && lastRender.options.reason, "regenerate");
      assert.equal(Object.keys((lastRender && lastRender.options) || {}).length, 1);
      assert.deepEqual(lastRender.fieldPaths, ["greeting", "id"]);
      const regenerateHits = vm.runInContext("CURRENT.regenerateHits", sandbox);
      assert.equal(regenerateHits, 1);
    } finally {
      sandbox.populateFieldsFromProvided = originalPopulateFieldsFromProvided;
      sandbox.ensureConsumerSchemaForMessage = originalEnsureConsumerSchemaForMessage;
      sandbox.populateKafkaPartitionOptionsForTopic = originalPopulateKafkaPartitionOptionsForTopic;
      sandbox.refreshRecordSummarySnapshots = originalRefreshRecordSummarySnapshots;
      sandbox.refreshAppPropertiesBindings = originalRefreshAppPropertiesBindings;
      sandbox.setStatus = originalSetStatus;
      sandbox.buildAckMessages = originalBuildAckMessages;
      sandbox.assessKafkaAckStatus = originalAssessKafkaAckStatus;
      restoreRenderCapture(sandbox);
      loadAppSandbox.cache = null;
    }
  },
);

test(
  "consumer data-only payload fetches schema and regenerate refreshes defaults",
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
    sandbox.enforceFormValidity = () => ({ ok: true });

    installRenderCapture(sandbox, { includeFieldPaths: true });

    let populatedInstance = null;
    sandbox.populateFieldsFromProvided = (instance) => {
      populatedInstance = instance ? JSON.parse(JSON.stringify(instance)) : instance;
      return { ok: true };
    };

    const instance = { greeting: "hello", id: 42 };
    const schemaFields = [
      { path: "greeting", name: "greeting", type: "string" },
      { path: "id", name: "id", type: "int" },
    ];

    let ensureCalls = 0;
    let lastEnsureRequest = null;
    sandbox.ensureConsumerSchemaForMessage = async (options = {}) => {
      ensureCalls += 1;
      lastEnsureRequest = { ...options };
      return {
        ok: true,
        data: {
          kind: "json",
          metadata: { schema_type: "json", subject: "topic_0-value" },
          fields: schemaFields,
          flattened_schema: { properties: { greeting: { type: "string" }, id: { type: "int" } } },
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
        partition: 1,
        subject: "topic_0-value",
        metadata: { subject: "topic_0-value", schema_id: 512 },
        instance,
      },
    };

    try {
      const result = await sandbox.renderKafkaConsumerRecord(entry);
      assert.equal(result, true);
      assert.equal(ensureCalls >= 1, true);
      assert.ok(lastEnsureRequest, "ensure call should provide lookup context");
      assert.equal(lastEnsureRequest.subject, "topic_0-value");
      const renderCalls = readRenderCalls(sandbox);
      assert.ok(renderCalls.length >= 1);
      const firstRender = renderCalls[0];
      assert.ok(firstRender);
      assert.equal(firstRender.options && firstRender.options.disablePrefill, true);
      assert.equal(firstRender.options && firstRender.options.skipPrefill, true);
      assert.equal(firstRender.options && firstRender.options.prefillMode, "skip");
      assert.deepEqual(firstRender.fieldPaths, ["greeting", "id"]);
      assert.deepEqual(populatedInstance, instance);
      const currentKind = vm.runInContext("CURRENT.kind", sandbox);
      assert.equal(currentKind, "json");

      const regenResult = await sandbox.regenerateFormValues();
      assert.equal(regenResult.ok, true);
      const renderCallsAfter = readRenderCalls(sandbox);
      assert.ok(renderCallsAfter.length >= 2);
      const lastRender = renderCallsAfter[renderCallsAfter.length - 1];
      assert.equal(lastRender && lastRender.options && lastRender.options.reason, "regenerate");
      assert.equal(Object.keys((lastRender && lastRender.options) || {}).length, 1);
      assert.deepEqual(lastRender.fieldPaths, ["greeting", "id"]);
      const regenerateHits = vm.runInContext("CURRENT.regenerateHits", sandbox);
      assert.equal(regenerateHits, 1);
    } finally {
      sandbox.populateFieldsFromProvided = originalPopulateFieldsFromProvided;
      sandbox.ensureConsumerSchemaForMessage = originalEnsureConsumerSchemaForMessage;
      sandbox.populateKafkaPartitionOptionsForTopic = originalPopulateKafkaPartitionOptionsForTopic;
      sandbox.refreshRecordSummarySnapshots = originalRefreshRecordSummarySnapshots;
      sandbox.refreshAppPropertiesBindings = originalRefreshAppPropertiesBindings;
      sandbox.setStatus = originalSetStatus;
      sandbox.buildAckMessages = originalBuildAckMessages;
      sandbox.assessKafkaAckStatus = originalAssessKafkaAckStatus;
      restoreRenderCapture(sandbox);
      loadAppSandbox.cache = null;
    }
  },
);
