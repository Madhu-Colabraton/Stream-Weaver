const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { loadAppSandbox } = require("./helpers/app_sandbox");

function createClassList(initial = []) {
  const values = new Set(initial);
  return {
    add: (...names) => {
      names.filter(Boolean).forEach((name) => values.add(name));
    },
    remove: (...names) => {
      names.filter(Boolean).forEach((name) => values.delete(name));
    },
    toggle: (name, force) => {
      if (force === undefined) {
        if (values.has(name)) {
          values.delete(name);
          return false;
        }
        values.add(name);
        return true;
      }
      if (force) {
        values.add(name);
        return true;
      }
      values.delete(name);
      return false;
    },
    contains: (name) => values.has(name),
    has: (name) => values.has(name),
    toArray: () => Array.from(values),
  };
}

function createStubElement(initial = {}) {
  const listeners = {};
  const attributes = { ...(initial.attributes || {}) };
  const classList = createClassList(initial.classList || []);
  const element = {
    value: initial.value ?? "",
    textContent: initial.textContent ?? "",
    innerHTML: initial.innerHTML ?? "",
    disabled: initial.disabled ?? false,
    dataset: { ...(initial.dataset || {}) },
    style: { ...(initial.style || {}) },
    classList,
    children: [],
    scrollTop: 0,
    scrollLeft: 0,
    addEventListener(type, handler) {
      if (!listeners[type]) listeners[type] = [];
      listeners[type].push(handler);
    },
    removeEventListener(type, handler) {
      if (!listeners[type]) return;
      listeners[type] = listeners[type].filter((fn) => fn !== handler);
    },
    dispatchEvent(eventOrType, maybeEvent) {
      const type =
        typeof eventOrType === "string" ? eventOrType : eventOrType?.type;
      if (!type) return;
      const event =
        typeof eventOrType === "string"
          ? { ...(maybeEvent || {}), type }
          : eventOrType || {};
      const handlers = listeners[type] || [];
      handlers.forEach((fn) => fn.call(element, event));
    },
    appendChild(child) {
      element.children.push(child);
      return child;
    },
    prepend(child) {
      element.children.unshift(child);
      return child;
    },
    setAttribute(name, value) {
      attributes[name] = value;
    },
    getAttribute(name) {
      return attributes[name];
    },
    removeAttribute(name) {
      delete attributes[name];
    },
    focus: initial.focus || (() => {}),
    select: initial.select || (() => {}),
    click: initial.click || (() => {}),
  };

  if (initial.tagName) {
    element.tagName = initial.tagName;
  }

  return element;
}

const fixturePath = path.join(
  __dirname,
  "fixtures",
  "consumer_message_with_schema.json",
);
const messageFixture = JSON.parse(fs.readFileSync(fixturePath, "utf8"));
const SCHEMA_ID = messageFixture.detail?.payload?.metadata?.schema_id;
const SUBJECT = messageFixture.detail?.subject;
const SESSION_ID = messageFixture.detail?.session;

function loadConsumerSandbox() {
  if (loadAppSandbox.cache) {
    loadAppSandbox.cache = null;
  }

  const previewSection = createStubElement({
    classList: ["preview-section"],
  });

  const sandbox = loadAppSandbox({
    dataset: { app: "kafka-consumer" },
    initialElements: {
      kafkaMessagePreview: { textContent: "", dataset: {} },
      kafkaPreviewTooltip: { textContent: "" },
      kafkaMessageIdLabel: {
        textContent: "",
        attributes: { "aria-hidden": "true" },
      },
      kafkaPreviewToggle: {},
      kafkaTopic: { tagName: "SELECT" },
      kafkaPartition: { tagName: "SELECT" },
      kafkaOffsetMode: { tagName: "SELECT" },
      btnSubscribe: {},
      btnNext: {},
      btnSend: {},
      btnExport: {},
      btnRegenerate: {},
    },
    documentOverrides: {
      querySelector: (selector) =>
        selector === ".preview-section" ? previewSection : null,
    },
  });

  try {
    vm.runInContext(
      'if (typeof registryState !== "undefined") { globalThis.registryState = registryState; }',
      sandbox,
    );
  } catch {}

  const registrySchemaSelect = sandbox.document.getElementById("registrySchema");
  if (registrySchemaSelect) {
    registrySchemaSelect.options = [];
    let innerHtmlValue = registrySchemaSelect.innerHTML || "";
    const originalAppendChild = registrySchemaSelect.appendChild.bind(
      registrySchemaSelect,
    );
    registrySchemaSelect.appendChild = (child) => {
      const appended = originalAppendChild(child);
      registrySchemaSelect.options.push(child);
      return appended;
    };
    Object.defineProperty(registrySchemaSelect, "innerHTML", {
      get() {
        return innerHtmlValue;
      },
      set(value) {
        innerHtmlValue = String(value);
        registrySchemaSelect.children = [];
        registrySchemaSelect.options = [];
      },
      configurable: true,
    });
  }

  const schemaResponse = {
    kind: "json",
    metadata: {
      name: "Fixture Schema",
      subject: SUBJECT,
      schema_id: SCHEMA_ID,
      id: SCHEMA_ID,
      version: 1,
    },
    flattened_schema: {
      type: "object",
      properties: {
        greeting: { type: "string" },
        id: { type: "int" },
      },
    },
    original_schema: {
      type: "record",
      name: "FixtureRecord",
      fields: [
        { name: "greeting", type: "string" },
        { name: "id", type: "int" },
      ],
    },
    dummy_envelope: null,
    ast: {
      type: "record",
      name: "FixtureRecord",
      fields: [
        { name: "greeting", type: "string" },
        { name: "id", type: "int" },
      ],
    },
    fields: [
      {
        path: "greeting",
        name: "greeting",
        type: ["string"],
        avroType: "string",
      },
      {
        path: "id",
        name: "id",
        type: ["int"],
        avroType: "int",
      },
    ],
  };

  const originalFetch = sandbox.fetch;
  const fetchStub = async () => ({
    ok: true,
    json: async () => ({ ...schemaResponse }),
  });
  sandbox.fetch = fetchStub;
  sandbox.window.fetch = fetchStub;

  vm.runInContext(
    `
      if (typeof registryState === "object" && registryState) {
        registryState.availableVersions = ["1"];
        registryState.versionDetails = [{
          schema_id: ${JSON.stringify(SCHEMA_ID)},
          schemaId: ${JSON.stringify(SCHEMA_ID)},
          id: ${JSON.stringify(SCHEMA_ID)},
          version: 1,
        }];
        registryState.selectedSubject = "";
        registryState.selectedVersion = "";
      }
    `,
    sandbox,
  );

  return { sandbox, originalFetch };
}

test(
  "message-provided sessions enable schema loads and populate preview panes",
  async () => {
    const { sandbox, originalFetch } = loadConsumerSandbox();
    const { document } = sandbox;
    const treePane = document.getElementById("treePane");
    const kafkaMessagePreview = document.getElementById("kafkaMessagePreview");
    const kafkaMessageIdLabel = document.getElementById("kafkaMessageIdLabel");

    const originalSessionId = vm.runInContext("registryState.sessionId", sandbox);
    vm.runInContext("registryState.sessionId = null;", sandbox);

    sandbox.populateKafkaPartitionOptionsForTopic = () => {};
    sandbox.scheduleConsumerNextAutoPollTimer = () => {};
    sandbox.clearConsumerNextAutoPollTimer = () => {};
    sandbox.markConsumerSequenceHandled = () => {};
    sandbox.syncConsumerControls = () => {};
    sandbox.refreshRecordSummarySnapshots = () => {};
    sandbox.refreshAppPropertiesBindings = () => {};
    sandbox.updateSchemaMetadataDisplay = () => {};
    sandbox.setStatus = () => {};
    sandbox.buildAckMessages = () => [];
    sandbox.assessKafkaAckStatus = () => "ok";

    try {
      const ensureBefore = await sandbox.ensureConsumerSchemaForMessage({
        schemaId: SCHEMA_ID,
        subject: SUBJECT,
      });
      assert.equal(ensureBefore.ok, false);
      assert.equal(ensureBefore.reason, "missing-session");

      await sandbox.handleConsumerMessageEvent(messageFixture);

      assert.equal(vm.runInContext("registryState.sessionId", sandbox), SESSION_ID);
      assert.equal(sandbox.consumerState.renderedMessageActive, true);

      const placeholder = sandbox.KAFKA_PREVIEW_PLACEHOLDER || "";
      assert.notEqual(
        kafkaMessagePreview.textContent.trim(),
        placeholder.trim(),
      );
      assert.ok(
        kafkaMessagePreview.textContent.includes("\"greeting\":\"hello\""),
      );
      assert.equal(kafkaMessageIdLabel.getAttribute("aria-hidden"), "false");
      assert.ok(kafkaMessageIdLabel.textContent.includes("5"));

      const ensureAfter = await sandbox.ensureConsumerSchemaForMessage({
        schemaId: SCHEMA_ID,
        subject: SUBJECT,
      });
      assert.equal(ensureAfter.ok, true);
      assert.equal(ensureAfter.reason, "current-schema");

      assert.equal(treePane.getAttribute("hidden"), undefined);
      assert.ok((treePane.innerHTML || "").includes("Schema & Values"));
    } finally {
      vm.runInContext(
        `registryState.sessionId = ${JSON.stringify(originalSessionId)};`,
        sandbox,
      );
      if (originalFetch) {
        sandbox.fetch = originalFetch;
        sandbox.window.fetch = originalFetch;
      } else {
        delete sandbox.fetch;
        delete sandbox.window.fetch;
      }
      loadAppSandbox.cache = null;
    }
  },
);
