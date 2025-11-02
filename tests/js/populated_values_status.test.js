const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const PROJECT_ROOT = path.resolve(__dirname, "..", "..");
const APP_SOURCE = fs.readFileSync(
  path.join(PROJECT_ROOT, "static", "app.js"),
  "utf8",
);

const BlobCtor =
  typeof Blob === "undefined"
    ? class MockBlob {
        constructor(parts, options) {
          this.parts = parts;
          this.type = options?.type || "";
        }
      }
    : Blob;

function createClassList(initial = []) {
  const set = new Set(initial);
  return {
    add: (...names) => {
      names.filter(Boolean).forEach((name) => set.add(name));
    },
    remove: (...names) => {
      names.filter(Boolean).forEach((name) => set.delete(name));
    },
    toggle: (name, force) => {
      if (force === undefined) {
        if (set.has(name)) {
          set.delete(name);
          return false;
        }
        set.add(name);
        return true;
      }
      if (force) {
        set.add(name);
        return true;
      }
      set.delete(name);
      return false;
    },
    contains: (name) => set.has(name),
    has: (name) => set.has(name),
    toArray: () => Array.from(set),
  };
}

class StubElement {
  constructor(tag = "div") {
    this.tagName = String(tag).toUpperCase();
    this.children = [];
    this.dataset = {};
    this.attributes = {};
    this.style = {};
    this.eventListeners = {};
    this.value = "";
    this.textContent = "";
    this.innerHTML = "";
    this.files = [];
    this.disabled = false;
    this.checked = false;
    this.type = "";
    this.name = "";
    this.classList = createClassList();
  }

  appendChild(child) {
    this.children.push(child);
    child.parentNode = this;
    return child;
  }

  setAttribute(name, value) {
    this.attributes[name] = value;
    if (name === "data-path") {
      this.dataset.path = String(value);
    }
    if (name === "aria-label") {
      this.ariaLabel = value;
    }
  }

  addEventListener(type, handler) {
    if (!this.eventListeners[type]) this.eventListeners[type] = [];
    this.eventListeners[type].push(handler);
  }

  removeEventListener(type, handler) {
    if (!this.eventListeners[type]) return;
    this.eventListeners[type] = this.eventListeners[type].filter(
      (fn) => fn !== handler,
    );
  }

  dispatchEvent(eventOrType, detail) {
    const type =
      typeof eventOrType === "string" ? eventOrType : (eventOrType?.type ?? "");
    if (!type) return;
    const event =
      typeof eventOrType === "string"
        ? { type, ...(detail || {}) }
        : eventOrType || {};
    const handlers = this.eventListeners[type] || [];
    handlers.forEach((fn) => fn.call(this, event));
  }

  querySelectorAll(selector) {
    const results = [];
    const visit = (node) => {
      if (!node) return;
      if (selector === "[data-path]") {
        if (
          node.dataset &&
          Object.prototype.hasOwnProperty.call(node.dataset, "path")
        ) {
          results.push(node);
        }
      } else if (selector === "[data-path].invalid") {
        if (
          node.dataset &&
          Object.prototype.hasOwnProperty.call(node.dataset, "path") &&
          node.classList.contains("invalid")
        ) {
          results.push(node);
        }
      } else if (selector === ".invalid") {
        if (node.classList.contains("invalid")) {
          results.push(node);
        }
      }
      (node.children || []).forEach(visit);
    };
    visit(this);
    return results;
  }

  focus() {}
  select() {}
  click() {}
}

function createDocumentStub() {
  const cache = new Map();
  const tagById = new Map([
    ["fileInput", "input"],
    ["schemaUrl", "input"],
    ["btnLoad", "button"],
    ["btnRegenerate", "button"],
    ["btnSend", "button"],
    ["btnExport", "button"],
    ["bulkActionCount", "input"],
    ["statusMsg", "div"],
    ["treePane", "div"],
  ]);

  const listeners = new Map();
  const documentStub = {
    getElementById(id) {
      if (cache.has(id)) {
        return cache.get(id);
      }
      const tag = tagById.get(id) || "div";
      const el = new StubElement(tag);
      if (id === "statusMsg") {
        el.textContent = "Ready.";
        el.classList.add("status", "msg", "info");
      }
      if (id === "treePane") {
        el.querySelectorAll = StubElement.prototype.querySelectorAll.bind(el);
      }
      cache.set(id, el);
      return el;
    },
    createElement(tag) {
      return new StubElement(tag);
    },
    querySelectorAll() {
      return [];
    },
    addEventListener(type, handler) {
      if (!listeners.has(type)) {
        listeners.set(type, new Set());
      }
      listeners.get(type).add(handler);
    },
    removeEventListener(type, handler) {
      const handlers = listeners.get(type);
      if (!handlers) {
        return;
      }
      handlers.delete(handler);
      if (handlers.size === 0) {
        listeners.delete(type);
      }
    },
  };

  return { documentStub, cache };
}

function loadAppSandbox({ appFlavor } = {}) {
  const { documentStub } = createDocumentStub();
  if (!documentStub.body) {
    documentStub.body = new StubElement("body");
  }
  if (appFlavor) {
    documentStub.body.dataset.app = appFlavor;
  }
  const sandbox = {
    console,
    setTimeout,
    clearTimeout,
    document: documentStub,
    window: {},
    URL,
    Blob: BlobCtor,
    Buffer,
  };
  sandbox.window = sandbox;
  const windowListeners = new Map();
  const addWindowListener = (type, handler) => {
    if (!windowListeners.has(type)) {
      windowListeners.set(type, new Set());
    }
    windowListeners.get(type).add(handler);
  };
  const removeWindowListener = (type, handler) => {
    const handlers = windowListeners.get(type);
    if (!handlers) {
      return;
    }
    handlers.delete(handler);
    if (handlers.size === 0) {
      windowListeners.delete(type);
    }
  };
  sandbox.addEventListener = addWindowListener;
  sandbox.removeEventListener = removeWindowListener;
  sandbox.window.addEventListener = addWindowListener;
  sandbox.window.removeEventListener = removeWindowListener;

  if (typeof sandbox.URL.createObjectURL !== "function") {
    sandbox.URL.createObjectURL = () => "blob:mock";
    sandbox.URL.revokeObjectURL = () => {};
  }

  vm.createContext(sandbox);
  const moduleAccessPath = path.join(PROJECT_ROOT, "static", "js", "moduleAccess.js");
  if (fs.existsSync(moduleAccessPath)) {
    const moduleAccessSource = fs.readFileSync(moduleAccessPath, "utf8");
    const moduleAccessName =
      path.relative(PROJECT_ROOT, moduleAccessPath) || "static/js/moduleAccess.js";
    vm.runInContext(moduleAccessSource, sandbox, { filename: moduleAccessName });
  }
  const numericNormalizersPath = path.join(
    PROJECT_ROOT,
    "static",
    "js",
    "numericNormalizers.js",
  );
  if (fs.existsSync(numericNormalizersPath)) {
    const numericNormalizersSource = fs.readFileSync(numericNormalizersPath, "utf8");
    const numericNormalizersName =
      path.relative(PROJECT_ROOT, numericNormalizersPath) ||
      "static/js/numericNormalizers.js";
    vm.runInContext(numericNormalizersSource, sandbox, { filename: numericNormalizersName });
  }
  vm.runInContext(APP_SOURCE, sandbox, { filename: "static/app.js" });

  return sandbox;
}

test("handleLoadResponse surfaces partially applied provided values", async () => {
  const sandbox = loadAppSandbox();
  const { document } = sandbox;
  const statusMsg = document.getElementById("statusMsg");
  const originalPopulate = sandbox.populateFieldsFromProvided;

  sandbox.renderMergedFormTree = () => {};
  sandbox.populateFieldsFromProvided = () => ({
    total: 3,
    applied: 2,
    missing: ["settings.v1"],
  });

  const response = {
    ok: true,
    json: async () => ({
      kind: "json",
      ast: {},
      flattened_schema: {},
      fields: [],
      metadata: {},
      populated: { "settings.v1": "alpha" },
    }),
  };

  await sandbox.handleLoadResponse(response);

  assert.equal(
    statusMsg.textContent,
    "Loaded JSON schema. Applied 2 populated values. Could not populate: settings.v1.",
  );
  assert.equal(statusMsg.classList.contains("info"), true);
  assert.equal(statusMsg.classList.contains("ok"), false);
  assert.equal(statusMsg.classList.contains("err"), false);

  sandbox.populateFieldsFromProvided = originalPopulate;
});

test("handleLoadResponse reports failures when populated values cannot be applied", async () => {
  const sandbox = loadAppSandbox();
  const { document } = sandbox;
  const statusMsg = document.getElementById("statusMsg");
  const originalPopulate = sandbox.populateFieldsFromProvided;

  sandbox.renderMergedFormTree = () => {};
  sandbox.populateFieldsFromProvided = () => ({
    total: 2,
    applied: 0,
    missing: ["settings.v1", "user.age"],
  });

  const response = {
    ok: true,
    json: async () => ({
      kind: "json",
      ast: {},
      flattened_schema: {},
      fields: [],
      metadata: {},
      populated: { "settings.v1": "alpha" },
    }),
  };

  await sandbox.handleLoadResponse(response);

  assert.equal(
    statusMsg.textContent,
    "Loaded JSON schema. Could not populate: settings.v1, user.age.",
  );
  assert.equal(statusMsg.classList.contains("err"), true);
  assert.equal(statusMsg.classList.contains("info"), false);
  assert.equal(statusMsg.classList.contains("ok"), false);

  sandbox.populateFieldsFromProvided = originalPopulate;
});

test("populateFieldsFromProvided applies escaped paths and surfaces missing entries", () => {
  const sandbox = loadAppSandbox();
  const { document } = sandbox;
  const treePane = document.getElementById("treePane");

  const escapedInput = document.createElement("input");
  escapedInput.dataset.path = "settings\\.v1";
  const simpleInput = document.createElement("input");
  simpleInput.dataset.path = "user.name";

  treePane.querySelectorAll = (selector) => {
    if (selector === "[data-path]") {
      return [escapedInput, simpleInput];
    }
    if (selector === "[data-path].invalid" || selector === ".invalid") {
      return [escapedInput, simpleInput].filter((el) =>
        el.classList.contains("invalid"),
      );
    }
    return [];
  };

  sandbox.__TEST_FIELDS__ = [
    { name: "settings.v1", path: "settings\\.v1", type: "string" },
    { name: "user.name", path: "user.name", type: "string" },
  ];
  vm.runInContext("CURRENT.fields = __TEST_FIELDS__;", sandbox);
  vm.runInContext('CURRENT.kind = CURRENT.kind || "json";', sandbox);
  delete sandbox.__TEST_FIELDS__;

  const result = sandbox.populateFieldsFromProvided({
    escaped: {
      "settings\\.v1": "alpha",
      "unknown\\.field": "ignored",
    },
    flat: {
      "user.name": "Bob",
    },
  });

  assert.equal(escapedInput.value, "alpha");
  assert.equal(simpleInput.value, "Bob");
  assert.equal(result.total, 3);
  assert.equal(result.applied, 2);
  assert.deepEqual(Array.from(result.missing), ["unknown.field"]);
});

test("buildPopulatedValueMap extracts nested instance values", () => {
  const sandbox = loadAppSandbox();

  vm.runInContext(
    `CURRENT.fields = [
      { name: "customer.name", path: "customer.name", type: "string" },
      { name: "customer.id", path: "customer.id", type: "int" },
      { name: "tags.0", path: "tags.0", type: "string" }
    ];`,
    sandbox,
  );

  const valueMap = sandbox.buildPopulatedValueMap({
    customer: { name: "Ada", id: 42 },
    tags: ["alpha", "beta"],
  });

  assert.ok(valueMap && typeof valueMap === "object", "expected populated value map");
  assert.equal(typeof valueMap.get, "function");

  const nameEntry = valueMap.get("customer.name");
  assert.ok(nameEntry, "expected nested name entry");
  assert.equal(nameEntry.value, "Ada");

  const idEntry = valueMap.get("customer.id");
  assert.ok(idEntry, "expected nested id entry");
  assert.equal(idEntry.value, 42);

  const tagEntry = valueMap.get("tags.0");
  assert.ok(tagEntry, "expected array index entry");
  assert.equal(tagEntry.value, "alpha");
});

test("populateFieldsFromProvided fills const-constrained fields when values are absent", () => {
  const sandbox = loadAppSandbox();
  const { document } = sandbox;
  const treePane = document.getElementById("treePane");

  const constInput = document.createElement("input");
  constInput.dataset.path = "dmGeoTag.businessLine";

  treePane.querySelectorAll = (selector) => {
    if (selector === "[data-path]") {
      return [constInput];
    }
    if (selector === "[data-path].invalid" || selector === ".invalid") {
      return [constInput].filter((el) => el.classList.contains("invalid"));
    }
    return [];
  };

  sandbox.__TEST_FIELDS__ = [
    {
      name: "businessLine",
      path: "dmGeoTag.businessLine",
      type: "string",
      const: "personal-banking",
    },
  ];
  vm.runInContext("CURRENT.fields = __TEST_FIELDS__;", sandbox);
  vm.runInContext('CURRENT.kind = CURRENT.kind || "json";', sandbox);
  delete sandbox.__TEST_FIELDS__;

  const result = sandbox.populateFieldsFromProvided({});

  assert.equal(constInput.value, "personal-banking");
  assert.equal(result.total, 1);
  assert.equal(result.applied, 1);
  assert.equal(Array.isArray(result.missing), true);
  assert.equal(result.missing.length, 0);
});

test("populateFieldsFromProvided samples pattern-compatible values when missing", () => {
  const sandbox = loadAppSandbox();
  const { document } = sandbox;
  const treePane = document.getElementById("treePane");

  const patternInput = document.createElement("input");
  patternInput.dataset.path = "account.code";

  treePane.querySelectorAll = (selector) => {
    if (selector === "[data-path]") {
      return [patternInput];
    }
    if (selector === "[data-path].invalid" || selector === ".invalid") {
      return [patternInput].filter((el) => el.classList.contains("invalid"));
    }
    return [];
  };

  sandbox.__TEST_FIELDS__ = [
    {
      name: "account.code",
      path: "account.code",
      type: "string",
      pattern: "^[A-Z]{3}$",
    },
  ];
  vm.runInContext("CURRENT.fields = __TEST_FIELDS__;", sandbox);
  vm.runInContext('CURRENT.kind = CURRENT.kind || "json";', sandbox);
  delete sandbox.__TEST_FIELDS__;

  const result = sandbox.populateFieldsFromProvided({});

  assert.equal(typeof patternInput.value, "string");
  assert.notEqual(patternInput.value.length, 0);
  assert.match(patternInput.value, /^[A-Z]{3}$/);
  assert.equal(result.total, 1);
  assert.equal(result.applied, 1);
  assert.equal(Array.isArray(result.missing), true);
  assert.equal(result.missing.length, 0);
});

test("populateFieldsFromProvided normalizes base64-prefixed byte map entries to hex", () => {
  const sandbox = loadAppSandbox();
  const { document } = sandbox;
  const treePane = document.getElementById("treePane");

  sandbox.Buffer = Buffer;
  sandbox.window.Buffer = Buffer;

  const byteInput = document.createElement("input");
  byteInput.dataset.path = "metadata.api_key";
  byteInput.dataset.byteField = "true";

  treePane.querySelectorAll = (selector) => {
    if (selector === "[data-path]") {
      return [byteInput];
    }
    if (selector === "[data-path].invalid" || selector === ".invalid") {
      return [byteInput].filter((el) => el.classList.contains("invalid"));
    }
    return [];
  };

  sandbox.__TEST_FIELDS__ = [
    { name: "metadata.api_key", path: "metadata.api_key", type: "bytes" },
  ];
  vm.runInContext("CURRENT.fields = __TEST_FIELDS__;", sandbox);
  vm.runInContext('CURRENT.kind = CURRENT.kind || "avro";', sandbox);
  delete sandbox.__TEST_FIELDS__;

  const hexPreview = vm.runInContext(
    'hexStringFromValue("base64:AAEC")',
    sandbox,
  );
  assert.equal(hexPreview, "00 01 02");

  const populated = {
    nested: { metadata: { api_key: "base64:AAEC" } },
    flat: { "metadata.api_key": "base64:AAEC" },
  };

  const result = sandbox.populateFieldsFromProvided(populated);

  assert.equal(byteInput.value, "00 01 02");
  assert.equal(result.total, 1);
  assert.equal(result.applied, 1);
  assert.equal(Array.isArray(result.missing), true);
  assert.equal(result.missing.length, 0);
});

test("legacy export blocks when bulk count exceeds supported range", async () => {
  const sandbox = loadAppSandbox({ appFlavor: "schema-studio" });
  const { document } = sandbox;
  const statusMsg = document.getElementById("statusMsg");
  const bulkInput = document.getElementById("bulkActionCount");
  const btnExport = document.getElementById("btnExport");

  let focusCalls = 0;
  bulkInput.value = "123";
  bulkInput.focus = () => {
    focusCalls += 1;
  };
  bulkInput.select = () => {};

  vm.runInContext('CURRENT.kind = "json";', sandbox);
  vm.runInContext("CURRENT.flattened_schema = {};", sandbox);
  vm.runInContext("CURRENT.dummy_envelope = null;", sandbox);
  vm.runInContext("CURRENT.fields = [];", sandbox);

  sandbox.queryAllTreePane = () => [];
  sandbox.buildInstanceFromForm = () => ({ message: "ok" });
  sandbox.serializeExportPayload = () => {
    throw new Error("serializeExportPayload should not be called");
  };

  let fetchCalls = 0;
  sandbox.fetch = async () => {
    fetchCalls += 1;
    return { ok: true };
  };

  const clickHandlers = btnExport.eventListeners.click || [];
  assert.notEqual(clickHandlers.length, 0);

  await clickHandlers[0]();

  assert.equal(statusMsg.textContent, "Enter a bulk export count from 1 to 99.");
  assert.equal(statusMsg.classList.contains("err"), true);
  assert.equal(focusCalls > 0, true);
  assert.equal(fetchCalls, 0);
});
