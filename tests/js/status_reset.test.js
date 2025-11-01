const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const PROJECT_ROOT = path.resolve(__dirname, "..", "..");
const BlobCtor =
  typeof Blob === "undefined"
    ? class MockBlob {
        constructor(parts, options) {
          this.parts = parts;
          this.type = options?.type || "";
        }
      }
    : Blob;

class MockFormData {
  constructor() {
    this.fields = [];
  }

  append(name, value, filename) {
    this.fields.push({ name, value, filename });
  }
}

function createStubElement(initial = {}) {
  const listeners = {};
  const classSet = new Set(initial.classList || []);

  const classList = {
    add: (...names) => {
      names.filter(Boolean).forEach((name) => classSet.add(name));
    },
    remove: (...names) => {
      names.filter(Boolean).forEach((name) => classSet.delete(name));
    },
    toggle: (name, force) => {
      if (force === undefined) {
        if (classSet.has(name)) {
          classSet.delete(name);
          return false;
        }
        classSet.add(name);
        return true;
      }
      if (force) {
        classSet.add(name);
        return true;
      }
      classSet.delete(name);
      return false;
    },
    contains: (name) => classSet.has(name),
    has: (name) => classSet.has(name),
    toArray: () => Array.from(classSet),
  };

  const el = {
    value: initial.value ?? "",
    files: initial.files ?? [],
    disabled: initial.disabled ?? false,
    textContent: initial.textContent ?? "",
    innerHTML: initial.innerHTML ?? "",
    dataset: { ...(initial.dataset || {}) },
    style: { ...(initial.style || {}) },
    classList,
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
      handlers.forEach((fn) => fn.call(el, event));
    },
    getListeners(type) {
      return (listeners[type] || []).slice();
    },
    querySelectorAll: initial.querySelectorAll || (() => []),
    appendChild: initial.appendChild || (() => {}),
    setAttribute: initial.setAttribute || (() => {}),
    focus: initial.focus || (() => {}),
    select: initial.select || (() => {}),
    click: initial.click || (() => {}),
  };

  if (initial.tagName) {
    el.tagName = initial.tagName;
  }

  return el;
}

function loadAppSandbox() {
  const elementCache = {};
  const initialById = {
    statusMsg: { textContent: "Ready.", classList: ["status", "msg"] },
    treePane: { querySelectorAll: () => [] },
  };

  const documentListeners = new Map();
  const documentStub = {
    getElementById(id) {
      if (!elementCache[id]) {
        const init = initialById[id] || {};
        const el = createStubElement(init);
        elementCache[id] = el;
      }
      return elementCache[id];
    },
    createElement(tag) {
      return createStubElement({ tagName: tag.toUpperCase() });
    },
    querySelectorAll() {
      return [];
    },
    addEventListener(type, handler) {
      if (!documentListeners.has(type)) {
        documentListeners.set(type, new Set());
      }
      documentListeners.get(type).add(handler);
    },
    removeEventListener(type, handler) {
      const handlers = documentListeners.get(type);
      if (!handlers) {
        return;
      }
      handlers.delete(handler);
      if (handlers.size === 0) {
        documentListeners.delete(type);
      }
    },
  };

  const sandbox = {
    console,
    setTimeout,
    clearTimeout,
    document: documentStub,
    window: {},
    URL,
    Blob: BlobCtor,
    FormData: MockFormData,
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

  const appSource = fs.readFileSync(
    path.join(PROJECT_ROOT, "static", "app.js"),
    "utf8",
  );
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
  vm.runInContext(appSource, sandbox, { filename: "static/app.js" });

  return sandbox;
}

test("file picker change resets the status bar to Ready", () => {
  const sandbox = loadAppSandbox();
  const { setStatus, document } = sandbox;
  const statusMsg = document.getElementById("statusMsg");
  const fileInput = document.getElementById("fileInput");

  setStatus("Network error while loading schema.", "err");
  assert.equal(statusMsg.textContent, "Network error while loading schema.");
  assert.equal(statusMsg.classList.contains("err"), true);

  fileInput.files = [{ name: "schema.avsc" }];
  fileInput.dispatchEvent("change");

  assert.equal(statusMsg.textContent, "Ready.");
  assert.equal(statusMsg.classList.contains("info"), true);
  assert.equal(statusMsg.classList.contains("err"), false);
});

test("URL input change resets the status bar to Ready", () => {
  const sandbox = loadAppSandbox();
  const { setStatus, document } = sandbox;
  const statusMsg = document.getElementById("statusMsg");
  const schemaUrl = document.getElementById("schemaUrl");

  setStatus("Loaded schema successfully.", "ok");
  assert.equal(statusMsg.classList.contains("ok"), true);

  schemaUrl.value = "https://example.com/schema.json";
  schemaUrl.dispatchEvent("input");

  assert.equal(statusMsg.textContent, "Ready.");
  assert.equal(statusMsg.classList.contains("info"), true);
  assert.equal(statusMsg.classList.contains("ok"), false);
});

test("status remains in error state until all controls validate", async () => {
  const sandbox = loadAppSandbox();
  const { document, attachPerFieldValidation } = sandbox;
  const statusMsg = document.getElementById("statusMsg");
  const treePane = document.getElementById("treePane");

  const first = createStubElement({
    tagName: "INPUT",
    dataset: { path: "first" },
  });
  const second = createStubElement({
    tagName: "INPUT",
    dataset: { path: "second" },
  });
  first.value = "";
  second.value = "";

  const controls = [first, second];
  treePane.children = controls;
  treePane.querySelectorAll = (selector) => {
    if (selector === "[data-path]") {
      return controls.slice();
    }
    if (selector === "[data-path].invalid" || selector === ".invalid") {
      return controls.filter((el) => el.classList.contains("invalid"));
    }
    return [];
  };

  sandbox.__TEST_FIELDS__ = [
    { name: "First Field", path: "first", type: "string", required: true },
    { name: "Second Field", path: "second", type: "string", required: true },
  ];
  vm.runInContext("CURRENT.fields = __TEST_FIELDS__;", sandbox);
  delete sandbox.__TEST_FIELDS__;

  attachPerFieldValidation();

  first.dispatchEvent("blur");
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(statusMsg.classList.contains("err"), true);
  const firstError = "“First Field” is required.";
  assert.equal(statusMsg.textContent, firstError);

  second.value = "ok";
  second.dispatchEvent("blur");
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(statusMsg.classList.contains("err"), true);
  assert.equal(statusMsg.textContent, firstError);

  first.value = "fixed";
  first.dispatchEvent("blur");
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(statusMsg.classList.contains("err"), false);
  assert.equal(statusMsg.classList.contains("info"), true);
  assert.equal(statusMsg.textContent, "Ready.");
});
