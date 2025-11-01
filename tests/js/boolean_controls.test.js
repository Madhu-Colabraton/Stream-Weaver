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

class StubElement {
  constructor(tag = "div") {
    this.tagName = tag.toUpperCase();
    this.children = [];
    this.dataset = {};
    this.attributes = {};
    this.className = "";
    this.value = "";
    this.type = "";
    this.readOnly = false;
    this.name = "";
    this.checked = false;
    this.disabled = false;
    this.files = [];
    this.style = {};
    this.textContent = "";
    this.eventListeners = {};
    this.classList = {
      add: () => {},
      remove: () => {},
      toggle: () => {},
      contains: () => false,
    };
    let inner = "";
    Object.defineProperty(this, "innerHTML", {
      get: () => inner,
      set: (value) => {
        inner = value;
        this.children = [];
      },
      configurable: true,
    });
  }

  appendChild(child) {
    this.children.push(child);
    child.parentNode = this;
    return child;
  }

  prepend(child) {
    this.children.unshift(child);
    child.parentNode = this;
    return child;
  }

  setAttribute(name, value) {
    this.attributes[name] = value;
    if (name === "aria-label") this.ariaLabel = value;
    if (name === "for") this.htmlFor = value;
  }

  addEventListener(type, handler) {
    if (!this.eventListeners[type]) {
      this.eventListeners[type] = [];
    }
    this.eventListeners[type].push(handler);
  }

  focus() {}
  select() {}

  querySelectorAll(selector) {
    const results = [];
    if (selector !== "[data-path]") {
      return results;
    }
    const traverse = (node) => {
      for (const child of node.children) {
        if (
          child.dataset &&
          Object.prototype.hasOwnProperty.call(child.dataset, "path")
        ) {
          results.push(child);
        }
        traverse(child);
      }
    };
    traverse(this);
    return results;
  }
}

function createDocumentStub() {
  const cache = {};
  const listeners = new Map();
  const documentStub = {
    createElement(tag) {
      return new StubElement(tag);
    },
    getElementById(id) {
      if (cache[id]) return cache[id];
      let tag = "div";
      if (id === "fileInput" || id === "schemaUrl") tag = "input";
      else if (
        id === "btnLoad" ||
        id === "btnRegenerate" ||
        id === "btnSend" ||
        id === "btnExport"
      ) {
        tag = "button";
      }
      cache[id] = new StubElement(tag);
      return cache[id];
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

function loadAppSandbox() {
  const { documentStub, cache } = createDocumentStub();
  const sandbox = {
    console,
    setTimeout,
    clearTimeout,
    document: documentStub,
    window: {},
    URL,
    Blob: BlobCtor,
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

  return { sandbox, elements: cache };
}

function renderWithFields(fields) {
  const { sandbox, elements } = loadAppSandbox();
  sandbox.__TEST_FIELDS__ = fields.map((f) => ({ ...f }));
  vm.runInContext("CURRENT.fields = __TEST_FIELDS__;", sandbox);
  vm.runInContext('CURRENT.kind = "test";', sandbox);
  vm.runInContext(
    "CURRENT.flattened_schema = CURRENT.flattened_schema || {};",
    sandbox,
  );
  vm.runInContext("CURRENT.seedBase = 0;", sandbox);
  delete sandbox.__TEST_FIELDS__;
  sandbox.renderMergedFormTree();
  const treePane = elements.treePane;
  const controlsForPath = (path) => {
    const nodes = treePane ? treePane.querySelectorAll("[data-path]") : [];
    return nodes.filter((el) => el.dataset.path === path);
  };
  return { sandbox, treePane, controlsForPath };
}

function findNullToggle(treePane, path) {
  const matches = [];
  const traverse = (node) => {
    if (!node || !node.children) return;
    for (const child of node.children) {
      if (child.dataset && child.dataset.recordPath === path) {
        matches.push(child);
      }
      traverse(child);
    }
  };
  traverse(treePane);
  return matches;
}

test("boolean fields render a select input with true/false options", () => {
  const { treePane, controlsForPath } = renderWithFields([
    { name: "flag", path: "flag", type: "boolean" },
  ]);

  assert.ok(treePane, "treePane should exist");
  const controls = controlsForPath("flag");
  assert.equal(
    controls.length,
    1,
    "boolean field should render a single control",
  );
  const [control] = controls;
  assert.equal(control.tagName, "SELECT");
  assert.equal(control.dataset.path, "flag");

  const options = control.children.filter(
    (child) => child.tagName === "OPTION",
  );
  assert.equal(options.length, 2, "boolean field should expose two options");
  const values = options.map((el) => el.value).sort();
  assert.deepEqual(values, ["false", "true"]);
});

test("nullable boolean fields expose a null option", () => {
  const { controlsForPath } = renderWithFields([
    { name: "maybe", path: "maybe", type: "boolean", nullable: true },
  ]);

  const controls = controlsForPath("maybe");
  assert.equal(
    controls.length,
    1,
    "nullable boolean should render a single control",
  );
  const [control] = controls;
  assert.equal(control.tagName, "SELECT");
  const options = control.children.filter(
    (child) => child.tagName === "OPTION",
  );
  assert.equal(
    options.length,
    3,
    "nullable boolean should expose three options",
  );
  const values = options.map((el) => el.value).sort();
  assert.deepEqual(values, ["false", "null", "true"]);
});

test("buildInstanceFromForm uses the selected boolean value", () => {
  const { sandbox, controlsForPath } = renderWithFields([
    { name: "flag", path: "flag", type: "boolean", nullable: true },
  ]);

  const controls = controlsForPath("flag");
  const [control] = controls;
  const selectValue = (value) => {
    control.value = value;
  };

  selectValue("false");
  let instance = sandbox.buildInstanceFromForm();
  assert.equal(instance.flag, false);

  selectValue("null");
  instance = sandbox.buildInstanceFromForm();
  assert.equal(instance.flag, null);

  selectValue("true");
  instance = sandbox.buildInstanceFromForm();
  assert.equal(instance.flag, true);
});

test("nullable object fields render read-only inputs with a null toggle", () => {
  const { treePane, controlsForPath } = renderWithFields([
    { name: "record", path: "record", type: "object", nullable: true },
    { name: "record.name", path: "record.name", type: "string" },
  ]);

  const recordControls = controlsForPath("record");
  assert.equal(
    recordControls.length,
    1,
    "object field should render a single input",
  );
  const [recordInput] = recordControls;
  assert.equal(recordInput.tagName, "INPUT");
  assert.equal(recordInput.readOnly, true, "object inputs should be read-only");
  assert.notEqual(
    recordInput.value,
    "null",
    "object inputs should render JSON content",
  );
  let parsedInitial;
  assert.doesNotThrow(() => {
    parsedInitial = JSON.parse(recordInput.value);
  });
  assert.ok(
    parsedInitial &&
      typeof parsedInitial === "object" &&
      !Array.isArray(parsedInitial),
    "record input should contain object JSON",
  );

  const toggles = findNullToggle(treePane, "record");
  assert.equal(
    toggles.length,
    1,
    "nullable object should expose a null toggle select",
  );
  const [toggle] = toggles;
  const optionValues = toggle.children
    .filter((child) => child.tagName === "OPTION")
    .map((opt) => opt.value);
  assert.deepEqual(optionValues, ["object", "null"]);
  assert.equal(toggle.value, "object");
});

test("selecting null disables descendants and sets the record snapshot", () => {
  const { sandbox, treePane, controlsForPath } = renderWithFields([
    { name: "record", path: "record", type: "object", nullable: true },
    { name: "record.name", path: "record.name", type: "string" },
  ]);

  const [recordInput] = controlsForPath("record");
  const [childInput] = controlsForPath("record.name");
  const [toggle] = findNullToggle(treePane, "record");

  toggle.value = "null";
  (toggle.eventListeners.change || []).forEach((fn) => fn());

  assert.equal(recordInput.value, "null");
  assert.equal(childInput.disabled, true);
  assert.equal(childInput.dataset.nullGuard, "true");
  const nullMode = vm.runInContext(
    'mergedFormState.nullSelectionByPath.get("record")',
    sandbox,
  );
  assert.equal(nullMode, "null");
});

test("switching back to object re-enables descendants and restores JSON snapshots", () => {
  const { treePane, controlsForPath } = renderWithFields([
    { name: "record", path: "record", type: "object", nullable: true },
    { name: "record.name", path: "record.name", type: "string" },
  ]);

  const [recordInput] = controlsForPath("record");
  const [childInput] = controlsForPath("record.name");
  const [toggle] = findNullToggle(treePane, "record");

  childInput.value = "Alice";
  (childInput.eventListeners.change || []).forEach((fn) => fn());
  assert.deepEqual(JSON.parse(recordInput.value), { name: "Alice" });

  toggle.value = "null";
  (toggle.eventListeners.change || []).forEach((fn) => fn());
  assert.equal(recordInput.value, "null");
  assert.equal(childInput.disabled, true);

  toggle.value = "object";
  (toggle.eventListeners.change || []).forEach((fn) => fn());

  assert.equal(childInput.disabled, false);
  assert.equal(childInput.dataset.nullGuard, undefined);
  assert.deepEqual(JSON.parse(recordInput.value), { name: "Alice" });
});

test("releasing app-props locks keeps null-guarded descendants disabled", () => {
  const { sandbox, treePane, controlsForPath } = renderWithFields([
    { name: "record", path: "record", type: "object", nullable: true },
    { name: "record.name", path: "record.name", type: "string" },
  ]);

  const [childInput] = controlsForPath("record.name");
  const [toggle] = findNullToggle(treePane, "record");

  toggle.value = "null";
  (toggle.eventListeners.change || []).forEach((fn) => fn());
  assert.equal(
    childInput.disabled,
    true,
    "descendant should be disabled after toggling to null",
  );

  const savedValues = vm.runInContext("appPropsState.savedValues", sandbox);
  savedValues.set("record.name", {
    value: "Bob",
    spec: { type: "string" },
    controlStates: [{ disabled: false }],
  });

  sandbox.releaseAppPropsMessageHeaderLocks({ silent: true });

  assert.equal(
    childInput.disabled,
    true,
    "null-guarded control should remain disabled after release",
  );
  assert.equal(childInput.dataset.nullGuard, "true");
  assert.equal(childInput.value, "Bob");
});

test("app-properties skip descendants guarded by a null toggle", () => {
  const { sandbox, treePane, controlsForPath } = renderWithFields([
    { name: "record", path: "record", type: "object", nullable: true },
    { name: "record.name", path: "record.name", type: "string" },
  ]);

  const [recordInput] = controlsForPath("record");
  const [childInput] = controlsForPath("record.name");
  const [toggle] = findNullToggle(treePane, "record");

  childInput.value = "Alice";
  (childInput.eventListeners.change || []).forEach((fn) => fn());
  assert.deepEqual(JSON.parse(recordInput.value), { name: "Alice" });

  toggle.value = "null";
  (toggle.eventListeners.change || []).forEach((fn) => fn());
  assert.equal(
    childInput.disabled,
    true,
    "descendant should be disabled after toggling to null",
  );
  assert.equal(
    childInput.value,
    "Alice",
    "existing value should remain while guarded",
  );

  vm.runInContext(
    'setAppProperties({ "record.name": "Bob" }, { fileName: "app.json" });',
    sandbox,
  );
  const messageCheckbox = sandbox.document.getElementById(
    "chkAppPropsMessageHeader",
  );
  messageCheckbox.checked = true;

  const result = sandbox.applyAppPropsMessageHeader({ silent: true });
  assert.equal(
    result.applied,
    0,
    "app-properties should not apply to null-guarded paths",
  );
  assert.equal(
    childInput.value,
    "Alice",
    "app-properties should not overwrite guarded values",
  );
  assert.equal(
    childInput.dataset.appPropsLocked,
    undefined,
    "guarded controls should not be locked by app-properties",
  );
  assert.equal(
    recordInput.value,
    "null",
    "record snapshot should remain null after applying app-properties",
  );
});
