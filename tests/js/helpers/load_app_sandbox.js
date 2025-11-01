const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { Console } = require("node:console");

const PROJECT_ROOT = path.resolve(__dirname, "../../..");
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

function createStubElement() {
  const classList = {
    add: () => {},
    remove: () => {},
    toggle: () => {},
  };
  return {
    value: "",
    files: [],
    disabled: false,
    textContent: "",
    innerHTML: "",
    dataset: {},
    style: {},
    classList,
    addEventListener: () => {},
    removeEventListener: () => {},
    appendChild: () => {},
    querySelectorAll: () => [],
    setAttribute: () => {},
    focus: () => {},
    select: () => {},
    click: () => {},
  };
}

function loadAppSandbox() {
  if (loadAppSandbox.cache) {
    return loadAppSandbox.cache;
  }

  const elementCache = {};
  const documentListeners = new Map();
  const documentStub = {
    getElementById(id) {
      if (!elementCache[id]) {
        elementCache[id] = createStubElement();
      }
      return elementCache[id];
    },
    createElement() {
      return createStubElement();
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
      const listeners = documentListeners.get(type);
      if (!listeners) {
        return;
      }
      listeners.delete(handler);
      if (listeners.size === 0) {
        documentListeners.delete(type);
      }
    },
  };

  const sandboxConsole = new Console({
    stdout: process.stderr,
    stderr: process.stderr,
  });

  const sandbox = {
    console: sandboxConsole,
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
  try {
    vm.runInContext(
      'if (typeof CURRENT !== "undefined") { globalThis.CURRENT = CURRENT; }',
      sandbox,
    );
  } catch (err) {
    sandbox.console.error("Failed to expose CURRENT in sandbox.", err);
  }

  loadAppSandbox.cache = sandbox;
  return sandbox;
}

function resetSandboxSeed(sandbox) {
  if (sandbox?.CURRENT) {
    sandbox.CURRENT.seedBase = 0;
  }
}

module.exports = {
  loadAppSandbox,
  resetSandboxSeed,
};
