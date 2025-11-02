const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const PROJECT_ROOT = path.resolve(__dirname, "..", "..", "..");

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
  const attributes = { ...(initial.attributes || {}) };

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
    children: Array.isArray(initial.children) ? [...initial.children] : [],
    scrollTop: initial.scrollTop ?? 0,
    scrollLeft: initial.scrollLeft ?? 0,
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
    querySelector: initial.querySelector || (() => null),
    appendChild(child) {
      this.children.push(child);
      return child;
    },
    prepend(child) {
      this.children.unshift(child);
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
    el.tagName = initial.tagName;
  }

  if (initial.tagName && String(initial.tagName).toUpperCase() === "SELECT") {
    let internalValue = String(el.value ?? "");
    const selectOptions = [];

    Object.defineProperty(el, "options", {
      value: selectOptions,
      writable: false,
      configurable: false,
      enumerable: true,
    });

    Object.defineProperty(el, "selectedOptions", {
      get() {
        return selectOptions.filter((opt) => opt && opt.selected);
      },
      configurable: true,
      enumerable: true,
    });

    Object.defineProperty(el, "value", {
      get() {
        return internalValue;
      },
      set(nextValue) {
        internalValue = String(nextValue ?? "");
        selectOptions.forEach((opt) => {
          if (opt && typeof opt === "object") {
            opt.selected = opt.value === internalValue;
          }
        });
      },
      configurable: true,
      enumerable: true,
    });

    const originalAppendChild = el.appendChild.bind(el);
    el.appendChild = (child) => {
      const appended = originalAppendChild(child);
      selectOptions.push(child);
      if (child && typeof child === "object") {
        if (!Object.prototype.hasOwnProperty.call(child, "selected")) {
          child.selected = false;
        }
        if (child.value === internalValue) {
          child.selected = true;
        }
      }
      return appended;
    };
  }

  return el;
}

function loadAppSandbox(options = {}) {
  const {
    dataset = {},
    initialElements = {},
    documentOverrides = {},
    fetchImplementation = null,
  } = options;

  const elementCache = {};
  const initialById = {
    statusMsg: { textContent: "Ready.", classList: ["status", "msg"] },
    treePane: { querySelectorAll: () => [] },
    ...initialElements,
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
    querySelectorAll: documentOverrides.querySelectorAll || (() => []),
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
    querySelector: documentOverrides.querySelector || (() => null),
  };

  documentStub.body = createStubElement({ dataset: { ...dataset } });
  documentStub.documentElement = createStubElement({ dataset: {} });
  Object.keys(documentOverrides).forEach((key) => {
    if (key !== "querySelector" && key !== "querySelectorAll") {
      documentStub[key] = documentOverrides[key];
    }
  });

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

  const pendingFetchCalls = [];
  const queueingFetch = (...args) =>
    new Promise((resolve, reject) => {
      pendingFetchCalls.push({ args, resolve, reject });
    });
  const installFetch = (impl) => {
    const handler = typeof impl === "function" ? impl : queueingFetch;
    sandbox.fetch = handler;
    sandbox.window.fetch = handler;
    if (handler !== queueingFetch) {
      while (pendingFetchCalls.length > 0) {
        const { args, resolve, reject } = pendingFetchCalls.shift();
        Promise.resolve()
          .then(() => handler(...args))
          .then(resolve, reject);
      }
    }
  };

  installFetch(fetchImplementation);
  sandbox.__installFetchStub = installFetch;

  const defaultAppPath = path.join(PROJECT_ROOT, "static", "app.js");
  const fallbackAppPath = path.join(PROJECT_ROOT, "static", "js", "workbenchApp.js");
  const scriptPath = fs.existsSync(defaultAppPath) ? defaultAppPath : fallbackAppPath;
  const appSource = fs.readFileSync(scriptPath, "utf8");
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
  const relativeName = path.relative(PROJECT_ROOT, scriptPath) || "static/app.js";
  vm.runInContext(appSource, sandbox, { filename: relativeName });

  return sandbox;
}

module.exports = {
  createStubElement,
  loadAppSandbox,
};
