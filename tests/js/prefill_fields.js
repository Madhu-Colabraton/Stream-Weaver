const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

class StubElement {
  constructor(tag = "div") {
    this.tagName = tag.toUpperCase();
    this.children = [];
    this.dataset = {};
    this.value = "";
    this.disabled = false;
    this.textContent = "";
    this.className = "";
    this.files = [];
    this.eventListeners = {};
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

  dispatchEvent(type) {
    const handlers = this.eventListeners[type] || [];
    handlers.forEach((fn) => fn.call(this, { type }));
  }

  appendChild(child) {
    this.children.push(child);
    child.parentNode = this;
    return child;
  }

  querySelectorAll(selector) {
    if (selector !== "[data-path]") return [];
    const results = [];
    const walk = (node) => {
      if (!node) return;
      if (
        node.dataset &&
        Object.prototype.hasOwnProperty.call(node.dataset, "path")
      ) {
        results.push(node);
      }
      (node.children || []).forEach(walk);
    };
    walk(this);
    return results;
  }

  setAttribute(name, value) {
    if (name === "data-path") {
      this.dataset.path = value;
    }
  }

  focus() {}
  select() {}
}

function createDocumentStub() {
  const cache = {};
  const ids = new Map([
    ["fileInput", "input"],
    ["schemaUrl", "input"],
    ["btnLoad", "button"],
    ["btnRegenerate", "button"],
    ["btnSend", "button"],
    ["btnExport", "button"],
    ["statusMsg", "div"],
    ["treePane", "div"],
  ]);

  const listeners = new Map();

  return {
    getElementById(id) {
      if (!cache[id]) {
        const tag = ids.get(id) || "div";
        cache[id] = new StubElement(tag);
      }
      return cache[id];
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
}

function splitPrefillPath(path) {
  if (path === undefined || path === null) return [];
  const raw = String(path);
  const segments = [];
  let current = "";
  let escaping = false;
  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw[i];
    if (escaping) {
      current += ch;
      escaping = false;
      continue;
    }
    if (ch === "\\") {
      escaping = true;
      continue;
    }
    if (ch === ".") {
      segments.push(current);
      current = "";
      continue;
    }
    current += ch;
  }
  if (escaping) current += "\\";
  segments.push(current);
  return segments
    .filter(Boolean)
    .map((segment) => segment.replace(/~1/g, "/").replace(/~0/g, "~"));
}

function loadAppSandbox() {
  const document = createDocumentStub();
  const sandbox = {
    console,
    setTimeout,
    clearTimeout,
    document,
    window: {},
    URL,
    Blob: typeof Blob === "undefined" ? class MockBlob {} : Blob,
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

  const source = fs.readFileSync(
    path.join(__dirname, "..", "..", "static", "app.js"),
    "utf8",
  );
  vm.createContext(sandbox);
  const moduleAccessPath = path.join(__dirname, "..", "..", "static", "js", "moduleAccess.js");
  if (fs.existsSync(moduleAccessPath)) {
    const moduleAccessSource = fs.readFileSync(moduleAccessPath, "utf8");
    const moduleAccessName =
      path.relative(__dirname, moduleAccessPath) || "static/js/moduleAccess.js";
    vm.runInContext(moduleAccessSource, sandbox, { filename: moduleAccessName });
  }
  const numericNormalizersPath = path.join(
    __dirname,
    "..",
    "..",
    "static",
    "js",
    "numericNormalizers.js",
  );
  if (fs.existsSync(numericNormalizersPath)) {
    const numericNormalizersSource = fs.readFileSync(numericNormalizersPath, "utf8");
    const numericNormalizersName =
      path.relative(__dirname, numericNormalizersPath) ||
      "static/js/numericNormalizers.js";
    vm.runInContext(numericNormalizersSource, sandbox, { filename: numericNormalizersName });
  }
  vm.runInContext(source, sandbox, { filename: "static/app.js" });
  return sandbox;
}

function main() {
  const input = fs.readFileSync(0, "utf8");
  const fields = JSON.parse(input);
  const sandbox = loadAppSandbox();
  const { prefillValue, validateValueAgainstSpec, coerceBySpec, expandFlat } =
    sandbox;

  const flatStrings = {};
  const flatTyped = {};
  const fieldLookup = new Map();
  for (const field of fields) {
    const value = prefillValue(field);
    let stringValue;
    if (value === undefined || value === null) {
      stringValue = "";
    } else if (typeof value === "object") {
      try {
        stringValue = JSON.stringify(value);
      } catch (err) {
        stringValue = "";
      }
    } else {
      stringValue = String(value);
    }
    if (stringValue === "null") {
      let typeLabel = field?.type;
      if (Array.isArray(typeLabel)) {
        typeLabel =
          typeLabel.find((t) => t && String(t).toLowerCase() !== "null") ??
          typeLabel[0];
      }
      typeLabel = typeLabel ? String(typeLabel).toLowerCase() : "";
      if (typeLabel === "list") typeLabel = "array";
      if (typeLabel === "dictionary" || typeLabel === "dict") typeLabel = "map";
      const allowsNull = field?.nullable === true || typeLabel === "null";
      const enumValues = Array.isArray(field?.enum) ? field.enum : null;
      const literalNullStringOnly = Array.isArray(enumValues)
        ? enumValues.some((entry) => entry === "null") &&
          !enumValues.some((entry) => entry === null)
        : false;
      const avroNullDefault = field?.avroNullDefault === true;
      if (allowsNull && !literalNullStringOnly && !avroNullDefault) {
        stringValue = "";
      }
    }
    const validation = validateValueAgainstSpec(stringValue, field);
    if (!validation || validation.ok !== true) {
      throw new Error(
        `Prefill failed validation for ${field.path}: ${validation?.msg}`,
      );
    }
    const key = field.path || field.name;
    fieldLookup.set(key, field);
    flatStrings[key] = stringValue;
    if (typeof coerceBySpec === "function") {
      const coerced = coerceBySpec(stringValue, field);
      const fieldType = field?.type ? String(field.type).toLowerCase() : "";
      if (fieldType === "object" || (value && typeof value === "object")) {
        flatTyped[key] = stringValue;
      } else {
        flatTyped[key] = coerced;
      }
    } else {
      flatTyped[key] = stringValue;
    }
  }

  const nested =
    typeof expandFlat === "function" ? expandFlat(flatTyped) : flatTyped;

  const flatKeys = Object.keys(flatStrings);
  const prefixes = new Set();
  for (const key of flatKeys) {
    const dot = key.indexOf(".");
    if (dot > 0) {
      prefixes.add(key.slice(0, dot));
    }
  }
  for (const prefix of prefixes) {
    if (flatStrings[prefix] !== undefined) {
      continue;
    }
    const spec = fieldLookup.get(prefix);
    if (!spec) {
      continue;
    }
    const specType = spec?.type ? String(spec.type).toLowerCase() : "";
    if (specType !== "object" && specType !== "map") {
      continue;
    }
    const segments = splitPrefillPath(prefix);
    let target = nested;
    for (let i = 0; i < segments.length; i += 1) {
      if (!target || typeof target !== "object") {
        target = null;
        break;
      }
      const segment = segments[i];
      if (i === segments.length - 1) {
        if (
          Object.prototype.hasOwnProperty.call(target, segment) &&
          target[segment] &&
          typeof target[segment] === "object"
        ) {
          try {
            target[segment] = JSON.stringify(target[segment]);
          } catch (err) {
            target[segment] = "";
          }
        }
      } else {
        target = target[segment];
      }
    }
  }

  process.stdout.write(
    JSON.stringify({
      flat: flatStrings,
      typed: flatTyped,
      nested,
    }),
  );
}

if (require.main === module) {
  try {
    main();
  } catch (err) {
    console.error(err);
    process.exit(1);
  }
}
