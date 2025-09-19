const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

class StubElement {
  constructor(tag = 'div') {
    this.tagName = tag.toUpperCase();
    this.children = [];
    this.dataset = {};
    this.value = '';
    this.disabled = false;
    this.textContent = '';
    this.className = '';
    this.files = [];
    this.eventListeners = {};
  }

  addEventListener(type, handler) {
    if (!this.eventListeners[type]) this.eventListeners[type] = [];
    this.eventListeners[type].push(handler);
  }

  removeEventListener(type, handler) {
    if (!this.eventListeners[type]) return;
    this.eventListeners[type] = this.eventListeners[type].filter((fn) => fn !== handler);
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
    if (selector !== '[data-path]') return [];
    const results = [];
    const walk = (node) => {
      if (!node) return;
      if (node.dataset && Object.prototype.hasOwnProperty.call(node.dataset, 'path')) {
        results.push(node);
      }
      (node.children || []).forEach(walk);
    };
    walk(this);
    return results;
  }

  setAttribute(name, value) {
    if (name === 'data-path') {
      this.dataset.path = value;
    }
  }

  focus() {}
  select() {}
}

function createDocumentStub() {
  const cache = {};
  const ids = new Map([
    ['fileInput', 'input'],
    ['schemaUrl', 'input'],
    ['btnLoad', 'button'],
    ['btnRegenerate', 'button'],
    ['btnExport', 'button'],
    ['statusMsg', 'div'],
    ['treePane', 'div'],
  ]);

  return {
    getElementById(id) {
      if (!cache[id]) {
        const tag = ids.get(id) || 'div';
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
  };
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
    Blob: typeof Blob === 'undefined' ? class MockBlob {} : Blob,
    Buffer,
  };
  sandbox.window = sandbox;
  if (typeof sandbox.URL.createObjectURL !== 'function') {
    sandbox.URL.createObjectURL = () => 'blob:mock';
    sandbox.URL.revokeObjectURL = () => {};
  }

  const source = fs.readFileSync(path.join(__dirname, '..', '..', 'static', 'app.js'), 'utf8');
  vm.createContext(sandbox);
  vm.runInContext(source, sandbox, { filename: 'static/app.js' });
  return sandbox;
}

function main() {
  const input = fs.readFileSync(0, 'utf8');
  const fields = JSON.parse(input);
  const sandbox = loadAppSandbox();
  const {
    prefillValue,
    validateValueAgainstSpec,
    coerceBySpec,
    expandFlat,
  } = sandbox;

  const flatStrings = {};
  const flatTyped = {};
  for (const field of fields) {
    const value = prefillValue(field);
    const stringValue = value === undefined || value === null ? '' : String(value);
    const validation = validateValueAgainstSpec(stringValue, field);
    if (!validation || validation.ok !== true) {
      throw new Error(`Prefill failed validation for ${field.path}: ${validation && validation.msg}`);
    }
    const key = field.path || field.name;
    flatStrings[key] = stringValue;
    if (typeof coerceBySpec === 'function') {
      flatTyped[key] = coerceBySpec(stringValue, field);
    } else {
      flatTyped[key] = stringValue;
    }
  }

  const nested = (typeof expandFlat === 'function')
    ? expandFlat(flatTyped)
    : flatTyped;

  process.stdout.write(JSON.stringify({
    flat: flatStrings,
    typed: flatTyped,
    nested,
  }));
}

if (require.main === module) {
  try {
    main();
  } catch (err) {
    console.error(err);
    process.exit(1);
  }
}
