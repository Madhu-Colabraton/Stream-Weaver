const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const PROJECT_ROOT = path.resolve(__dirname, '..', '..');
const APP_SOURCE = fs.readFileSync(path.join(PROJECT_ROOT, 'static', 'app.js'), 'utf8');
const BlobCtor = typeof Blob === 'undefined' ? class MockBlob {
  constructor(parts, options) {
    this.parts = parts;
    this.type = options?.type || '';
  }
} : Blob;

class StubElement {
  constructor(tag = 'div') {
    this.tagName = tag.toUpperCase();
    this.children = [];
    this.dataset = {};
    this.attributes = {};
    this.className = '';
    this.value = '';
    this.type = '';
    this.name = '';
    this.checked = false;
    this.disabled = false;
    this.files = [];
    this.style = {};
    this.textContent = '';
    this.eventListeners = {};
    this.classList = {
      add: () => {},
      remove: () => {},
      toggle: () => {},
    };
    let inner = '';
    Object.defineProperty(this, 'innerHTML', {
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

  setAttribute(name, value) {
    this.attributes[name] = value;
    if (name === 'aria-label') this.ariaLabel = value;
    if (name === 'for') this.htmlFor = value;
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
    if (selector !== '[data-path]') {
      return results;
    }
    const traverse = (node) => {
      for (const child of node.children) {
        if (child.dataset && Object.prototype.hasOwnProperty.call(child.dataset, 'path')) {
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
  const documentStub = {
    createElement(tag) {
      return new StubElement(tag);
    },
    getElementById(id) {
      if (cache[id]) return cache[id];
      let tag = 'div';
      if (id === 'fileInput' || id === 'schemaUrl') tag = 'input';
      else if (id === 'btnLoad' || id === 'btnRegenerate' || id === 'btnSend' || id === 'btnExport') tag = 'button';
      cache[id] = new StubElement(tag);
      return cache[id];
    },
    querySelectorAll() {
      return [];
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
  if (typeof sandbox.URL.createObjectURL !== 'function') {
    sandbox.URL.createObjectURL = () => 'blob:mock';
    sandbox.URL.revokeObjectURL = () => {};
  }

  vm.createContext(sandbox);
  vm.runInContext(APP_SOURCE, sandbox, { filename: 'static/app.js' });

  return { sandbox, elements: cache };
}

function renderWithFields(fields) {
  const { sandbox, elements } = loadAppSandbox();
  sandbox.__TEST_FIELDS__ = fields.map((f) => ({ ...f }));
  vm.runInContext('CURRENT.fields = __TEST_FIELDS__;', sandbox);
  vm.runInContext('CURRENT.kind = "test";', sandbox);
  vm.runInContext('CURRENT.flattened_schema = CURRENT.flattened_schema || {};', sandbox);
  vm.runInContext('CURRENT.seedBase = 0;', sandbox);
  delete sandbox.__TEST_FIELDS__;
  sandbox.renderMergedFormTree();
  const treePane = elements.treePane;
  const controlsForPath = (path) => {
    const nodes = treePane ? treePane.querySelectorAll('[data-path]') : [];
    return nodes.filter((el) => el.dataset.path === path);
  };
  return { sandbox, treePane, controlsForPath };
}

test('boolean fields render a select input with true/false options', () => {
  const { treePane, controlsForPath } = renderWithFields([
    { name: 'flag', path: 'flag', type: 'boolean' },
  ]);

  assert.ok(treePane, 'treePane should exist');
  const controls = controlsForPath('flag');
  assert.equal(controls.length, 1, 'boolean field should render a single control');
  const [control] = controls;
  assert.equal(control.tagName, 'SELECT');
  assert.equal(control.dataset.path, 'flag');

  const options = control.children.filter((child) => child.tagName === 'OPTION');
  assert.equal(options.length, 2, 'boolean field should expose two options');
  const values = options.map((el) => el.value).sort();
  assert.deepEqual(values, ['false', 'true']);
});

test('nullable boolean fields expose a null option', () => {
  const { controlsForPath } = renderWithFields([
    { name: 'maybe', path: 'maybe', type: 'boolean', nullable: true },
  ]);

  const controls = controlsForPath('maybe');
  assert.equal(controls.length, 1, 'nullable boolean should render a single control');
  const [control] = controls;
  assert.equal(control.tagName, 'SELECT');
  const options = control.children.filter((child) => child.tagName === 'OPTION');
  assert.equal(options.length, 3, 'nullable boolean should expose three options');
  const values = options.map((el) => el.value).sort();
  assert.deepEqual(values, ['false', 'null', 'true']);
});

test('buildInstanceFromForm uses the selected boolean value', () => {
  const { sandbox, controlsForPath } = renderWithFields([
    { name: 'flag', path: 'flag', type: 'boolean', nullable: true },
  ]);

  const controls = controlsForPath('flag');
  const [control] = controls;
  const selectValue = (value) => {
    control.value = value;
  };

  selectValue('false');
  let instance = sandbox.buildInstanceFromForm();
  assert.equal(instance.flag, false);

  selectValue('null');
  instance = sandbox.buildInstanceFromForm();
  assert.equal(instance.flag, null);

  selectValue('true');
  instance = sandbox.buildInstanceFromForm();
  assert.equal(instance.flag, true);
});
