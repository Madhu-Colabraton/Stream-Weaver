const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");

const { loadAppSandbox } = require("./helpers/app_sandbox");

function stubCommonSandbox(sandbox) {
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.refreshKafkaPreview = () => {};
  sandbox.setStatus = () => {};
  sandbox.showReadyStatus = () => {};
  sandbox.enforceFormValidity = () => ({ ok: true });
}

function createPureSchemaResponse({ kind = "json" } = {}) {
  return {
    ok: true,
    async json() {
      return {
        kind,
        ast: { type: "record" },
        flattened_schema: {
          type: "object",
          properties: {
            name: { type: "string" },
            id: { type: "integer" },
          },
        },
        fields: [
          { name: "name", path: "name", type: "string" },
          { name: "id", path: "id", type: "int" },
        ],
        metadata: { name: "Example" },
      };
    },
  };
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

function restoreRenderCapture(sandbox) {
  vm.runInContext(
    "if (typeof __restoreRenderMergedFormTree === 'function') { __restoreRenderMergedFormTree(); }",
    sandbox,
  );
}

function readRenderCalls(sandbox) {
  return vm.runInContext(
    "Array.isArray(__testRenderCalls) ? __testRenderCalls.slice() : []",
    sandbox,
  );
}

test("handleLoadResponse auto-prefills pure schema across app flavors", async (t) => {
  const variants = [
    { app: "schema-studio", label: "Schema Studio" },
    { app: "kafka-producer", label: "Kafka Producer" },
    { app: "registry-viewer", label: "Registry Viewer" },
  ];

  for (const variant of variants) {
    await t.test(`${variant.label} loads and regenerates`, async () => {
      const sandbox = loadAppSandbox({ dataset: { app: variant.app } });
      stubCommonSandbox(sandbox);
      installRenderCapture(sandbox, { includeFieldPaths: true });

      const response = createPureSchemaResponse();
      const result = await sandbox.handleLoadResponse(response);

      assert.equal(result.ok, true, "load response should succeed");
      const renderCalls = readRenderCalls(sandbox);
      assert.equal(renderCalls.length, 1, "initial render should run once");
      assert.equal(
        renderCalls[0].options,
        undefined,
        "pure schema should allow auto-prefill with no render options",
      );
      assert.deepStrictEqual(
        renderCalls[0].fieldPaths,
        ["name", "id"],
        "initial render should cover every field",
      );

      const regenResult = await sandbox.regenerateFormValues();
      assert.equal(regenResult.ok, true, "regenerate should succeed");
      const renderCallsAfterRegen = readRenderCalls(sandbox);
      assert.equal(renderCallsAfterRegen.length, 2, "regenerate should trigger a render");
      assert.equal(
        renderCallsAfterRegen[1].options && renderCallsAfterRegen[1].options.reason,
        "regenerate",
        "regenerate should only request a regenerate render",
      );
      assert.equal(
        Object.keys(renderCallsAfterRegen[1].options || {}).length,
        1,
        "regenerate render should not include extra render flags",
      );
      assert.deepStrictEqual(
        renderCallsAfterRegen[1].fieldPaths,
        ["name", "id"],
        "regenerate render should refresh every field",
      );
      const regenerateHits = vm.runInContext("CURRENT.regenerateHits", sandbox);
      assert.equal(regenerateHits, 1, "regenerate should increment hit counter");

      restoreRenderCapture(sandbox);
    });
  }
});

test("schema studio applies provided values without synthetic prefill", async () => {
  const sandbox = loadAppSandbox({ dataset: { app: "schema-studio" } });
  stubCommonSandbox(sandbox);
  installRenderCapture(sandbox);

  let populatedValues = null;
  sandbox.populateFieldsFromProvided = (values) => {
    populatedValues = values ? JSON.parse(JSON.stringify(values)) : values;
    return { total: 2, applied: 2, missing: [] };
  };

  const response = {
    ok: true,
    async json() {
      return {
        kind: "json",
        ast: { type: "record" },
        flattened_schema: {
          type: "object",
          properties: {
            user: {
              type: "object",
              properties: {
                id: { type: "integer" },
                name: { type: "string" },
              },
            },
          },
        },
        fields: [
          { name: "user.id", path: "user.id", type: "int" },
          { name: "user.name", path: "user.name", type: "string" },
        ],
        metadata: { name: "Account" },
        populated: {
          user: { id: 7, name: "Ada" },
        },
      };
    },
  };

  const result = await sandbox.handleLoadResponse(response);
  assert.equal(result.ok, true, "load response should succeed");
  const renderCalls = readRenderCalls(sandbox);
  assert.equal(renderCalls.length, 1, "schema+data should render once");
  assert.equal(
    renderCalls[0] && renderCalls[0].disablePrefill,
    true,
    "schema+data should disable auto-prefill while data is applied",
  );
  assert.equal(
    renderCalls[0] && renderCalls[0].skipPrefill,
    true,
    "schema+data should skip prefill when provided values exist",
  );
  assert.equal(
    renderCalls[0] && renderCalls[0].prefillMode,
    "skip",
    "schema+data should force skip prefill mode",
  );
  assert.ok(populatedValues, "provided values should be applied to the form");
  assert.deepEqual(
    populatedValues.nested,
    { user: { id: 7, name: "Ada" } },
    "nested populated values should match response payload",
  );
  assert.equal(populatedValues.flat["user.id"], 7);
  assert.equal(populatedValues.flat["user.name"], "Ada");

  restoreRenderCapture(sandbox);
});
