const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");

const { loadAppSandbox } = require("./helpers/app_sandbox");

test("handleLoadResponse applies inferred populated values", async () => {
  const sandbox = loadAppSandbox();

  sandbox.renderMergedFormTree = () => {
    sandbox.__renderCalled = true;
  };
  sandbox.refreshRecordSummarySnapshots = () => {};
  sandbox.refreshAppPropertiesBindings = () => {};
  sandbox.refreshKafkaPreview = () => {};

  let populatedArg = null;
  sandbox.populateFieldsFromProvided = (values) => {
    populatedArg = values;
    return { total: 2, applied: 2, missing: [] };
  };

  const payload = {
    kind: "json",
    ast: {},
    flattened_schema: {
      type: "object",
      properties: {
        name: { type: "string" },
        details: {
          type: "object",
          properties: {
            city: { type: "string" },
          },
        },
      },
    },
    fields: [
      { name: "name", path: "name", type: "string" },
      { name: "details.city", path: "details.city", type: "string" },
    ],
    metadata: {},
    populated: {
      name: "Ada",
      details: { city: "Paris" },
    },
  };

  const response = {
    ok: true,
    async json() {
      return payload;
    },
  };

  const result = await sandbox.handleLoadResponse(response);

  assert.equal(result.ok, true);
  const currentKind = vm.runInContext("CURRENT.kind", sandbox);
  const currentSchema = JSON.parse(
    vm.runInContext("JSON.stringify(CURRENT.flattened_schema)", sandbox),
  );
  const currentFields = vm.runInContext("CURRENT.fields", sandbox);
  assert.equal(currentKind, "json");
  assert.deepEqual(currentSchema, payload.flattened_schema);
  assert.ok(Array.isArray(currentFields));
  assert.equal(
    sandbox.__renderCalled,
    true,
    "renderMergedFormTree should be called",
  );
  assert.ok(
    populatedArg,
    "populateFieldsFromProvided should be called with values",
  );
  assert.deepEqual(populatedArg.nested, payload.populated);
  assert.equal(populatedArg.flat.name, "Ada");
  assert.equal(populatedArg.flat["details.city"], "Paris");
});
