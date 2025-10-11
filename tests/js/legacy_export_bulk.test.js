const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");

const { loadAppSandbox } = require("./helpers/app_sandbox");

test("legacy export regenerates additional instances for bulk downloads", async () => {
  const sandbox = loadAppSandbox({
    dataset: { app: "schema-studio" },
    initialElements: {
      bulkActionCount: { value: "3" },
      btnExport: { classList: [] },
      btnRegenerate: { classList: [] },
    },
  });

  const { document } = sandbox;
  const btnExport = document.getElementById("btnExport");
  const bulkInput = document.getElementById("bulkActionCount");

  sandbox.enforceFormValidity = () => ({ ok: true });
  sandbox.queryAllTreePane = () => [];
  sandbox.validateValueAgainstSpec = () => ({ ok: true });
  sandbox.prefillComputeDynamicSeedBase = () => 123;
  sandbox.renderMergedFormTree = () => {};
  const statusUpdates = [];
  sandbox.setStatus = (message) => {
    statusUpdates.push(message);
  };
  sandbox.syncBulkActionCountInputDisplay = () => Number(bulkInput.value) || 0;

  const buildCalls = [];
  const records = [
    { id: 1, value: "first" },
    { id: 2, value: "second" },
    { id: 3, value: "third" },
  ];
  sandbox.buildInstanceFromForm = () => {
    const next = records[buildCalls.length];
    buildCalls.push(next);
    if (!next) {
      throw new Error("No more instances");
    }
    return JSON.parse(JSON.stringify(next));
  };

  vm.runInContext("CURRENT.kind = 'json';", sandbox);
  vm.runInContext("CURRENT.flattened_schema = {\"type\":\"object\"};", sandbox);
  vm.runInContext("CURRENT.dummy_envelope = null;", sandbox);
  vm.runInContext("CURRENT.fields = [];", sandbox);
  vm.runInContext(
    "CURRENT.metadata = { name: 'Customer Export Schema', subject: 'customers-value' };",
    sandbox,
  );

  const requests = [];
  const disabledDuringFetch = [];
  sandbox.fetch = async (url, options) => {
    disabledDuringFetch.push(btnExport.disabled);
    requests.push({ url, options });
    return {
      ok: true,
      headers: { get: () => "application/json" },
      blob: async () => new sandbox.Blob(["{}"], { type: "application/json" }),
    };
  };

  const [clickHandler] = btnExport.getListeners("click");
  await clickHandler();

  assert.equal(bulkInput.value, "1");
  assert.deepEqual(disabledDuringFetch, [true]);
  assert.equal(btnExport.disabled, false);
  assert.equal(requests.length, 1);
  assert.equal(
    statusUpdates.at(-1),
    "Customer Export Schema JSON exported with 3 generated record(s)",
  );

  const requestBody = requests[0].options.body;
  const payload = JSON.parse(requestBody);
  assert.equal(payload.bulk_count, 3);
  assert.equal(Array.isArray(payload.instances), true);
  assert.equal(payload.instances.length, 3);
  const plainInstances = payload.instances.map((record) =>
    JSON.parse(JSON.stringify(record)),
  );
  assert.deepEqual(plainInstances, records);
  assert.deepEqual(payload.instance, records[0]);
  assert.equal(buildCalls.length, 3);
});

test("legacy export success message uses metadata for single record downloads", async () => {
  const sandbox = loadAppSandbox({
    dataset: { app: "schema-studio" },
    initialElements: {
      bulkActionCount: { value: "1" },
      btnExport: { classList: [] },
      btnRegenerate: { classList: [] },
    },
  });

  const { document } = sandbox;
  const btnExport = document.getElementById("btnExport");
  const bulkInput = document.getElementById("bulkActionCount");

  sandbox.enforceFormValidity = () => ({ ok: true });
  sandbox.queryAllTreePane = () => [];
  sandbox.validateValueAgainstSpec = () => ({ ok: true });
  sandbox.prefillComputeDynamicSeedBase = () => 456;
  sandbox.renderMergedFormTree = () => {};
  const statusUpdates = [];
  sandbox.setStatus = (message) => {
    statusUpdates.push(message);
  };
  sandbox.syncBulkActionCountInputDisplay = () => Number(bulkInput.value) || 0;

  sandbox.buildInstanceFromForm = () => ({ id: "only" });

  vm.runInContext("CURRENT.kind = 'avro';", sandbox);
  vm.runInContext("CURRENT.flattened_schema = {\"type\":\"record\"};", sandbox);
  vm.runInContext("CURRENT.dummy_envelope = null;", sandbox);
  vm.runInContext("CURRENT.fields = [];", sandbox);
  vm.runInContext(
    "CURRENT.metadata = { subject: 'customers-value' };",
    sandbox,
  );

  sandbox.fetch = async () => ({
    ok: true,
    headers: { get: () => "application/avro" },
    blob: async () => new sandbox.Blob(["{}"], { type: "application/avro" }),
  });

  const [clickHandler] = btnExport.getListeners("click");
  await clickHandler();

  assert.equal(btnExport.disabled, false);
  assert.equal(bulkInput.value, "1");
  assert.equal(statusUpdates.at(-1), "customers-value AVRO exported with 1 generated record(s)");
});
