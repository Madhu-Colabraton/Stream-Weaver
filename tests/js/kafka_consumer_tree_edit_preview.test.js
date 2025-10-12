const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");

const { loadAppSandbox } = require("./helpers/app_sandbox");

function attachTreeQuery(treePane) {
  treePane.querySelectorAll = function querySelectorAll(selector) {
    if (selector !== "[data-path]") {
      return [];
    }
    const results = [];
    const traverse = (node) => {
      if (!node || !node.children) {
        return;
      }
      for (const child of node.children) {
        if (child?.dataset && "path" in child.dataset) {
          results.push(child);
        }
        traverse(child);
      }
    };
    traverse(this);
    return results;
  };
}

test("editing consumer tree values flags local status and refreshes preview", () => {
  const sandbox = loadAppSandbox({
    dataset: { app: "kafka-consumer" },
    initialElements: {
      kafkaMessagePreview: { textContent: "", dataset: {}, classList: [] },
      kafkaPreviewTooltip: { textContent: "", classList: [] },
      kafkaMessageIdLabel: {
        textContent: "",
        attributes: { "aria-hidden": "true" },
      },
      kafkaPreviewToggle: { classList: [] },
      kafkaPreviewSection: { classList: [] },
    },
  });

  const { document } = sandbox;
  const treePane = document.getElementById("treePane");
  attachTreeQuery(treePane);

  const consumerState = vm.runInContext("consumerState", sandbox);
  consumerState.renderedMessageActive = true;
  consumerState.renderedPreviewText = "{}";
  consumerState.renderedPreviewTip = "{}";
  consumerState.renderedMessageValue = {};

  vm.runInContext('CURRENT.kind = "json";', sandbox);
  vm.runInContext(
    'CURRENT.metadata = { subject: "demo-subject", session: "abc123" };',
    sandbox,
  );
  sandbox.__TEST_FIELDS__ = [
    { name: "message", path: "message", type: "string" },
  ];
  vm.runInContext("CURRENT.fields = __TEST_FIELDS__;", sandbox);
  vm.runInContext('CURRENT.flattened_schema = { type: "object" };', sandbox);
  vm.runInContext("CURRENT.ast = {};", sandbox);
  vm.runInContext("CURRENT.dummy_envelope = null;", sandbox);
  vm.runInContext("CURRENT.seedBase = 0;", sandbox);
  delete sandbox.__TEST_FIELDS__;

  sandbox.renderMergedFormTree();

  const controls = treePane.querySelectorAll("[data-path]");
  assert.equal(controls.length > 0, true, "tree should expose a control");
  const [input] = controls;

  input.value = "updated";
  input.dispatchEvent("input");

  const statusMsg = document.getElementById("statusMsg");
  const preview = document.getElementById("kafkaMessagePreview");

  assert.equal(statusMsg.textContent, "Message content altered locally");
  assert.equal(statusMsg.classList.contains("info"), true);
  assert.equal(statusMsg.classList.contains("err"), false);
  assert.equal(preview.textContent, '{"message":"updated"}');

  const updatedValue = vm.runInContext(
    "consumerState.renderedMessageValue",
    sandbox,
  );
  assert.equal(
    updatedValue && updatedValue.message,
    "updated",
    "rendered message value should match edited content",
  );
});
