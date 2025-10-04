// ---------- Regenerate ----------
if (btnRegenerate) {
  btnRegenerate.addEventListener("click", () => {
    if (!CURRENT.flattened_schema) {
      setStatus("Load a schema first.", "err");
      return;
    }

    CURRENT.seedBase = (CURRENT.seedBase + 1) >>> 0;
    renderMergedFormTree({ reason: "regenerate" });

    if (usesKafkaWorkflow) {
      refreshKafkaPreview();
    }

    setStatus("Values regenerated.", "ok");
  });
}

