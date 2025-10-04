// ---------- Primary action ----------
if (primaryActionButton && usesLegacyExport) {
  primaryActionButton.addEventListener("click", async () => {
    if (!CURRENT.kind) { setStatus("Load a schema first.", "err"); return; }

    // Block action if any field invalid (safety; blur handlers already enforce)
    const inputs = queryAllTreePane("[data-path]");
    const specByPath = {};
    (CURRENT.fields || []).forEach(f => { specByPath[f.path || f.name] = f; });

    for (const el of inputs) {
      const path = el?.dataset?.path;
      if (path && hasNullAncestor(path)) {
        continue;
      }
      const { ok, msg } = validateValueAgainstSpec(el.value, specByPath[path]);
      if (!ok) {
        setStatus(msg, "err");
        el.classList.add("invalid");
        el.focus(); el.select && el.select();
        return;
      }
    }

    let instance;
    try {
      instance = buildInstanceFromForm();
    } catch (err) {
      if (err?.coercionErrors?.length) {
        const first = err.coercionErrors[0];
        setStatus(first.message, "err");
        const target = queryAllTreePane("[data-path]").find((el) => el.dataset.path === first.path);
        if (target) {
          target.classList.add("invalid");
          setTimeout(() => { target.focus(); target.select && target.select(); }, 0);
        }
        return;
      }
      console.error("Failed to build instance:", err);
      setStatus("Failed to prepare payload.", "err");
      return;
    }

    console.log("Export payload ->", { kind: CURRENT.kind, schema: CURRENT.flattened_schema, instance });

    try {
      const exportUrl = API_ENDPOINTS.export;
      const res = await fetch(exportUrl, {
        method: "POST",
        headers: {"Content-Type":"application/json"},
        body: JSON.stringify({
          kind: CURRENT.kind,
          flattened_schema: CURRENT.flattened_schema,
          instance
        })
      });

      if (!res.ok) {
        const data = await res.json().catch(() => ({}));
        setStatus(data.error || `Export failed (${res.status})`, "err");
        console.error("Export failed:", res.status, data);
        return;
      }

      const ctype = (res.headers.get("Content-Type") || "").toLowerCase();
      const blob = await res.blob();

      let filename;
      if (ctype.includes("application/zip")) {
        filename = "export_debug.zip";
        const errHdr = res.headers.get("X-Validation-Error");
        setStatus(errHdr
          ? `Validation failed — ${errHdr}. Downloaded debug ZIP (see error.txt).`
          : `Validation failed. Downloaded debug ZIP (see error.txt).`, "err");
      } else if (ctype.includes("application/avro")) {
        filename = "export.avro";
        setStatus("Avro export complete.", "ok");
      } else {
        filename = "export.json";
        setStatus("JSON export complete.", "ok");
      }

      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = filename;
      a.click();
      URL.revokeObjectURL(url);

    } catch (err) {
      const exportUrl = API_ENDPOINTS.export;
      setStatus(`Network error calling ${exportUrl}`, "err");
      console.error(`Network error calling ${exportUrl}:`, err);
    }
  });
}

