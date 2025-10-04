// ---------- Enable Load only if file OR URL present ----------
function toggleLoadEnabled() {
  if (!btnLoad) return;
  const hasFile = !!(fileInput && fileInput.files && fileInput.files.length > 0);
  const hasURL  = schemaUrl ? schemaUrl.value.trim().length > 0 : false;
  btnLoad.disabled = !(hasFile || hasURL);
}
function handleSchemaSourceInput() {
  toggleLoadEnabled();
  showReadyStatus();
}

if (fileInput) {
  fileInput.addEventListener("change", handleSchemaSourceInput);
}
if (schemaUrl) {
  schemaUrl.addEventListener("input", handleSchemaSourceInput);
}

