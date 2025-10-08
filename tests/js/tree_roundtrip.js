const {
  loadAppSandbox,
  resetSandboxSeed,
} = require("./helpers/load_app_sandbox");

function toJsonSafe(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (Array.isArray(value)) {
    return value.map((entry) => toJsonSafe(entry));
  }
  if (typeof value === "object") {
    if (value instanceof Uint8Array || Buffer.isBuffer(value)) {
      return Array.from(value.values());
    }
    const out = {};
    for (const [key, entry] of Object.entries(value)) {
      out[key] = toJsonSafe(entry);
    }
    return out;
  }
  return value;
}

function flattenObject(value, prefix = []) {
  const flat = {};
  const safe = toJsonSafe(value);

  const walk = (node, segments) => {
    if (node === null || node === undefined) {
      flat[segments.join(".")] = null;
      return;
    }
    if (typeof node !== "object") {
      flat[segments.join(".")] = node;
      return;
    }
    if (Array.isArray(node)) {
      if (segments.length > 0) {
        flat[segments.join(".")] = node;
      }
      node.forEach((child, index) =>
        walk(child, segments.concat(String(index))),
      );
      return;
    }
    const keys = Object.keys(node);
    if (keys.length === 0 && segments.length > 0) {
      flat[segments.join(".")] = {};
      return;
    }
    if (segments.length > 0) {
      flat[segments.join(".")] = node;
    }
    keys.forEach((key) => walk(node[key], segments.concat(String(key))));
  };

  walk(safe, prefix);
  return flat;
}

function buildPrefill(fields, sandbox, context = undefined) {
  const flatStrings = {};
  const flatTyped = {};
  const { prefillValue, validateValueAgainstSpec, coerceBySpec, expandFlat } =
    sandbox;

  fields.forEach((field) => {
    const sample = prefillValue(field, context);
    let stringValue;
    if (sample === undefined || sample === null) {
      stringValue = "";
    } else if (typeof sample === "object") {
      try {
        stringValue = JSON.stringify(sample);
      } catch (err) {
        stringValue = "";
      }
    } else {
      stringValue = String(sample);
    }

    const validation = validateValueAgainstSpec(stringValue, field);
    if (!validation || validation.ok !== true) {
      throw new Error(
        `Prefill failed validation for ${field.path}: ${validation && validation.msg}`,
      );
    }

    const key = field.path || field.name;
    flatStrings[key] = stringValue;
    if (typeof coerceBySpec === "function") {
      try {
        const coerced = coerceBySpec(stringValue, field);
        const fieldType =
          field && field.type ? String(field.type).toLowerCase() : "";
        if (fieldType === "object" || (sample && typeof sample === "object")) {
          flatTyped[key] = stringValue;
        } else {
          flatTyped[key] = coerced;
        }
      } catch (err) {
        flatTyped[key] = stringValue;
      }
    } else {
      flatTyped[key] = stringValue;
    }
  });

  const nested =
    typeof expandFlat === "function" ? expandFlat(flatTyped) : flatTyped;

  return { flatStrings, nested };
}

function main() {
  const payloadText = require("node:fs").readFileSync(0, "utf8");
  const payload = payloadText ? JSON.parse(payloadText) : {};

  const sandbox = loadAppSandbox();
  const hasPopulatedData =
    payload &&
    typeof payload.populated === "object" &&
    payload.populated !== null;
  if (sandbox && sandbox.CURRENT && typeof payload.seedBase === "number") {
    sandbox.CURRENT.seedBase = payload.seedBase >>> 0;
  }
  if (sandbox && sandbox.CURRENT) {
    if (typeof payload.kind === "string") {
      sandbox.CURRENT.kind = payload.kind;
    }
    if (
      payload.flattened_schema &&
      typeof payload.flattened_schema === "object"
    ) {
      sandbox.CURRENT.flattened_schema = payload.flattened_schema;
    }
    if (Array.isArray(payload.fields)) {
      sandbox.CURRENT.fields = payload.fields;
    }
    if (payload.metadata && typeof payload.metadata === "object") {
      sandbox.CURRENT.metadata = { ...payload.metadata };
    }
    if (payload.ast && typeof payload.ast === "object") {
      sandbox.CURRENT.ast = payload.ast;
    }
  }
  if (payload.reason !== "regenerate") {
    if (!hasPopulatedData) {
      resetSandboxSeed(sandbox);
    }
  } else if (sandbox && sandbox.CURRENT) {
    const baseSeed =
      typeof sandbox.CURRENT.seedBase === "number"
        ? sandbox.CURRENT.seedBase >>> 0
        : 0;
    sandbox.CURRENT.seedBase = (baseSeed + 1) >>> 0;
  }

  const fields = Array.isArray(payload.fields) ? payload.fields : [];
  let nested;
  let flat;

  const avoidFlat =
    !hasPopulatedData && payload.avoidInstance
      ? flattenObject(payload.avoidInstance)
      : null;

  if (payload.populated) {
    nested = toJsonSafe(payload.populated);
    flat = flattenObject(nested);
  } else {
    const context =
      payload.reason === "regenerate"
        ? { skipSchemaDefaults: true, preferRandomNumericDefaults: true }
        : undefined;
    const maxAttempts = 5;
    let attempt = 0;
    let generated;
    let candidateSafe;
    let candidateFlat;
    do {
      const result = buildPrefill(fields, sandbox, context);
      generated = result.nested;
      candidateSafe = toJsonSafe(generated);
      candidateFlat = flattenObject(candidateSafe);
      if (!avoidFlat) {
        break;
      }
      const conflict = Object.keys(avoidFlat).some((key) => {
        if (!Object.prototype.hasOwnProperty.call(candidateFlat, key)) {
          return false;
        }
        const currentVal = candidateFlat[key];
        const avoidVal = avoidFlat[key];
        return JSON.stringify(currentVal) === JSON.stringify(avoidVal);
      });
      if (!conflict) {
        break;
      }
      attempt += 1;
      if (attempt >= maxAttempts) {
        break;
      }
      if (
        sandbox &&
        sandbox.CURRENT &&
        typeof sandbox.CURRENT.seedBase === "number"
      ) {
        sandbox.CURRENT.seedBase = (sandbox.CURRENT.seedBase + 1) >>> 0;
      }
    } while (attempt < maxAttempts);

    nested = candidateSafe;
    flat = candidateFlat;
  }

  const serialized =
    typeof sandbox.serializeExportPayload === "function"
      ? sandbox.serializeExportPayload(nested)
      : JSON.stringify(nested);

  let instance = nested;
  if (typeof serialized === "string") {
    try {
      const parsed = JSON.parse(serialized);
      if (parsed && typeof parsed === "object") {
        instance = parsed;
      }
    } catch (err) {
      console.error(
        "Failed to parse serialized instance. Falling back to pre-serialized version.",
        err,
      );
      instance = nested;
    }
  }

  const seedBase =
    sandbox.CURRENT && typeof sandbox.CURRENT.seedBase === "number"
      ? sandbox.CURRENT.seedBase >>> 0
      : 0;

  const output = {
    instance,
    serialized: serialized || null,
    flat,
    seedBase,
  };

  process.stdout.write(JSON.stringify(output));
}

if (require.main === module) {
  try {
    main();
  } catch (err) {
    console.error(err);
    process.exit(1);
  }
}
