const { isDeepStrictEqual } = require('node:util');

const { loadAppSandbox } = require('./helpers/load_app_sandbox');

function toJsonSafe(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === 'bigint') {
    return value.toString();
  }
  if (Array.isArray(value)) {
    return value.map((entry) => toJsonSafe(entry));
  }
  if (typeof value === 'object') {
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
      flat[segments.join('.')] = null;
      return;
    }
    if (typeof node !== 'object') {
      flat[segments.join('.')] = node;
      return;
    }
    if (Array.isArray(node)) {
      if (segments.length > 0) {
        flat[segments.join('.')] = node;
      }
      node.forEach((child, index) => walk(child, segments.concat(String(index))));
      return;
    }
    const keys = Object.keys(node);
    if (keys.length === 0 && segments.length > 0) {
      flat[segments.join('.')] = {};
      return;
    }
    if (segments.length > 0) {
      flat[segments.join('.')] = node;
    }
    keys.forEach((key) => walk(node[key], segments.concat(String(key))));
  };

  walk(safe, prefix);
  return flat;
}

function buildPrefill(fields, sandbox, context = undefined) {
  const flatStrings = {};
  const flatTyped = {};
  const { prefillValue, validateValueAgainstSpec, coerceBySpec, expandFlat } = sandbox;

  fields.forEach((field) => {
    const sample = prefillValue(field, context);
    let stringValue;
    if (sample === undefined || sample === null) {
      stringValue = '';
    } else if (typeof sample === 'object') {
      try {
        stringValue = JSON.stringify(sample);
      } catch (err) {
        stringValue = '';
      }
    } else {
      stringValue = String(sample);
    }

    const validation = validateValueAgainstSpec(stringValue, field);
    if (!validation || validation.ok !== true) {
      throw new Error(`Prefill failed validation for ${field.path}: ${validation && validation.msg}`);
    }

    const key = field.path || field.name;
    flatStrings[key] = stringValue;
    if (typeof coerceBySpec === 'function') {
      try {
        const coerced = coerceBySpec(stringValue, field);
        const fieldType = (field && field.type ? String(field.type).toLowerCase() : '');
        if (fieldType === 'object' || (sample && typeof sample === 'object')) {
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

  const nested = (typeof expandFlat === 'function')
    ? expandFlat(flatTyped)
    : flatTyped;

  return { flatStrings, nested };
}

function main() {
  const payloadText = require('node:fs').readFileSync(0, 'utf8');
  const payload = payloadText ? JSON.parse(payloadText) : {};

  const sandbox = loadAppSandbox();

  let currentSeedBase = (() => {
    const provided = payload && Object.prototype.hasOwnProperty.call(payload, 'seedBase')
      ? Number(payload.seedBase)
      : undefined;
    if (Number.isFinite(provided)) {
      return provided >>> 0;
    }
    return 0;
  })();

  if (payload.reason === 'regenerate') {
    currentSeedBase = (currentSeedBase + 1) >>> 0;
  }

  if (sandbox && typeof sandbox.initializePrefillModule === 'function') {
    sandbox.initializePrefillModule({
      getSeedBase: () => currentSeedBase >>> 0,
      setSeedBase: (value) => {
        if (Number.isFinite(value)) {
          currentSeedBase = Number(value) >>> 0;
        }
      },
    });
  }

  const fields = Array.isArray(payload.fields) ? payload.fields : [];
  const avoidValue = payload.avoidInstance ? toJsonSafe(payload.avoidInstance) : null;
  let nested;
  let flat;

  if (payload.populated) {
    nested = toJsonSafe(payload.populated);
    flat = flattenObject(nested);
  } else {
    const baseContext = payload.reason === 'regenerate'
      ? { skipSchemaDefaults: true, preferRandomNumericDefaults: true }
      : undefined;

    const generate = () => {
      const context = baseContext ? { ...baseContext } : undefined;
      const { nested: generated } = buildPrefill(fields, sandbox, context);
      return {
        nested: toJsonSafe(generated),
        flat: flattenObject(generated),
      };
    };

    let attempt = 0;
    const maxAttempts = 32;
    let generation = generate();
    const avoidFlat = avoidValue ? flattenObject(avoidValue) : null;

    const hasCollision = () => {
      if (!avoidFlat) {
        return false;
      }
      return Object.entries(avoidFlat).some(([key, value]) => (
        Object.prototype.hasOwnProperty.call(generation.flat, key)
          && isDeepStrictEqual(generation.flat[key], value)
      ));
    };

    while (payload.reason === 'regenerate' && hasCollision() && attempt < maxAttempts) {
      currentSeedBase = (currentSeedBase + 1) >>> 0;
      attempt += 1;
      generation = generate();
    }

    nested = generation.nested;
    flat = generation.flat;
  }

  const serialized = typeof sandbox.serializeExportPayload === 'function'
    ? sandbox.serializeExportPayload(nested)
    : JSON.stringify(nested);

  let instance = nested;
  if (typeof serialized === 'string') {
    try {
      const parsed = JSON.parse(serialized);
      if (parsed && typeof parsed === 'object') {
        instance = parsed;
      }
    } catch (err) {
      instance = nested;
    }
  }

  const output = {
    instance,
    serialized: serialized || null,
    flat,
    seedBase: currentSeedBase >>> 0,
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
