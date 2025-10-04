// ---------- Per-field validation (on blur/change) ----------
function attachPerFieldValidation() {
  const inputs = queryAllTreePane("[data-path]");
  const specByPath = {};
  (CURRENT.fields || []).forEach(f => { specByPath[f.path || f.name] = f; });
  const controlsByPath = groupControlsByPath();

  const lastErrorByPath = new Map();

  const invalidControls = () => {
    return queryAllTreePane("[data-path].invalid");
  };

  const refreshStatus = (preferredPath) => {
    const invalid = invalidControls();
    if (lastErrorByPath.size > 0) {
      const priorityPaths = [];
      if (preferredPath && lastErrorByPath.has(preferredPath)) {
        priorityPaths.push(preferredPath);
      }
      for (const el of invalid) {
        const path = el?.dataset?.path;
        if (path && lastErrorByPath.has(path) && !priorityPaths.includes(path)) {
          priorityPaths.push(path);
        }
      }
      if (priorityPaths.length === 0) {
        priorityPaths.push(...lastErrorByPath.keys());
      }
      for (const path of priorityPaths) {
        const message = lastErrorByPath.get(path);
        if (message) {
          setStatus(message, "err");
          return;
        }
      }
      if (!statusMsg.classList.contains("err")) {
        setStatus("Please correct the highlighted fields.", "err");
      }
      return;
    }

    if (invalid.length === 0) {
      if (statusMsg.classList.contains("err")) {
        showReadyStatus();
      }
      return;
    }

    const fallback = invalid.find(el => el?.dataset?.path && lastErrorByPath.has(el.dataset.path));
    if (fallback) {
      const msg = lastErrorByPath.get(fallback.dataset.path);
      if (msg) {
        setStatus(msg, "err");
        return;
      }
    }

    if (!statusMsg.classList.contains("err")) {
      setStatus("Please correct the highlighted fields.", "err");
    }
  };

  const validateAndReport = (el) => {
    const path = el.dataset.path;
    const spec = specByPath[path];
    const controls = controlsByPath.get(path) || [el];
    if (hasNullAncestor(path)) {
      controls.forEach((ctrl) => {
        if (ctrl && ctrl.classList && typeof ctrl.classList.remove === "function") {
          ctrl.classList.remove("invalid");
        }
      });
      lastErrorByPath.delete(path);
      return true;
    }
    const value = valueFromControlGroup(controls);

    const validation = validateValueAgainstSpec(value, spec) || {};
    const ok = validation.ok === true;
    const message = validation.msg;
    controls.forEach(ctrl => {
      if (ctrl && ctrl.classList && typeof ctrl.classList.toggle === "function") {
        ctrl.classList.toggle("invalid", !ok);
      }
    });
    if (!ok) {
      const errorMessage = message || `“${spec?.name ?? path ?? "field"}” is invalid.`;
      lastErrorByPath.set(path, errorMessage);
      setStatus(errorMessage, "err");
      // bring focus back after a tick so status is visible
      setTimeout(() => { el.focus(); el.select && el.select(); }, 0);
    } else {
      lastErrorByPath.delete(path);
      refreshStatus();
      refreshRecordSnapshotsForPath(path, { controlsByPath });
      refreshKafkaPreview();
    }
    return ok;
  };

  inputs.forEach(el => {
    el.addEventListener("blur", () => validateAndReport(el));
    el.addEventListener("change", () => validateAndReport(el));
    el.addEventListener("input", () => { el.classList.remove("invalid"); }); // clear red while typing
    el.addEventListener("focus", () => {
      const path = el.dataset.path;
      if (lastErrorByPath.has(path)) {
        refreshStatus(path);
      }
    });
  });

  // Hook export button to block on any invalid fields
  if (primaryActionButton) {
    primaryActionButton.addEventListener("click", (e) => {
      const allInputs = queryAllTreePane("[data-path]");
      let allOk = true;
      for (const el of allInputs) {
        const ok = validateAndReport(el);
        if (!ok) { allOk = false; break; }
      }
      if (!allOk) {
        e.preventDefault();
        e.stopImmediatePropagation();
      }
    }, { capture: true });
  }
}

function parseIntegerLiteral(value) {
  if (typeof value !== "string") {
    return null;
  }
  const literal = value.trim();
  if (!literal) {
    return null;
  }
  if (!RX_SIGNED_INTEGER.test(literal)) {
    return null;
  }
  try {
    const bigIntValue = BigInt(literal);
    const fitsInNumber = bigIntValue >= BIGINT_MIN_SAFE && bigIntValue <= BIGINT_MAX_SAFE;
    return {
      bigIntValue,
      fitsInNumber,
    };
  } catch {
    return null;
  }
}

function parseIntegerLikeToBigInt(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === "bigint") {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value) || !Number.isInteger(value)) {
      return null;
    }
    return BigInt(value);
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) {
      return null;
    }
    if (!RX_SIGNED_INTEGER.test(trimmed)) {
      return null;
    }
    try {
      return BigInt(trimmed);
    } catch {
      return null;
    }
  }
  return null;
}

function buildAvroRangeMessage(name, avroType, min, max) {
  const typeLabel = avroType ? `Avro '${avroType}'` : "Avro";
  const hasMin = min !== undefined && min !== null && String(min) !== "";
  const hasMax = max !== undefined && max !== null && String(max) !== "";
  const minLabel = hasMin ? String(min) : null;
  const maxLabel = hasMax ? String(max) : null;

  if (hasMin && hasMax) {
    return `“${name}” must be between ${minLabel} and ${maxLabel} (${typeLabel}).`;
  }
  if (hasMin) {
    return `“${name}” must be ≥ ${minLabel} (${typeLabel}).`;
  }
  if (hasMax) {
    return `“${name}” must be ≤ ${maxLabel} (${typeLabel}).`;
  }
  return `“${name}” must be ${typeLabel}.`;
}

// Core single-field validation
function validateValueAgainstSpec(raw, spec) {
  // Normalize aliases early
  let t = (spec?.type ? String(spec.type).toLowerCase() : "");
  if (t === "list") t = "array";
  if (t === "dictionary" || t === "dict") t = "map";

  const name = spec?.name ?? "field";
  let s = (raw ?? "").toString();
  let trimmed = s.trim();
  const allowNull = (spec?.nullable === true) || t === "null";
  const isNull = isNullLiteral(s);
  const fmt = (spec?.format || "").toLowerCase();
  const logicalType = (spec?.logicalType || "").toLowerCase();
  const baseType = t;
  const decimalMeta = decimalMetadata(spec);
  const treatAsBinaryDecimal = baseType === "bytes" || baseType === "fixed";
  if (decimalMeta && !treatAsBinaryDecimal) {
    t = "decimal";
  }
  const logicalDurationHint = logicalDurationByteLength(spec, logicalType);
  const defaultPatternInfo = (!spec?.pattern) ? resolveDefaultRegexInfo(spec, t, fmt, logicalType) : null;
  if (defaultPatternInfo && regexSourceEquals(defaultPatternInfo.regex, RX_HEX_SPACED)) {
    const normalized = normalizeHexInput(s);
    if (normalized !== s) {
      s = normalized;
      trimmed = normalized.trim();
    }
  }
  const multipleOf = num(spec?.multipleOf);

  // Required
  if (spec?.required && trimmed === "") {
    return { ok: false, msg: `“${name}” is required.` };
  }

  if (spec && Object.prototype.hasOwnProperty.call(spec, "const")) {
    const constValue = spec.const;
    const formattedConst = formatValueForSpec(constValue, spec);
    const expectedString = formattedConst !== undefined
      ? String(formattedConst)
      : (constValue === null ? "" : String(constValue));

    if (constValue === null) {
      if (trimmed === "" || isNullLiteral(s)) {
        return { ok: true };
      }
      return { ok: false, msg: `“${name}” must be null.` };
    }

    if (typeof constValue === "boolean") {
      const normalizedInput = trimmed.toLowerCase();
      if (normalizedInput === String(constValue)) {
        return { ok: true };
      }
      return { ok: false, msg: `“${name}” must equal “${String(constValue)}”.` };
    }

    if (typeof constValue === "object") {
      try {
        const parsedInput = JSON.parse(s);
        if (JSON.stringify(parsedInput) === JSON.stringify(constValue)) {
          return { ok: true };
        }
      } catch {
        // Fall back to string comparison
      }
    }

    if (s === expectedString || trimmed === expectedString) {
      return { ok: true };
    }
    if (typeof constValue === "string" && trimmed === constValue) {
      return { ok: true };
    }

    const expectation = expectedString === "" ? "be empty" : `equal “${expectedString}”`;
    return { ok: false, msg: `“${name}” must ${expectation}.` };
  }

  if (allowNull && trimmed === "") {
    return { ok: true };
  }

  if (t === "null") {
    return isNull
      ? { ok: true }
      : { ok: false, msg: `“${name}” must be null.` };
  }

  if (allowNull && isNull) {
    return { ok: true };
  }

  // JSON Schema exact length if minLength == maxLength
  const minL = num(spec?.minLength);
  const maxL = num(spec?.maxLength);
  if (minL !== undefined && maxL !== undefined && minL === maxL && t === "string") {
    if (s.length !== minL) return { ok: false, msg: `“${name}” must be exactly ${minL} characters.` };
  }

  // Enum
  if (Array.isArray(spec?.enum) && spec.enum.length > 0) {
    if (!spec.enum.includes(s)) {
      return { ok: false, msg: `“${name}” must be one of: ${spec.enum.join(", ")}.` };
    }
    return { ok: true };
  }

  if (t === "fixed" && typeof spec?.size === "number") {
    const need = Number(spec.size);
    if (regexSourceEquals(defaultPatternInfo?.regex, RX_HEX_SPACED)) {
      const normalized = normalizeHexInput(s);
      const byteLen = hexStringByteLength(normalized);
      if (trimmed === "" || byteLen === null || byteLen !== need) {
        const desc = defaultPatternInfo.description || "a spaced hexadecimal string";
        return { ok: false, msg: `“${name}” must be ${desc} representing exactly ${need} bytes.` };
      }
      s = normalized;
      trimmed = normalized.trim();
    } else if (regexSourceEquals(defaultPatternInfo?.regex, RX_BASE64)) {
      const decodedLen = base64DecodedLength(trimmed);
      if (trimmed === "" || decodedLen === null || decodedLen !== need) {
        const desc = defaultPatternInfo.description || "a base64-encoded string";
        return { ok: false, msg: `“${name}” must be ${desc} representing exactly ${need} bytes.` };
      }
    } else if (s.length !== need) {
      return { ok: false, msg: `“${name}” must be exactly ${need} characters (Avro fixed).` };
    }
  }

  // Numeric bounds (support JSON min/max and shorthand)
  const minNum = (spec?.minimum ?? spec?.min);
  const maxNum = (spec?.maximum ?? spec?.max);
  const exclusiveMin = spec?.exclusiveMinimum;
  const exclusiveMax = spec?.exclusiveMaximum;

  switch (t) {
    case "integer":
    case "int":
    case "long": {
      const avroType = (spec?.avroType ? String(spec.avroType).toLowerCase() : "");
      const fallbackExpected = avroType === "int"
        ? "an Avro int"
        : avroType === "long"
          ? "an Avro long"
          : "an integer";
      const expected = defaultPatternInfo?.description || fallbackExpected;
      const avroRangeMessageText = () => {
        if (avroType === "int" || avroType === "long") {
          const rangeMin = spec?.avroMin ?? minNum;
          const rangeMax = spec?.avroMax ?? maxNum;
          return buildAvroRangeMessage(name, avroType, rangeMin, rangeMax);
        }
        return null;
      };

      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }

      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }

      const parsedInteger = parseIntegerLiteral(trimmed);
      if (!parsedInteger) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }

      const { bigIntValue, fitsInNumber } = parsedInteger;
      const useBigInt = avroType === "long" || !fitsInNumber;
      const numberValue = fitsInNumber ? Number(bigIntValue) : Number.parseFloat(trimmed);

      if (!useBigInt) {
        if (!Number.isFinite(numberValue) || !Number.isInteger(numberValue)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }

      if (multipleOf !== undefined && multipleOf !== null) {
        if (useBigInt) {
          const multipleBig = parseIntegerLikeToBigInt(multipleOf);
          if (multipleBig && multipleBig !== 0n) {
            if (bigIntValue % multipleBig !== 0n) {
              return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
            }
          } else {
            if (!Number.isFinite(numberValue) || !isMultipleWithinTolerance(numberValue, multipleOf)) {
              return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
            }
          }
        } else if (!isMultipleWithinTolerance(numberValue, multipleOf)) {
          return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
        }
      }

      if (!useBigInt) {
        if (minNum !== undefined) {
          const minValue = Number(minNum);
          if (Number.isFinite(minValue) && numberValue < minValue) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≥ ${minNum}.` };
          }
        }
        if (maxNum !== undefined) {
          const maxValue = Number(maxNum);
          if (Number.isFinite(maxValue) && numberValue > maxValue) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≤ ${maxNum}.` };
          }
        }
        if (exclusiveMin !== undefined) {
          const exclusiveMinValue = Number(exclusiveMin);
          if (Number.isFinite(exclusiveMinValue) && numberValue <= exclusiveMinValue) {
            return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
          }
        }
        if (exclusiveMax !== undefined) {
          const exclusiveMaxValue = Number(exclusiveMax);
          if (Number.isFinite(exclusiveMaxValue) && numberValue >= exclusiveMaxValue) {
            return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
          }
        }
      } else {
        if (minNum !== undefined) {
          const minBig = parseIntegerLikeToBigInt(minNum);
          if (minBig !== null && bigIntValue < minBig) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≥ ${minNum}.` };
          }
        }
        if (maxNum !== undefined) {
          const maxBig = parseIntegerLikeToBigInt(maxNum);
          if (maxBig !== null && bigIntValue > maxBig) {
            const rangeMsg = avroRangeMessageText();
            return { ok: false, msg: rangeMsg || `“${name}” must be ≤ ${maxNum}.` };
          }
        }
        if (exclusiveMin !== undefined) {
          const exclusiveMinBig = parseIntegerLikeToBigInt(exclusiveMin);
          if (exclusiveMinBig !== null && bigIntValue <= exclusiveMinBig) {
            return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
          }
        }
        if (exclusiveMax !== undefined) {
          const exclusiveMaxBig = parseIntegerLikeToBigInt(exclusiveMax);
          if (exclusiveMaxBig !== null && bigIntValue >= exclusiveMaxBig) {
            return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
          }
        }
      }

      if (avroType === "int" || avroType === "long") {
        const avroMin = spec?.avroMin ?? null;
        const avroMax = spec?.avroMax ?? null;
        const avroMinBig = parseIntegerLikeToBigInt(avroMin);
        if (avroMinBig !== null && bigIntValue < avroMinBig) {
          return { ok: false, msg: buildAvroRangeMessage(name, avroType, avroMin, avroMax) };
        }
        const avroMaxBig = parseIntegerLikeToBigInt(avroMax);
        if (avroMaxBig !== null && bigIntValue > avroMaxBig) {
          return { ok: false, msg: buildAvroRangeMessage(name, avroType, avroMin, avroMax) };
        }
      }

      return { ok: true };
    }
    case "number":
    case "float":
    case "double": {
      const expected = defaultPatternInfo?.description || "a number";
      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      } else {
        const numeric = Number(trimmed);
        if (!Number.isFinite(numeric)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }
      const n = Number(trimmed);
      if (!Number.isFinite(n)) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (multipleOf !== undefined && multipleOf !== null) {
        if (!isMultipleWithinTolerance(n, multipleOf)) {
          return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
        }
      }
      if (minNum !== undefined && n < Number(minNum)) return { ok: false, msg: `“${name}” must be ≥ ${minNum}.` };
      if (maxNum !== undefined && n > Number(maxNum)) return { ok: false, msg: `“${name}” must be ≤ ${maxNum}.` };
      if (exclusiveMin !== undefined && n <= Number(exclusiveMin)) return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
      if (exclusiveMax !== undefined && n >= Number(exclusiveMax)) return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
      return { ok: true };
    }
    case "decimal": {
      const expected = decimalExpectation(decimalMeta);
      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      }
      const normalized = normalizeDecimalInput(trimmed, decimalMeta);
      if (!normalized) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      const n = normalized.numeric;
      if (!Number.isFinite(n)) {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (multipleOf !== undefined && multipleOf !== null) {
        if (!isMultipleWithinTolerance(n, multipleOf)) {
          return { ok: false, msg: `“${name}” must be a multiple of ${multipleOf}.` };
        }
      }
      if (minNum !== undefined && n < Number(minNum)) return { ok: false, msg: `“${name}” must be ≥ ${minNum}.` };
      if (maxNum !== undefined && n > Number(maxNum)) return { ok: false, msg: `“${name}” must be ≤ ${maxNum}.` };
      if (exclusiveMin !== undefined && n <= Number(exclusiveMin)) return { ok: false, msg: `“${name}” must be > ${exclusiveMin}.` };
      if (exclusiveMax !== undefined && n >= Number(exclusiveMax)) return { ok: false, msg: `“${name}” must be < ${exclusiveMax}.` };
      return { ok: true };
    }
    case "bytes": {
      if (trimmed === "") {
        return { ok: true };
      }
      const expected = defaultPatternInfo?.description || "a spaced hexadecimal string";
      const normalized = normalizeHexInput(s);
      const byteLen = hexStringByteLength(normalized);
      if (byteLen === null || normalized === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      s = normalized;
      trimmed = normalized.trim();
      const minBytes = num(spec?.minLength);
      const maxBytes = num(spec?.maxLength);
      if (minBytes !== undefined && byteLen < Number(minBytes)) {
        return { ok: false, msg: `“${name}” must contain at least ${minBytes} bytes.` };
      }
      if (maxBytes !== undefined && byteLen > Number(maxBytes)) {
        return { ok: false, msg: `“${name}” must contain at most ${maxBytes} bytes.` };
      }
      if (Number.isFinite(logicalDurationHint) && byteLen !== Number(logicalDurationHint)) {
        return { ok: false, msg: `“${name}” must contain exactly ${logicalDurationHint} bytes.` };
      }
      return { ok: true };
    }
    case "boolean": {
      const expected = defaultPatternInfo?.description || "true or false";
      if (trimmed === "") {
        return { ok: false, msg: `“${name}” must be ${expected}.` };
      }
      if (defaultPatternInfo) {
        if (!matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${expected}.` };
        }
      } else {
        const v = trimmed.toLowerCase();
        if (!["true", "false"].includes(v)) return { ok: false, msg: `“${name}” must be true or false.` };
      }
      return { ok: true };
    }
    case "array": {
      if (s === "") return { ok: true };  // allow empty unless required
      try { const arr = JSON.parse(s); if (!Array.isArray(arr)) throw 0; }
      catch { return { ok: false, msg: `“${name}” must be a JSON array, e.g. []` }; }
      return { ok: true };
    }
    case "map":
    case "object": {
      if (s === "") return { ok: true };
      try {
        const obj = JSON.parse(s);
        if (obj === null || Array.isArray(obj) || typeof obj !== "object") throw 0;
      } catch { return { ok: false, msg: `“${name}” must be a JSON object, e.g. {}` }; }
      return { ok: true };
    }
    default: {
      // string-like with length/format/pattern checks
      const minL = spec?.minLength;
      const maxL = spec?.maxLength;
      if (minL !== undefined && s.length < Number(minL)) return { ok: false, msg: `“${name}” length must be ≥ ${minL}.` };
      if (maxL !== undefined && s.length > Number(maxL)) return { ok: false, msg: `“${name}” length must be ≤ ${maxL}.` };

      if (spec?.pattern) {
        try {
          const re = new RegExp(spec.pattern);
          if (!re.test(s)) return { ok: false, msg: `“${name}” does not match pattern ${spec.pattern}.` };
        } catch {
          console.warn("Unusable regex pattern for", name, spec.pattern);
        }
      } else if (defaultPatternInfo) {
        if (trimmed === "" || !matchesDefaultPattern(defaultPatternInfo, s, trimmed)) {
          return { ok: false, msg: `“${name}” must be ${defaultPatternInfo.description}.` };
        }
      }

      if (fmt === "email") {
        const ok = RX_EMAIL.test(trimmed);
        if (!ok) return { ok: false, msg: `“${name}” must be a valid email address.` };
      }
      if (fmt === "uri" || fmt === "url") {
        try { new URL(trimmed); } catch { return { ok: false, msg: `“${name}” must be a valid URL.` }; }
      }
      const needsTemporalValidation = (
        fmt === "date" || fmt === "date-time" || fmt === "datetime" ||
        logicalType === "timestamp-millis" || logicalType === "timestamp-micros" ||
        logicalType === "timestamp-nanos" || logicalType === "local-timestamp-millis" ||
        logicalType === "local-timestamp-micros" || logicalType === "local-timestamp-nanos"
      );
      if (!defaultPatternInfo && needsTemporalValidation) {
        const d = Date.parse(trimmed);
        if (Number.isNaN(d)) return { ok: false, msg: `“${name}” must be a valid date/time.` };
      }

      if (t === "uuid" || fmt === "uuid" || logicalType === "uuid") {
        if (!RX_UUID.test(trimmed)) return { ok: false, msg: `“${name}” must be a valid UUID.` };
      }

      return { ok: true };
    }
  }
}

function validateMergedFormInputs() {
  const specByPath = buildSpecByPath();

  const controlsByPath = groupControlsByPath();
  for (const [path, controls] of controlsByPath.entries()) {
    if (hasNullAncestor(path)) {
      continue;
    }
    const spec = specByPath[path] || null;
    const value = valueFromControlGroup(controls);
    const validation = validateValueAgainstSpec(value, spec) || {};
    const ok = validation.ok === true;
    if (!ok) {
      const message = validation.msg || `“${spec?.name ?? path ?? "field"}” is invalid.`;
      return { ok: false, message, path, controls };
    }
  }

  return { ok: true };
}

function enforceFormValidity() {
  const validation = validateMergedFormInputs();
  if (validation.ok) {
    return { ok: true };
  }

  const message = validation.message || "Please correct the highlighted fields.";
  setStatus(message, "err");

  const controls = Array.isArray(validation.controls)
    ? validation.controls
    : (validation.controls ? [validation.controls] : []);

  controls.forEach((ctrl) => {
    if (ctrl && ctrl.classList) {
      ctrl.classList.add("invalid");
    }
  });

  const first = controls[0];
  if (first) {
    setTimeout(() => {
      first.focus();
      if (typeof first.select === "function") {
        first.select();
      }
    }, 0);
  }

  return { ok: false, validation };
}

