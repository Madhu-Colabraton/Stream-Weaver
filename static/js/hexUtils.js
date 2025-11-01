(function initializeHexUtils(root) {
  const shared =
    root && typeof root.StreamWeaverSharedGlobals === 'object'
      ? root.StreamWeaverSharedGlobals
      : null;

  const target = shared && typeof shared.resolveGlobalTarget === 'function'
    ? shared.resolveGlobalTarget(root)
    : typeof globalThis === 'object' && globalThis
      ? globalThis
      : typeof window === 'object' && window
        ? window
        : {};

  function bytesToHexString(bytes) {
    if (!bytes) return '';
    const iterable = Array.isArray(bytes)
      ? bytes
      : typeof Buffer !== 'undefined' && Buffer.isBuffer && Buffer.isBuffer(bytes)
        ? Array.from(bytes.values())
        : bytes instanceof ArrayBuffer
          ? Array.from(new Uint8Array(bytes).values())
          : ArrayBuffer.isView && ArrayBuffer.isView(bytes)
            ? Array.from(
                new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength).values(),
              )
            : Array.from(bytes);
    if (!iterable || iterable.length === 0) return '';
    return iterable
      .map((b) => {
        const n = Number(b) & 0xff;
        return n.toString(16).padStart(2, '0').toUpperCase();
      })
      .join(' ');
  }

  function zeroFilledHexString(byteCount) {
    const count = Number(byteCount);
    if (Number.isFinite(count)) {
      if (count <= 0) return '';
      const rounded = Math.trunc(count);
      return Array.from({ length: rounded }, () => '00').join(' ');
    }
    return '00 00 00 00';
  }

  const namespace = 'StreamWeaverHexUtils';
  const existing =
    target && typeof target[namespace] === 'object' && target[namespace] !== null
      ? target[namespace]
      : {};

  const api = { ...existing };
  Object.defineProperty(api, 'bytesToHexString', {
    value: bytesToHexString,
    enumerable: true,
    configurable: true,
    writable: false,
  });
  Object.defineProperty(api, 'zeroFilledHexString', {
    value: zeroFilledHexString,
    enumerable: true,
    configurable: true,
    writable: false,
  });

  target[namespace] = api;

  if (typeof module === 'object' && module && module.exports) {
    module.exports = api;
  }
})(typeof globalThis !== 'undefined' ? globalThis : this);
