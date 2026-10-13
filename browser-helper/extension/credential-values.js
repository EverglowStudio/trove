export const bytes = (value) => new TextEncoder().encode(value).length;
export const time = (value) => Number.isSafeInteger(value) && value > 0;
export const uuid = (value) => typeof value === "string" && value.length === 36
  && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(value);
export const exact = (value, fields) => value !== null && typeof value === "object" && !Array.isArray(value)
  && Object.keys(value).length === fields.length && fields.every((key) => Object.hasOwn(value, key));
export const headerText = (value, max = 16384) => typeof value === "string" && value.length > 0 && bytes(value) <= max
  && !/[\u0000-\u001f\u007f-\u009f]/.test(value);
export const numericId = (value) => typeof value === "string" && /^[1-9][0-9]{0,19}$/.test(value)
  && BigInt(value) <= 18446744073709551615n;

export class CredentialError extends Error {
  constructor(message, code) {
    super(message);
    Object.defineProperty(this, "code", { value: code, enumerable: true });
  }
}

export const fail = (message, code = "credential_invalid") => { throw new CredentialError(message, code); };

// Only locally constructed failures carry a diagnostic; Chrome error text is never used.
export function credentialErrorCode(error) {
  return error instanceof CredentialError ? error.code : undefined;
}

export function immutable(value) {
  if (value && typeof value === "object") {
    for (const item of Object.values(value)) immutable(item);
    Object.freeze(value);
  }
  return value;
}
