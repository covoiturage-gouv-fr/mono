/**
 * Sanitize a string a remove non UTF-8 chars
 *
 * @param {string} string to sanitize
 * @param {number} maxLength max length of the sanitized string (default: 4096)
 * @returns {string} sanitized string
 */
export function sanitize(str: string, maxLength = 4096): string {
  return str
    .replace(/\u20AC/g, "e") // € -> e
    .normalize("NFD")
    .replace(/[\ \.\/]/g, "_")
    .replace(/([\u0300-\u036f]|[^\w-_\ ])/g, "")
    .replace("_-_", "-")
    .toLowerCase()
    .substring(0, maxLength);
}

// Seule une suite de chiffres devient un nombre : « 10abc », « 1e3 » ou « 0x10 » restent des chaînes, refusées à la validation.
export const decimalIntOrRaw = (v: unknown): unknown => typeof v === "string" && /^[0-9]{1,15}$/.test(v) ? Number(v) : v;
