export function pad2(value) {
  return String(value).padStart(2, "0");
}

export function certFilename(name) {
  const cleanName = name
    .trim()
    .replace(/[^A-ZÀ-ÖØ-öø-ÿ]/gi, "")
    .toLowerCase();

  return `attestation-${cleanName}-${Date.now()}.pdf`;
}

export function today() {
  const now = new Date();
  return `${pad2(now.getDate())}/${pad2(now.getMonth() + 1)}/${now.getFullYear()}`;
}
