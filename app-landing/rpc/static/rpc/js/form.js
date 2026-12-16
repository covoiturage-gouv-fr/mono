import { FORM_TYPES } from "./form-types.js";
import { attachAutocomplete } from "./autocomplete.js";
import { sendHonor } from "./honor.js";

const SAVE_DELAY_MS = 250;

// Champ simple, groupe de boutons radio ou groupe de cases à cocher (liste des valeurs cochées).
function readField(form, field) {
  const element = form.elements[field];
  if (!(element instanceof RadioNodeList)) return element.value;
  if (element[0].type === "radio") return element.value;
  return [...element].filter((box) => box.checked).map((box) => box.value);
}

function writeField(form, field, value) {
  const element = form.elements[field];
  if (!(element instanceof RadioNodeList)) {
    element.value = value;
  } else if (element[0].type === "radio") {
    for (const radio of element) radio.checked = radio.value === String(value);
  } else {
    for (const box of element) box.checked = value.includes(box.value);
  }
}

function showError(form, field, message) {
  const error = form.querySelector(`[data-error-for="${field}"]`);
  if (!error) return; // champs sans message d'erreur (boutons radio)
  const group = form.elements[field];
  const controls = group instanceof RadioNodeList ? [...group] : [group];
  const container = controls[0].closest(".fr-input-group, .fr-fieldset");
  for (const control of controls) {
    control.setAttribute("aria-invalid", message ? "true" : "false");
    if (control.classList.contains("fr-input")) control.classList.toggle("fr-input--error", Boolean(message));
  }
  const modifier = container.classList.contains("fr-fieldset") ? "fr-fieldset--error" : "fr-input-group--error";
  container.classList.toggle(modifier, Boolean(message));
  error.textContent = message ?? "";
  error.classList.toggle("fr-hidden", !message);
}

function setup(form) {
  const type = FORM_TYPES[form.dataset.formType];
  if (!type) return;
  const { FIELDS, validate, validateField } = type.schema;
  const submit = form.querySelector('button[type="submit"]');
  const submitError = form.querySelector("[data-submit-error]");
  let saveTimer;

  const readValues = () => Object.fromEntries(FIELDS.map((field) => [field, readField(form, field)]));

  const refresh = () => {
    const values = readValues();
    type.updateView(form, values);
    submit.disabled = Object.keys(validate(values)).length > 0;
  };

  function loadDraft() {
    try {
      const saved = JSON.parse(localStorage.getItem(type.storageKey));
      for (const field of FIELDS) {
        if (saved?.[field] !== undefined) writeField(form, field, saved[field]);
      }
    } catch {
      localStorage.removeItem(type.storageKey);
    }
  }

  form.addEventListener("input", (event) => {
    const field = event.target.name;
    if (!FIELDS.includes(field)) return;
    const values = readValues();
    showError(form, field, validateField(field, values[field], values));
    refresh();
    clearTimeout(saveTimer);
    saveTimer = setTimeout(() => {
      localStorage.setItem(type.storageKey, JSON.stringify(readValues()));
    }, SAVE_DELAY_MS);
  });

  form.addEventListener("reset", () => {
    clearTimeout(saveTimer);
    localStorage.removeItem(type.storageKey);
    submitError.classList.add("fr-hidden");
    for (const field of FIELDS) showError(form, field, null);
    // Le navigateur remet les champs à zéro après l'événement.
    setTimeout(refresh, 0);
  });

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const values = readValues();
    if (Object.keys(validate(values)).length > 0) return;
    submitError.classList.add("fr-hidden");
    try {
      await type.download(values, form.dataset.pdfTemplate);
    } catch (err) {
      console.error(err);
      submitError.classList.remove("fr-hidden");
      return;
    }
    // Attestation produite : plus de raison de garder les données personnelles dans le navigateur.
    clearTimeout(saveTimer);
    localStorage.removeItem(type.storageKey);
    sendHonor(form.dataset.apiUrl, type.honorType, type.honorEmployer(values));
  });

  for (const input of form.querySelectorAll("input[data-address]")) {
    attachAutocomplete(input, { label: form.querySelector(`label[for="${input.id}"] span`).textContent });
  }

  loadDraft();
  refresh();
}

document.querySelectorAll("form.rpc-attestation").forEach(setup);
