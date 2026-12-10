export const DIGITS_MESSAGE = "Ce champ n'accepte que les chiffres";

export const text = (required, max, maxMessage) => (value) => {
  if (!value) return required;
  if (value.length > max) return maxMessage;
  return null;
};

export const workshare = (value) => {
  if (!value) return "La quotité est requise";
  if (value.length > 3) return "La quotité ne peut dépasser 3 caractères";
  if (!/^[0-9]*$/.test(value)) return DIGITS_MESSAGE;
  return null;
};

export const digitsUpTo = (maxValue, maxMessage) => (value) => {
  if (!/^[0-9]{0,6}$/.test(value)) return DIGITS_MESSAGE;
  if (Number(value) > maxValue) return maxMessage;
  return null;
};

// rules : { champ: (valeur, toutesLesValeurs) => message | null }
export function createSchema(rules) {
  const FIELDS = Object.keys(rules);
  const validateField = (field, value, values) => rules[field](value, values);
  const validate = (values) => {
    const errors = {};
    for (const field of FIELDS) {
      const message = validateField(field, values[field], values);
      if (message) errors[field] = message;
    }
    return errors;
  };
  return { FIELDS, validateField, validate };
}
