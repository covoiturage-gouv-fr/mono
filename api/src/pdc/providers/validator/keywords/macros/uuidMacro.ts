export function uuidMacro(): Record<string, unknown> {
  return {
    type: "string",
    format: "uuid",
    minLength: 36,
    maxLength: 36,
    transform: ["trim", "toLowerCase"],
  };
}
