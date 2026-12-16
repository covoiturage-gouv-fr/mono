import process from "node:process";

export const args = (): string[] => {
  return process.argv.slice(2);
};
