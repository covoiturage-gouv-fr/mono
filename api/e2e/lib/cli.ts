import { spawn } from "node:child_process";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { env } from "./config.ts";

// Mêmes options que la recette `just api-node` ; APIE2E_CLI="just api" dans l'image Deno, qui n'a pas de node.
const CLI = env("APIE2E_CLI", "node --max-old-space-size-percentage=70 --disable-proto=throw src/main.ts").split(" ");
const API_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const TIMEOUT_MS = 60_000;

// Exigées au démarrage, inutilisées par les commandes testées : évite de les répéter hors du conteneur de l'API.
const STARTUP_ENV = {
  APP_ROUTECACHE_AUTHTOKEN: "unused",
  APP_SESSION_SECRET: "unused",
  AWS_ACCESS_KEY_ID: "unused",
  AWS_ENDPOINT: "http://localhost:9000",
  AWS_REGION: "unused",
  AWS_SECRET_ACCESS_KEY: "unused",
  DEX_BASE_URL: "http://localhost:8090",
  DEX_CLIENT_ID: "unused",
  DEX_CLIENT_SECRET: "unused",
  DEX_GRPC_HOST: "localhost",
  PROCONNECT_BASE_URL: "http://localhost",
  PROCONNECT_CLIENT_ID: "unused",
  PROCONNECT_CLIENT_SECRET: "unused",
};

export type CliResult = { code: number | null; output: string };

/** Runs an API command in a real process, returns its exit code and its logs (stdout and stderr) */
export function cli(args: string[], extraEnv: Record<string, string> = {}): Promise<CliResult> {
  return new Promise((resolve, reject) => {
    const [bin, ...flags] = CLI;
    const child = spawn(bin, [...flags, ...args], {
      cwd: API_ROOT,
      env: { ...STARTUP_ENV, ...process.env, TZ: "UTC", ...extraEnv },
      stdio: ["ignore", "pipe", "pipe"],
    });

    let output = "";
    child.stdout.on("data", (chunk) => output += chunk);
    child.stderr.on("data", (chunk) => output += chunk);

    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`timeout: ${args.join(" ")}\n${output}`));
    }, TIMEOUT_MS);
    child.on("error", (e) => {
      clearTimeout(timer);
      reject(e);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, output });
    });
  });
}
