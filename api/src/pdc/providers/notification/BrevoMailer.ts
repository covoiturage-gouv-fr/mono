import { ConfigInterfaceResolver, type InitHookInterface, provider } from "#/ilos/common/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import process from "node:process";
import { isShadowEnv } from "#/lib/env/hardened.ts";
import { missingBrevoVars, requiresBrevo } from "./validate.ts";
import { MailerInterfaceResolver, type MailMessage, type MailTemplate } from "./MailerInterface.ts";

const log = taggedLogger("[mail]");

const TIMEOUT_MS = 10_000;
const MAX_BODY_BYTES = 2048;

/** Lit au plus `max` octets de la réponse : une erreur Brevo reste courte, une réponse hostile ne gonfle pas la mémoire. */
async function readBounded(response: Response, max: number): Promise<string> {
  if (!response.body) return "";
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  while (size < max) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    size += value.length;
  }
  await reader.cancel().catch(() => {});
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return new TextDecoder().decode(bytes.subarray(0, max));
}

// Le message d'erreur Brevo peut citer le destinataire : seul le code est gardé.
function brevoErrorCode(body: string): string | undefined {
  try {
    const code = (JSON.parse(body) as { code?: unknown })?.code;
    return typeof code === "string" && /^[a-z_]{1,64}$/.test(code) ? code : undefined;
  } catch {
    return undefined;
  }
}

export class BrevoMailer extends MailerInterfaceResolver implements InitHookInterface {
  static readonly ilos = provider({ identifier: MailerInterfaceResolver });
  static readonly inject = [ConfigInterfaceResolver] as const;

  private apiUrl = "";
  private apiKey = "";
  private templates: Partial<Record<MailTemplate, number>> = {};

  /** Boîte d'envoi en mémoire du transport de repli (sans clé API) : pour les tests. */
  readonly outbox: MailMessage[] = [];

  private readonly config: ConfigInterfaceResolver;

  constructor(config: ConfigInterfaceResolver) {
    super();
    this.config = config;
  }

  async init(): Promise<void> {
    this.apiUrl = this.config.get("notification.brevo.apiUrl", "");
    this.apiKey = this.config.get("notification.brevo.apiKey", "");
    this.templates = this.config.get("notification.brevo.templates", {});

    // Prod et démo : jamais d'e-mail perdu en silence, on refuse de démarrer.
    if (requiresBrevo(process.env)) {
      const missing = missingBrevoVars({ apiKey: this.apiKey, templates: this.templates });
      if (missing.length) throw new Error(`Brevo non configuré, variables manquantes : ${missing.join(", ")}`);
    }
  }

  canSend(template: MailTemplate): boolean {
    return Boolean(this.apiUrl && this.apiKey && this.templates[template]);
  }

  async send(message: MailMessage): Promise<void> {
    if (isShadowEnv()) {
      log.info("not sent (shadow)", { template: message.template });
      return;
    }
    if (!this.canSend(message.template)) {
      // Local, CI : rien ne part. Seules les clés des paramètres sont journalisées (pas de donnée personnelle).
      this.outbox.push(message);
      log.info("not sent (Brevo not configured)", {
        template: message.template,
        params: Object.keys(message.params).join(","),
      });
      return;
    }

    let response: Response;
    try {
      response = await fetch(this.apiUrl, {
        method: "POST",
        headers: { "accept": "application/json", "api-key": this.apiKey, "content-type": "application/json" },
        body: JSON.stringify({
          to: [message.to],
          templateId: this.templates[message.template],
          params: message.params,
        }),
        signal: AbortSignal.timeout(TIMEOUT_MS),
      });
    } catch (e) {
      throw new Error(`Brevo request failed (${message.template}): ${e instanceof Error ? e.name : "error"}`);
    }

    if (!response.ok) {
      const body = await readBounded(response, MAX_BODY_BYTES).catch(() => "");
      const code = brevoErrorCode(body);
      throw new Error(`Brevo API error (${message.template}): ${response.status}${code ? ` ${code}` : ""}`);
    }
    await response.body?.cancel().catch(() => {});
  }
}
