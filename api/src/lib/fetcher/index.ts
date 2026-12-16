import { NotFoundException } from "@/ilos/common/index.ts";

export class HttpError extends Error {
  public readonly status: number;
  constructor(status: number) {
    super(`HTTP Error ${status}`);
    this.status = status;
  }
}

class Fetcher {
  async raw(input: string | URL | Request, init?: RequestInit): Promise<Response> {
    let response: Response | null = null;

    try {
      response = await fetch(input, init);
      if (!response.ok) {
        if (response.status === 404) {
          throw new NotFoundException();
        }

        throw new HttpError(response.status);
      }

      return response;
    } catch (e) {
      await response?.body?.cancel();
      throw e;
    }
  }

  async get(input: string | URL, init?: RequestInit) {
    return this.raw(input, { ...init, method: "GET" });
  }

  async put(input: string | URL, init?: RequestInit) {
    return this.raw(input, { ...init, method: "PUT" });
  }

  async post(input: string | URL, init?: RequestInit) {
    return this.raw(input, { ...init, method: "POST" });
  }

  async delete(input: string | URL, init?: RequestInit) {
    return this.raw(input, { ...init, method: "DELETE" });
  }
}

export default new Fetcher();
