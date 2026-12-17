import type { RPCSingleResponseType } from "#/ilos/common/index.ts";
import expressMung from "express-mung";

/**
 * Wrap the { results: ... } from JSON RPC
 * in { meta: ..., data: ... } to normalize a metadata schema
 * between queries.
 * Applies to arrays or single objects
 */
type RPCDocType = Exclude<RPCSingleResponseType, void>;

export const mapResults = (doc: RPCDocType): RPCDocType => {
  if (typeof doc.result === "undefined") return doc;

  if (typeof doc.result !== "object") {
    doc.result = {
      meta: null,
      data: doc.result,
    };

    return doc;
  }

  if (doc.result && "data" in doc.result) {
    if (!("meta" in doc.result)) {
      doc.result.meta = null;
    }

    return doc;
  }

  doc.result = {
    meta: null,
    data: doc.result,
  };

  return doc;
};

export const patchBody = (
  body: object,
): unknown => (Array.isArray(body) ? body.map(mapResults) : mapResults(body as RPCDocType));

// eslint-disable-next-line no-unused-vars
export const dataWrapMiddleware = expressMung.json(patchBody);
