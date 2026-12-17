export interface S3Object {
  type: "Object";
  key: string;
  lastModified: Date;
  etag: string;
  size: number;
}

export type ListObjectsPage = { objects: S3Object[]; nextContinuationToken?: string };

const ENTITIES: Record<string, string> = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'" };

export function decodeXml(value: string): string {
  return value.replace(/&(#x[0-9a-fA-F]+|#[0-9]+|[a-z]+);/g, (match, ref: string) => {
    if (ref[0] !== "#") return ENTITIES[ref] ?? match;
    const code = ref[1] === "x" ? parseInt(ref.slice(2), 16) : parseInt(ref.slice(1), 10);
    return code <= 0x10ffff ? String.fromCodePoint(code) : match;
  });
}

/** Text of the first <tag> element found in xml (no nested markup expected). */
export function tagText(xml: string, tag: string): string | undefined {
  const match = new RegExp(`<${tag}>([^<]*)</${tag}>`).exec(xml);
  return match ? decodeXml(match[1]) : undefined;
}

const OPEN = "<Contents>";
const CLOSE = "</Contents>";

export function parseListObjectsV2(xml: string): ListObjectsPage {
  if (!/<ListBucketResult[\s>]/.test(xml)) {
    throw new Error("Unexpected ListObjectsV2 response");
  }
  const objects: S3Object[] = [];
  let page = "";
  let cursor = 0;
  for (let open = xml.indexOf(OPEN); open !== -1; open = xml.indexOf(OPEN, cursor)) {
    const close = xml.indexOf(CLOSE, open);
    if (close === -1) throw new Error("Unclosed <Contents> in ListObjectsV2 response");
    page += xml.slice(cursor, open);
    const block = xml.slice(open + OPEN.length, close);
    objects.push({
      type: "Object",
      key: tagText(block, "Key") ?? "",
      lastModified: new Date(tagText(block, "LastModified") ?? "invalid"),
      etag: (tagText(block, "ETag") ?? "").replace(/^"|"$/g, ""),
      size: parseInt(tagText(block, "Size") ?? "", 10),
    });
    cursor = close + CLOSE.length;
  }
  // Contents also hold tags: page-level fields are read outside of them.
  page += xml.slice(cursor);
  if (tagText(page, "IsTruncated") !== "true") return { objects };
  const nextContinuationToken = tagText(page, "NextContinuationToken");
  if (!nextContinuationToken) {
    throw new Error("Truncated ListObjectsV2 response without continuation token");
  }
  return { objects, nextContinuationToken };
}

export function parseErrorCode(xml: string): string | undefined {
  return /<Error[\s>]/.test(xml) ? tagText(xml, "Code") : undefined;
}
