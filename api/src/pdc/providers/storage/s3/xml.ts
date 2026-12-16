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

export function parseListObjectsV2(xml: string): ListObjectsPage {
  if (!/<ListBucketResult[\s>]/.test(xml)) {
    throw new Error("Unexpected ListObjectsV2 response");
  }
  const objects: S3Object[] = [];
  for (const [, block] of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
    objects.push({
      type: "Object",
      key: tagText(block, "Key") ?? "",
      lastModified: new Date(tagText(block, "LastModified") ?? "invalid"),
      etag: (tagText(block, "ETag") ?? "").replace(/^"|"$/g, ""),
      size: parseInt(tagText(block, "Size") ?? "", 10),
    });
  }
  // Contents also hold tags: read the page-level fields outside of them.
  const page = xml.replace(/<Contents>[\s\S]*?<\/Contents>/g, "");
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
