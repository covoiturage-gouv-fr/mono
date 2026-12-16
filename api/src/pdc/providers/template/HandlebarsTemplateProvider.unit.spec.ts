import assert from "node:assert/strict";
import { it } from "node:test";
import { assertThrows } from "@/lib/test/assert.ts";
import { injectable } from "@/ilos/common/index.ts";
import { AbstractTemplate, HandlebarsTemplateProvider } from "./index.ts";

interface TestTemplateData {
  word: string;
}

class TestTemplate extends AbstractTemplate<TestTemplateData> {
  static readonly ilos = injectable();

  static template = `Hello {{word}}!`;
}

class TestErrorTemplate extends AbstractTemplate<TestTemplateData> {
  static readonly ilos = injectable();

  static template = `Hello {{#not_exists}}!`;
}

it("should work", () => {
  const processor = new HandlebarsTemplateProvider();
  processor.init();
  const template = new TestTemplate({
    word: "world",
  });

  const rendered = processor.render(template);
  assert.deepStrictEqual(rendered, "Hello world!");
});
it("should work with cache", () => {
  const processor = new HandlebarsTemplateProvider();
  processor.init();
  const template = new TestTemplate({
    word: "world",
  });

  processor.render(template);
  const rendered = processor.render(template);

  assert.deepStrictEqual(rendered, "Hello world!");
});

it("should throw if template has error", async () => {
  const processor = new HandlebarsTemplateProvider();
  processor.init();
  const template = new TestErrorTemplate({
    word: "world",
  });
  assertThrows(() => processor.render(template));
});
