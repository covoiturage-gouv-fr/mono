import { describe, expect, it } from 'vitest';
import { escapeHtml } from './text';

describe('escapeHtml', () => {
  it('échappe & < > " \'', () => {
    expect(escapeHtml(`<img src=x onerror="a('b')">&`)).toBe('&lt;img src=x onerror=&quot;a(&#39;b&#39;)&quot;&gt;&amp;');
  });

  it('échappe & une seule fois', () => {
    expect(escapeHtml('&lt;')).toBe('&amp;lt;');
  });

  it('convertit les non-chaînes', () => {
    expect(escapeHtml(12)).toBe('12');
    expect(escapeHtml(null)).toBe('null');
  });

  it('laisse le texte simple intact', () => {
    expect(escapeHtml('Saint-Étienne – Lyon')).toBe('Saint-Étienne – Lyon');
  });
});
