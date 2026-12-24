import type { FromAddress } from '../types.js';
import { formatAddress } from '../types.js';

// Text another agent sent over the bus (a request body, a result, a sender's address and task
// title) enters a model's context in persona prompts and Hermes deliveries. It goes inside one
// marked block so it cannot pass for coral's own framing around it. Every `<...>` span in the
// text that reads as a marker, opening or closing, once invisible characters
// (\p{Default_Ignorable_Code_Point}: zero-width space, soft hyphen, variation selectors, ...) are
// ignored, is neutralised, so the text cannot end the block early. Spaces, attributes, and a
// self-closing slash do not hide one. All other text stays byte for byte: invisible characters
// carry meaning outside a marker (emoji ZWJ sequences, the Persian ZWNJ).
const OPEN = '<coral-untrusted>';
const CLOSE = '</coral-untrusted>';
const TAG_SPAN = /<[^<>]*>/g;
const IGNORABLE = /\p{Default_Ignorable_Code_Point}/gu;
const MARKER = /^<\s*\/?\s*coral-untrusted\b[^>]*>$/iu;

/** Names the block for the framing sentence that introduces it. */
export const UNTRUSTED_BLOCK = `${OPEN} block`;

export function untrustedBlock(text: string): string {
  const neutral = text.replace(TAG_SPAN, span => (MARKER.test(span.replace(IGNORABLE, '')) ? `<\\${span.slice(1)}` : span));
  return `${OPEN}\n${neutral}\n${CLOSE}`;
}

/** The sender's address and its task title (or activity), one per line, for an untrusted block. */
export function senderLines(from: FromAddress): string {
  const address = formatAddress({ machine: from.machine, harness: from.harness, scope: from.project, session: from.session });
  const context = from.title ? `task: ${from.title}` : `activity: ${from.activity ?? 'unknown'}`;
  return `from: ${address}\n${context}`;
}
