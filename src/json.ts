/** A JSON number kept as its source text, so decimals and 64-bit integers stay exact. */
export class JsonNumber {
  constructor(readonly text: string) {}
}

export type JsonRecord = Readonly<Record<string, unknown>>;

export function isRecord(value: unknown): value is JsonRecord {
  return (
    typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof JsonNumber)
  );
}

type ReviverContext = { readonly source?: string };

/** Parses JSON and wraps every number in a {@link JsonNumber}. */
export function parseExactJson(text: string): unknown {
  const keepSource = (_key: string, value: unknown, context?: ReviverContext): unknown =>
    typeof value === 'number' ? new JsonNumber(context?.source ?? String(value)) : value;
  return JSON.parse(text, keepSource);
}

/** Writes JSON with bigint values as plain integers. */
export function stringifyJson(value: unknown): string {
  return JSON.stringify(value, (_key, entry: unknown) =>
    typeof entry === 'bigint' ? rawNumber(entry.toString()) : entry,
  );
}

/** A number literal written to JSON exactly as given. */
export function rawNumber(text: string): unknown {
  return rawJson(text);
}

const rawJson: (text: string) => unknown = Reflect.get(JSON, 'rawJSON');
