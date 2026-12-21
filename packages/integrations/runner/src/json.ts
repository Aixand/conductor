import { z } from "zod";

export type Json = null | boolean | number | string | Json[] | JsonObject;
export type JsonObject = { [key: string]: Json };

function plainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function isJson(value: unknown, ancestors = new Set<object>()): boolean {
  if (value === null || typeof value === "string" || typeof value === "boolean")
    return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (!Array.isArray(value) && !plainObject(value)) return false;
  if (ancestors.has(value)) return false;
  ancestors.add(value);
  const valid = Array.isArray(value)
    ? Array.from(value).every((item) => isJson(item, ancestors))
    : Object.values(value).every((item) => isJson(item, ancestors));
  ancestors.delete(value);
  return valid;
}

// Validate without rebuilding JSON records, including escaped or reserved property names.
export const runnerJson = z.custom<Json>(isJson, "Expected JSON");
export const runnerJsonObject = z.custom<JsonObject>(
  (value) => plainObject(value) && isJson(value),
  "Expected a JSON object",
);

// JSON Schema describes the wire value while the predicate preserves its original keys.
runnerJson._zod.toJSONSchema = () => ({});
runnerJsonObject._zod.toJSONSchema = () => ({
  type: "object",
  additionalProperties: true,
});
