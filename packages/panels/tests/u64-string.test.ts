import { describe, expect, it } from "bun:test";
import {
  MAX_U64_BIGINT,
  addU64String,
  compareU64String,
  formatU64String,
  isCanonicalU64String,
  parseU64String,
} from "../src/index.ts";

describe("U64String lossless canonical decimal helpers", () => {
  const boundaries: ReadonlyArray<readonly [bigint, string]> = [
    [0n, "0"],
    [1n, "1"],
    [9007199254740991n, "9007199254740991"], // 2^53 - 1
    [9007199254740992n, "9007199254740992"], // 2^53
    [9007199254740993n, "9007199254740993"], // 2^53 + 1
    [18446744073709551614n, "18446744073709551614"], // u64::MAX - 1
    [MAX_U64_BIGINT, "18446744073709551615"], // u64::MAX
  ];

  it("round-trips boundary u64 values above 2^53 without Number truncation", () => {
    for (const [value, text] of boundaries) {
      expect(formatU64String(value)).toBe(text);
      expect(isCanonicalU64String(text)).toBe(true);
      expect(parseU64String(text)).toBe(value);
    }

    expect(compareU64String("9007199254740992", "9007199254740993")).toBe(-1);
    expect(compareU64String("9007199254740993", "9007199254740992")).toBe(1);
    expect(compareU64String("18446744073709551615", "18446744073709551615")).toBe(0);
    expect(addU64String("9007199254740992", 1)).toBe("9007199254740993");
    expect(addU64String("18446744073709551614", 1n)).toBe("18446744073709551615");
  });

  it("rejects non-canonical, signed, scientific, whitespace, overflow, and non-string values", () => {
    const invalid: unknown[] = [
      "",
      "00",
      "01",
      "+1",
      "-1",
      " 1",
      "1 ",
      " 1 ",
      "1e5",
      "1.0",
      "18446744073709551616",
      "99999999999999999999",
      "abc",
      0,
      1,
      9007199254740993,
      null,
      undefined,
    ];
    for (const raw of invalid) {
      expect(isCanonicalU64String(raw)).toBe(false);
      expect(() => parseU64String(raw as string)).toThrow(RangeError);
    }

    expect(() => formatU64String(-1n)).toThrow(RangeError);
    expect(() => formatU64String(MAX_U64_BIGINT + 1n)).toThrow(RangeError);
    expect(() => formatU64String(9007199254740992)).toThrow(RangeError);
    expect(() => addU64String("18446744073709551615", 1)).toThrow(RangeError);
  });
});
