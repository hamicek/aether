import { expect, test } from "bun:test";
import { stopOrder } from "./envelope";

const order = (text: string) => stopOrder(new TextEncoder().encode(text));

test("a control message tells the thrall to end only when it says so", () => {
  expect(order('{"v":1,"kind":"ctl","op":"drain"}')).toBe("drain");
  expect(order('{"op":"shutdown"}')).toBe("shutdown");
  // An answer of the NATS server that somebody had delivered to the control subject, and worse.
  for (const other of ["", "null", "[]", "1", "{", '{"op":"spawn"}', '{"op":["drain"]}', '{"stream":"KV_x","seq":4}']) {
    expect(order(other)).toBeUndefined();
  }
});
