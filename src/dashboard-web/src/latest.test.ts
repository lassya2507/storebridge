import { expect, it, vi } from "vitest";
import { latest } from "./latest";

function later<T>() {
  let resolve!: (v: T) => void, reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => ((resolve = res), (reject = rej)));
  return { promise, resolve, reject };
}

function panel() {
  return { show: vi.fn(), failed: vi.fn(), signedOut: vi.fn() };
}

it("shows the newest answer, and drops an older one that comes after it", async () => {
  const [first, second] = [later<string>(), later<string>()];
  const answers = [first.promise, second.promise];
  const p = panel();
  const read = latest(() => answers.shift()!, p);

  read();
  read();
  second.resolve("newer");
  await vi.waitFor(() => expect(p.show).toHaveBeenCalledWith("newer"));
  first.resolve("older");
  await Promise.resolve();
  await Promise.resolve();
  expect(p.show.mock.calls).toEqual([["newer"]]);
});

it("reports a failure only if nothing newer has been shown", async () => {
  const [first, second] = [later<string>(), later<string>()];
  const answers = [first.promise, second.promise];
  const p = panel();
  const read = latest(() => answers.shift()!, p);

  read();
  read();
  second.resolve("fine");
  await vi.waitFor(() => expect(p.show).toHaveBeenCalled());
  first.reject(new Error("late 503"));
  await Promise.resolve();
  await Promise.resolve();
  expect(p.failed).not.toHaveBeenCalled();

  const third = later<string>();
  latest(() => third.promise, p)();
  third.reject(new Error("503"));
  await vi.waitFor(() => expect(p.failed).toHaveBeenCalledTimes(1));
});

it("passes a signed-out answer on, and shows nothing", async () => {
  const p = panel();
  latest(async () => "signed-out" as const, p)();
  await vi.waitFor(() => expect(p.signedOut).toHaveBeenCalledTimes(1));
  expect(p.show).not.toHaveBeenCalled();
});
