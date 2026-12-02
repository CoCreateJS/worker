import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import Worker from "@cocreate/worker";

test("default package import selects the server entry point in Node.js", async () => {
    assert.equal(typeof new Worker({}).execute, "function");
    assert.equal(import.meta.resolve("@cocreate/worker").endsWith("/src/server.js"), true);
});

test("browser package condition selects the client entry point", () => {
    const result = spawnSync(process.execPath, ["--conditions=browser", "--input-type=module", "-e", "console.log(import.meta.resolve('@cocreate/worker'))"], { encoding: "utf8" });
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout.trim(), /\/src\/client\.js$/);
});
