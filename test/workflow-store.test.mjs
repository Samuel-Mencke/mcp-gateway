import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { WorkflowStore, runWorkflow, validateWorkflow } from "../workflow-store.mjs";

const valid = { name: "deploy.check", description: "safe check", steps: [{ tool: "system_info", arguments: { target: "server" } }] };

test("strict workflow validation rejects invalid names, tools, schema, and excess steps", () => {
  assert.throws(() => validateWorkflow({ ...valid, name: "bad name" }), /name/);
  assert.throws(() => validateWorkflow({ ...valid, steps: [{ tool: "workflow_run", arguments: {} }] }), /disallowed/);
  assert.throws(() => validateWorkflow({ ...valid, steps: [{ tool: "system_info", arguments: {}, extra: true }] }), /only/);
  assert.throws(() => validateWorkflow({ ...valid, steps: Array.from({ length: 26 }, () => valid.steps[0]) }), /1 to 25/);
});

test("store save/get/list/delete uses complete atomic JSON updates", async (t) => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "workflow-store-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  const file = path.join(dir, "workflows.json");
  const store = new WorkflowStore(file);
  await store.save(valid);
  assert.equal((await store.get(valid.name)).steps[0].tool, "system_info");
  await assert.rejects(store.save(valid), /already exists/);
  assert.equal((await store.list())[0].step_count, 1);
  const disk = JSON.parse(await fs.readFile(file, "utf8"));
  assert.equal(disk.version, 1);
  assert.deepEqual((await fs.readdir(dir)).filter((name) => name.endsWith(".tmp")), []);
  await store.delete(valid.name);
  assert.deepEqual(await store.list(), []);
});

test("dry run validates every step without invoking executor", async () => {
  let calls = 0;
  const workflow = { name: "no-side-effects", description: "", steps: [
    { tool: "write_file", arguments: { path: "/never", content: "never" } },
    { tool: "execute_command", arguments: { command: "false" } },
  ] };
  const result = await runWorkflow(workflow, { dryRun: true, execute: async () => { calls++; } });
  assert.equal(result.ok, true);
  assert.equal(result.dry_run, true);
  assert.equal(calls, 0);
  assert.deepEqual(result.steps.map((step) => step.status), ["validated", "validated"]);
});

test("workflow stops on first executor failure", async () => {
  let calls = 0;
  const workflow = { name: "stop", description: "", steps: Array.from({ length: 3 }, () => ({ tool: "system_info", arguments: {} })) };
  const result = await runWorkflow(workflow, { execute: async () => { calls++; if (calls === 2) throw new Error("failed"); return "ok"; } });
  assert.equal(result.ok, false);
  assert.equal(result.stopped_at, 2);
  assert.equal(calls, 2);
});
