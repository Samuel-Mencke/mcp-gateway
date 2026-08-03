import { randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { WorkflowStore, runWorkflow } from "./workflow-store.mjs";
import { spawn } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import path from "node:path";
import os from "node:os";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import {
  isInitializeRequest,
  ListToolsRequestSchema,
  CallToolRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";

const PORT = Number.parseInt(process.env.MCP_PORT || "8787", 10);
const ROOT = process.env.MCP_GATEWAY_ROOT || import.meta.dirname;
const STATE_DIR = process.env.MCP_STATE_DIR || path.join(os.homedir(), ".mcp-gateway");
const PUBLIC_URL = process.env.MCP_PUBLIC_URL || `http://localhost:${PORT}`;
const REGISTRY_PATH = path.join(STATE_DIR, "registry.json");
const AUDIT_PATH = path.join(STATE_DIR, "audit.jsonl");
const WORKFLOW_PATH = path.join(STATE_DIR, "workflows.json");
const workflowStore = new WorkflowStore(WORKFLOW_PATH);
const ARTIFACT_DIR = path.join(STATE_DIR, "artifacts");
const MAX_OUTPUT_BYTES = 2 * 1024 * 1024;
const CHILD_IDLE_MS = 10 * 60 * 1000;

const HOSTS = {
  server: {
    os: process.env.MCP_SERVER_OS || "linux",
    mode: "local",
    user: process.env.MCP_SERVER_USER || os.userInfo().username,
    host: "localhost",
    home: process.env.MCP_SERVER_HOME || os.homedir(),
    label: process.env.MCP_SERVER_LABEL || "Local server",
  },
};
if (process.env.MCP_LAPTOP_HOST) {
  HOSTS.laptop = {
    os: "linux",
    mode: "ssh",
    user: process.env.MCP_LAPTOP_USER || os.userInfo().username,
    host: process.env.MCP_LAPTOP_HOST,
    home: process.env.MCP_LAPTOP_HOME || `/home/${process.env.MCP_LAPTOP_USER || os.userInfo().username}`,
    label: process.env.MCP_LAPTOP_LABEL || `Linux laptop (${process.env.MCP_LAPTOP_HOST})`,
  };
}
if (process.env.MCP_PC_HOST) {
  HOSTS.pc = {
    os: "windows",
    mode: "ssh",
    user: process.env.MCP_PC_USER || "User",
    host: process.env.MCP_PC_HOST,
    home: process.env.MCP_PC_HOME || `C:\\Users\\${process.env.MCP_PC_USER || "User"}`,
    label: process.env.MCP_PC_LABEL || `Windows PC (${process.env.MCP_PC_HOST})`,
  };
}

const DEFAULT_REGISTRY = [
  {
    id: "context7",
    name: "Context7 current library documentation",
    kind: "remote",
    url: "https://mcp.context7.com/mcp",
    enabled: true,
    tags: ["core", "coding", "docs"],
  },
  {
    id: "exa",
    name: "Exa web search and fetch",
    kind: "remote",
    url: "https://mcp.exa.ai/mcp",
    enabled: true,
    tags: ["core", "web", "research"],
  },
  {
    id: "mcp-docs",
    name: "Official Model Context Protocol documentation",
    kind: "remote",
    url: "https://modelcontextprotocol.io/mcp",
    enabled: true,
    tags: ["docs", "mcp"],
  },
  {
    id: "github",
    name: "Official GitHub MCP server",
    kind: "stdio",
    command: "bash",
    args: [
      "-lc",
      "exec docker run -i --rm -e GITHUB_PERSONAL_ACCESS_TOKEN=\"$(gh auth token)\" -e GITHUB_DYNAMIC_TOOLSETS=1 -e GITHUB_TOOLSETS=\"context,repos,issues,pull_requests,actions,code_security,dependabot,secret_protection\" ghcr.io/github/github-mcp-server",
    ],
    enabled: true,
    tags: ["core", "git", "github", "ci"],
  },
  {
    id: "playwright",
    name: "Microsoft Playwright browser automation",
    kind: "stdio",
    command: "npx",
    args: [
      "-y",
      "@playwright/mcp@latest",
      "--headless",
      "--browser",
      "chromium",
      "--isolated",
      "--output-dir",
      path.join(ARTIFACT_DIR, "playwright"),
    ],
    env: {
      PLAYWRIGHT_BROWSERS_PATH: path.join(os.homedir(), ".cache", "ms-playwright"),
      TMPDIR: path.join(os.homedir(), ".cache", "mcp-tmp"),
    },
    enabled: true,
    tags: ["browser", "testing", "web", "e2e"],
  },
  {
    id: "chrome-devtools",
    name: "Google Chrome DevTools MCP",
    kind: "stdio",
    command: "npx",
    args: ["-y", "chrome-devtools-mcp@latest", "--headless", "--isolated", "--no-performance-crux", "--no-usage-statistics"],
    enabled: true,
    tags: ["browser", "debugging", "performance", "lighthouse"],
  },
  {
    id: "filesystem",
    name: "Official sandboxed filesystem server",
    kind: "stdio",
    command: "npx",
    args: ["-y", "@modelcontextprotocol/server-filesystem@latest", os.homedir()],
    enabled: true,
    tags: ["files", "server"],
  },
  {
    id: "memory",
    name: "Official persistent knowledge graph memory",
    kind: "stdio",
    command: "npx",
    args: ["-y", "@modelcontextprotocol/server-memory@latest"],
    env: { MEMORY_FILE_PATH: path.join(STATE_DIR, "memory.jsonl") },
    enabled: true,
    tags: ["memory", "knowledge"],
  },
  {
    id: "sequential-thinking",
    name: "Official structured planning server",
    kind: "stdio",
    command: "npx",
    args: ["-y", "@modelcontextprotocol/server-sequential-thinking@latest"],
    enabled: true,
    tags: ["planning", "reasoning"],
  },
  {
    id: "sentry",
    name: "Sentry debugging and observability",
    kind: "remote",
    url: "https://mcp.sentry.dev/mcp",
    enabled: false,
    tags: ["errors", "observability"],
    note: "Enable after Sentry OAuth or token setup.",
  },
  {
    id: "cloudflare",
    name: "Cloudflare API MCP",
    kind: "remote",
    url: "https://mcp.cloudflare.com/mcp",
    enabled: false,
    tags: ["dns", "workers", "cloud"],
    note: "Enable after Cloudflare authorization is configured.",
  },
  {
    id: "figma",
    name: "Figma design MCP",
    kind: "remote",
    url: "https://mcp.figma.com/mcp",
    enabled: false,
    tags: ["design", "ui"],
    note: "Figma restricts remote clients and requires OAuth.",
  },
  {
    id: "vercel",
    name: "Vercel projects and deployments",
    kind: "remote",
    url: "https://mcp.vercel.com/mcp",
    enabled: false,
    tags: ["deploy", "web"],
    note: "Enable after Vercel authorization is configured.",
  },
];

const childCache = new Map();
let registryCache = null;
let registryMtime = 0;

function q(value) {
  return "'" + String(value).replaceAll("'", "'\\''") + "'";
}

function psq(value) {
  return "'" + String(value).replaceAll("'", "''") + "'";
}

function psEncoded(script) {
  return Buffer.from(String(script), "utf16le").toString("base64");
}

function clampTimeout(value, max = 3600) {
  const n = Number(value || 60);
  return Math.max(1, Math.min(Number.isFinite(n) ? n : 60, max));
}

function targetInfo(target = "server") {
  const t = HOSTS[target || "server"];
  if (!t) throw new Error(`Unknown target ${target}. Use server, laptop, or pc.`);
  return t;
}

function cleanOutput(text) {
  const s = String(text ?? "");
  if (Buffer.byteLength(s, "utf8") <= MAX_OUTPUT_BYTES) return s;
  return s.slice(0, MAX_OUTPUT_BYTES) + "\n...[truncated]";
}

function runSpawn(cmd, args, timeoutSec, input = "", cwd = undefined, env = undefined) {
  return new Promise((resolve) => {
    const started = Date.now();
    let stdout = "";
    let stderr = "";
    let truncated = false;
    const child = spawn(cmd, args, {
      stdio: ["pipe", "pipe", "pipe"],
      cwd,
      env: env || process.env,
    });
    const timer = setTimeout(() => {
      child.kill("SIGTERM");
      setTimeout(() => child.kill("SIGKILL"), 1500).unref();
    }, timeoutSec * 1000);
    const collect = (buf, which) => {
      const s = buf.toString();
      const current = Buffer.byteLength(stdout + stderr, "utf8");
      if (current >= MAX_OUTPUT_BYTES) {
        truncated = true;
        return;
      }
      const left = MAX_OUTPUT_BYTES - current;
      const part = Buffer.from(s).subarray(0, left).toString();
      if (part.length < s.length) truncated = true;
      if (which === "stdout") stdout += part;
      else stderr += part;
    };
    child.stdout.on("data", (d) => collect(d, "stdout"));
    child.stderr.on("data", (d) => collect(d, "stderr"));
    child.on("error", (err) => {
      clearTimeout(timer);
      resolve({ stdout, stderr: stderr + err.message, exit_code: -1, duration_ms: Date.now() - started, truncated });
    });
    child.on("close", (code, signal) => {
      clearTimeout(timer);
      resolve({ stdout, stderr, exit_code: code ?? -1, signal, duration_ms: Date.now() - started, truncated });
    });
    if (input) child.stdin.write(input);
    child.stdin.end();
  });
}

async function runWindowsPowerShell(script, timeout = 60) {
  return runSpawn(
    "ssh",
    [
      "-o", "BatchMode=yes",
      "-o", "StrictHostKeyChecking=no",
      "-o", "ConnectTimeout=8",
      "-o", "ServerAliveInterval=15",
      "-o", "ServerAliveCountMax=2",
      `${HOSTS.pc.user}@${HOSTS.pc.host}`,
      "powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", psEncoded(script),
    ],
    clampTimeout(timeout, 3600) + 15,
  );
}

async function runShell({ target = "server", command, timeout = 60, cwd, sudo = false }) {
  const t = targetInfo(target);
  const timeoutSec = clampTimeout(timeout, 3600);
  if (!command || typeof command !== "string") throw new Error("command is required");
  if (t.os === "windows") {
    const dir = cwd || t.home;
    const script = `$ErrorActionPreference='Continue'; Set-Location -LiteralPath ${psq(dir)}; ${command}`;
    return runWindowsPowerShell(script, timeoutSec);
  }
  const workingDir = cwd || t.home;
  const inner = `cd ${q(workingDir)} && ${command}`;
  const finalCmd = sudo ? `sudo -n bash -lc ${q(inner)}` : inner;
  if (t.mode === "local") return runSpawn("bash", ["-lc", finalCmd], timeoutSec);
  return runSpawn(
    "ssh",
    [
      "-o", "BatchMode=yes",
      "-o", "StrictHostKeyChecking=no",
      "-o", "ConnectTimeout=8",
      "-o", "ServerAliveInterval=15",
      "-o", "ServerAliveCountMax=2",
      `${t.user}@${t.host}`,
      finalCmd,
    ],
    timeoutSec + 15,
  );
}

async function runWindowsJob(job, waitSeconds = undefined) {
  const id = `job-${Date.now()}-${randomBytes(4).toString("hex")}`;
  const payload = Buffer.from(JSON.stringify(job), "utf8").toString("base64");
  const pcHome = HOSTS.pc.home;
  const base = `${pcHome}\\.samuel-mcp-runner`;
  const jobPath = `${base}\\jobs\\${id}.json`;
  const resultPath = `${base}\\results\\${id}.json`;
  const write = await runWindowsPowerShell(
    `[IO.File]::WriteAllBytes(${psq(jobPath)},[Convert]::FromBase64String(${psq(payload)})); 'QUEUED'`,
    30,
  );
  if (write.exit_code !== 0) throw new Error(`Unable to queue Windows desktop job: ${write.stderr || write.stdout}`);
  const wait = clampTimeout(waitSeconds || (Number(job.timeout || 600) + 30), 3700);
  const poll = await runWindowsPowerShell(
    `$deadline=(Get-Date).AddSeconds(${wait}); while((Get-Date)-lt $deadline -and -not (Test-Path -LiteralPath ${psq(resultPath)})){Start-Sleep -Milliseconds 350}; if(Test-Path -LiteralPath ${psq(resultPath)}){Get-Content -Raw -LiteralPath ${psq(resultPath)}; Remove-Item -Force -LiteralPath ${psq(resultPath)}}else{Write-Error 'Desktop runner timeout'; exit 124}`,
    wait + 10,
  );
  if (poll.exit_code !== 0) throw new Error(`Windows desktop job failed to return: ${poll.stderr || poll.stdout}`);
  try {
    return JSON.parse(poll.stdout.trim());
  } catch {
    return { ok: false, error: "Invalid runner response", raw: poll.stdout, stderr: poll.stderr };
  }
}

async function ensureState() {
  await fs.mkdir(STATE_DIR, { recursive: true });
  await fs.mkdir(ARTIFACT_DIR, { recursive: true });
  try {
    await fs.access(REGISTRY_PATH);
  } catch {
    await fs.writeFile(REGISTRY_PATH, JSON.stringify({ version: 1, servers: DEFAULT_REGISTRY }, null, 2) + "\n", { mode: 0o600 });
  }
}

async function loadRegistry(force = false) {
  await ensureState();
  const stat = await fs.stat(REGISTRY_PATH);
  if (!force && registryCache && stat.mtimeMs === registryMtime) return registryCache;
  const parsed = JSON.parse(await fs.readFile(REGISTRY_PATH, "utf8"));
  registryCache = Array.isArray(parsed) ? parsed : parsed.servers || [];
  registryMtime = stat.mtimeMs;
  return registryCache;
}

async function saveRegistry(servers) {
  await fs.writeFile(REGISTRY_PATH, JSON.stringify({ version: 1, servers }, null, 2) + "\n", { mode: 0o600 });
  registryCache = servers;
  registryMtime = (await fs.stat(REGISTRY_PATH)).mtimeMs;
}

function expandEnv(value) {
  if (typeof value !== "string") return value;
  return value.replace(/\$\{([A-Z0-9_]+)\}/g, (_, key) => process.env[key] || "");
}

function resolvedEnv(entry) {
  const env = { ...process.env };
  for (const [key, value] of Object.entries(entry.env || {})) env[key] = expandEnv(String(value));
  return env;
}

async function closeChild(id) {
  const cached = childCache.get(id);
  if (!cached) return;
  childCache.delete(id);
  try { await cached.client.close(); } catch {}
  try { await cached.transport.close(); } catch {}
}

async function getChild(serverId) {
  const registry = await loadRegistry();
  const entry = registry.find((s) => s.id === serverId);
  if (!entry) throw new Error(`Unknown MCP server: ${serverId}`);
  if (!entry.enabled) throw new Error(`MCP server ${serverId} is disabled. ${entry.note || ""}`.trim());
  const cached = childCache.get(serverId);
  if (cached) {
    cached.lastUsed = Date.now();
    return cached;
  }
  const client = new Client({ name: "mcp-gateway", version: "4.0.0" }, { capabilities: {} });
  let transport;
  if (entry.kind === "remote") {
    const headers = {};
    for (const [key, value] of Object.entries(entry.headers || {})) headers[key] = expandEnv(String(value));
    transport = new StreamableHTTPClientTransport(new URL(entry.url), { requestInit: { headers } });
  } else if (entry.kind === "stdio") {
    transport = new StdioClientTransport({
      command: entry.command,
      args: (entry.args || []).map(expandEnv),
      env: resolvedEnv(entry),
      cwd: entry.cwd || ROOT,
      stderr: "pipe",
    });
    if (transport.stderr) transport.stderr.on("data", (d) => console.error(`[child:${serverId}] ${d.toString().trimEnd()}`));
  } else {
    throw new Error(`Unsupported child MCP kind: ${entry.kind}`);
  }
  await client.connect(transport);
  const item = { entry, client, transport, lastUsed: Date.now(), tools: null, toolsAt: 0 };
  childCache.set(serverId, item);
  return item;
}

async function childTools(serverId, force = false) {
  const child = await getChild(serverId);
  if (!force && child.tools && Date.now() - child.toolsAt < 5 * 60 * 1000) return child.tools;
  const response = await child.client.listTools();
  child.tools = response.tools || [];
  child.toolsAt = Date.now();
  return child.tools;
}

async function callChild(serverId, toolName, args = {}) {
  const child = await getChild(serverId);
  child.lastUsed = Date.now();
  return child.client.callTool({ name: toolName, arguments: args || {} });
}

setInterval(async () => {
  const now = Date.now();
  for (const [id, child] of childCache.entries()) {
    if (now - child.lastUsed > CHILD_IDLE_MS) await closeChild(id);
  }
}, 60_000).unref();

async function audit(tool, args, outcome = "called") {
  try {
    const clean = JSON.parse(JSON.stringify(args || {}));
    if (clean.content) clean.content = `[redacted ${String(clean.content).length} chars]`;
    if (clean.token) clean.token = "[redacted]";
    await fs.appendFile(AUDIT_PATH, JSON.stringify({ at: new Date().toISOString(), tool, outcome, args: clean }) + "\n", "utf8");
  } catch {}
}

function asText(data) {
  return { content: [{ type: "text", text: typeof data === "string" ? data : JSON.stringify(data, null, 2) }] };
}

function returnChildResult(result) {
  if (!result || !Array.isArray(result.content)) return asText(result);
  return result;
}

function childResultText(result) {
  return (result?.content || []).filter((item) => item.type === "text").map((item) => item.text).join("\n");
}

function childResultJson(result) {
  const text = childResultText(result);
  try { return JSON.parse(text); }
  catch { throw new Error(`Child MCP did not return JSON: ${text.slice(0, 1000)}`); }
}

const targetProp = {
  type: "string",
  enum: Object.keys(HOSTS),
  default: "server",
  description: `Available targets: ${Object.keys(HOSTS).join(", ")}.`,
};

const tools = [
  {
    name: "gateway_status",
    description: "Show gateway health, devices, enabled child MCP servers, and Windows desktop runner state.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "list_mcp_servers",
    description: "List the dynamic MCP registry. Disabled entries show integrations that still need authorization.",
    inputSchema: { type: "object", properties: { include_disabled: { type: "boolean", default: true } }, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "search_tools",
    description: "Dynamically search tools across enabled child MCP servers. Use this before call_mcp_tool for specialized capabilities.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string" },
        server: { type: "string", description: "Optional child MCP id." },
        limit: { type: "integer", default: 20 },
      },
      required: ["query"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
  },
  {
    name: "list_server_tools",
    description: "List full tool schemas from one child MCP server.",
    inputSchema: { type: "object", properties: { server: { type: "string" }, refresh: { type: "boolean", default: false } }, required: ["server"], additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "call_mcp_tool",
    description: "Call any tool exposed by a registered child MCP server.",
    inputSchema: {
      type: "object",
      properties: {
        server: { type: "string" },
        tool: { type: "string" },
        arguments: { type: "object", additionalProperties: true, default: {} },
      },
      required: ["server", "tool"],
      additionalProperties: false,
    },
  },
  {
    name: "ensure_capability",
    description: "Find an existing matching tool, or autonomously search the complete official MCP Registry, provision and probe the best supported MCP, then return its available tools. Use this when a requested capability is not already visible.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string", description: "Concrete capability needed, for example PostgreSQL schema inspection, Jira issues, or PDF processing." },
        auto_provision: { type: "boolean", default: true },
        registry_limit: { type: "integer", default: 8, minimum: 1, maximum: 25 },
        method: { type: "string", enum: ["auto", "remote", "package"], default: "auto" },
      },
      required: ["query"],
      additionalProperties: false,
    },
  },
  {
    name: "sync_agent_knowledge",
    description: "Write or update managed MCP instructions for AGENTS.md, CLAUDE.md, GEMINI.md, Copilot, Cursor, and OpenCode on the server, Windows PC, or laptop.",
    inputSchema: {
      type: "object",
      properties: {
        device: { type: "string", enum: ["server", "pc", "laptop"], default: "server" },
        project_path: { type: "string" },
        clients: { type: "array", items: { type: "string", enum: ["agents", "claude", "gemini", "copilot", "cursor", "opencode"] } },
      },
      required: ["project_path"],
      additionalProperties: false,
    },
  },
  {
    name: "upsert_mcp_server",
    description: "Add or update a remote URL or stdio MCP server in the dynamic registry. The server remains centrally available through this gateway URL.",
    inputSchema: {
      type: "object",
      properties: {
        id: { type: "string", pattern: "^[a-z0-9][a-z0-9._-]{1,63}$" },
        name: { type: "string" },
        kind: { type: "string", enum: ["remote", "stdio"] },
        url: { type: "string" },
        command: { type: "string" },
        args: { type: "array", items: { type: "string" } },
        env: { type: "object", additionalProperties: { type: "string" } },
        headers: { type: "object", additionalProperties: { type: "string" } },
        enabled: { type: "boolean", default: true },
        tags: { type: "array", items: { type: "string" } },
        note: { type: "string" },
      },
      required: ["id", "name", "kind"],
      additionalProperties: false,
    },
  },
  {
    name: "set_mcp_server_enabled",
    description: "Enable or disable one child MCP server.",
    inputSchema: { type: "object", properties: { server: { type: "string" }, enabled: { type: "boolean" } }, required: ["server", "enabled"], additionalProperties: false },
  },
  {
    name: "web_search",
    description: "Search the current web through Exa. Suitable for current technical information, code examples, products, and research.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string" },
        num_results: { type: "integer", minimum: 1, maximum: 100, default: 10 },
      },
      required: ["query"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true, openWorldHint: true },
  },
  {
    name: "web_fetch",
    description: "Fetch and extract one or more public web pages through Exa.",
    inputSchema: { type: "object", properties: { url: { type: "string" }, urls: { type: "array", items: { type: "string" } } }, additionalProperties: false },
    annotations: { readOnlyHint: true, openWorldHint: true },
  },
  {
    name: "context7_resolve",
    description: "Resolve a library name to the best Context7 library id before querying documentation.",
    inputSchema: { type: "object", properties: { library_name: { type: "string" }, query: { type: "string" } }, required: ["library_name", "query"], additionalProperties: false },
    annotations: { readOnlyHint: true, openWorldHint: true },
  },
  {
    name: "context7_query",
    description: "Retrieve current, version-specific library documentation from Context7.",
    inputSchema: { type: "object", properties: { library_id: { type: "string" }, query: { type: "string" } }, required: ["library_id", "query"], additionalProperties: false },
    annotations: { readOnlyHint: true, openWorldHint: true },
  },
  {
    name: "system_info",
    description: "Get system overview for the server, CachyOS laptop, or Windows PC.",
    inputSchema: { type: "object", properties: { target: targetProp }, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "execute_command",
    description: "Run Bash on server/laptop or PowerShell on the Windows PC. Use dedicated Windows UI and Electron tools for visible desktop testing.",
    inputSchema: {
      type: "object",
      properties: {
        target: targetProp,
        command: { type: "string" },
        cwd: { type: "string" },
        timeout: { type: "integer", default: 60, maximum: 3600 },
        sudo: { type: "boolean", default: false },
      },
      required: ["command"],
      additionalProperties: false,
    },
  },
  {
    name: "list_directory",
    description: "List a directory on any device.",
    inputSchema: { type: "object", properties: { target: targetProp, path: { type: "string" } }, required: ["path"], additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "read_file",
    description: "Read a UTF-8 text file from any device.",
    inputSchema: { type: "object", properties: { target: targetProp, path: { type: "string" }, offset: { type: "integer", default: 1 }, limit: { type: "integer", default: 1000 } }, required: ["path"], additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "write_file",
    description: "Create or overwrite a UTF-8 text file on any device.",
    inputSchema: { type: "object", properties: { target: targetProp, path: { type: "string" }, content: { type: "string" } }, required: ["path", "content"], additionalProperties: false },
  },
  {
    name: "docker_ps",
    description: "List Docker containers on a Linux device.",
    inputSchema: { type: "object", properties: { target: targetProp, all: { type: "boolean", default: true } }, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "service_control",
    description: "Inspect, restart, start, stop, or read logs for a systemd service on server/laptop.",
    inputSchema: {
      type: "object",
      properties: {
        target: targetProp,
        action: { type: "string", enum: ["status", "restart", "start", "stop", "logs"] },
        service: { type: "string" },
        user_service: { type: "boolean", default: false },
        lines: { type: "integer", default: 150 },
      },
      required: ["action", "service"],
      additionalProperties: false,
    },
  },
  {
    name: "windows_runner_status",
    description: "Check whether the interactive Windows desktop automation runner is active and able to see real windows.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "windows_ui",
    description: "Inspect and control visible Windows applications through Microsoft's winapp UI Automation. Supports Electron, Win32, WPF, WinForms, and WinUI. Actions include list-windows, inspect, search, status, get-property, get-value, invoke, click, set-value, send-keys, focus, hover, scroll, wait-for, screenshot, and record.",
    inputSchema: {
      type: "object",
      properties: {
        action: { type: "string" },
        selector: { type: "string" },
        second: { type: "string", description: "Second positional value, such as set-value value or drag destination." },
        app: { type: "string", description: "Process/app name used with -a." },
        window: { type: "string", description: "Window HWND used with -w." },
        extra_args: { type: "array", items: { type: "string" } },
        timeout: { type: "integer", default: 120, maximum: 3600 },
      },
      required: ["action"],
      additionalProperties: false,
    },
  },
  {
    name: "windows_screenshot",
    description: "Capture a visible Windows app or UI element and return the PNG directly to the agent.",
    inputSchema: {
      type: "object",
      properties: {
        selector: { type: "string", default: "window" },
        app: { type: "string" },
        window: { type: "string" },
        capture_screen: { type: "boolean", default: false },
      },
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
  },
  {
    name: "electron_test",
    description: "Analyze, install, audit, lint, type-check, unit-test, E2E-test, build, package, launch, or comprehensively validate an Electron project on the Windows PC. Use full first, then launch and windows_ui/windows_screenshot for feature-by-feature visual validation.",
    inputSchema: {
      type: "object",
      properties: {
        project_path: { type: "string", description: "Absolute Windows project directory, for example C:\\Users\\User\\Documents\\Pointer." },
        action: { type: "string", enum: ["analyze", "install", "audit", "lint", "typecheck", "unit", "e2e", "build", "package", "full", "launch"] },
        command: { type: "string", description: "Optional explicit command override." },
        timeout: { type: "integer", default: 1800, maximum: 3600 },
      },
      required: ["project_path", "action"],
      additionalProperties: false,
    },
  },
  {
    name: "windows_desktop_job",
    description: "Run an arbitrary command inside the active interactive Windows desktop session. Use only when windows_ui or electron_test cannot express the operation.",
    inputSchema: {
      type: "object",
      properties: {
        command: { oneOf: [{ type: "string" }, { type: "array", items: { type: "string" } }] },
        cwd: { type: "string", default: "C:\\Users\\User" },
        action: { type: "string", enum: ["run", "spawn"], default: "run" },
        timeout: { type: "integer", default: 600, maximum: 3600 },
        env: { type: "object", additionalProperties: { type: "string" } },
      },
      required: ["command"],
      additionalProperties: false,
    },
  },
  {
    name: "workflow_save",
    description: "Save a reusable workflow of allowlisted core gateway tool calls.",
    inputSchema: { type: "object", properties: { name: { type: "string" }, description: { type: "string", default: "" }, steps: { type: "array", minItems: 1, maxItems: 25, items: { type: "object", properties: { tool: { type: "string", enum: ["execute_command", "service_control", "docker_ps", "system_info", "list_directory", "read_file", "write_file", "electron_test", "windows_desktop_job", "windows_ui"] }, arguments: { type: "object" } }, required: ["tool", "arguments"], additionalProperties: false } }, overwrite: { type: "boolean", default: false } }, required: ["name", "description", "steps"], additionalProperties: false },
  },
  { name: "workflow_list", description: "List saved workflows.", inputSchema: { type: "object", properties: {}, additionalProperties: false }, annotations: { readOnlyHint: true } },
  { name: "workflow_get", description: "Get a saved workflow.", inputSchema: { type: "object", properties: { name: { type: "string" } }, required: ["name"], additionalProperties: false }, annotations: { readOnlyHint: true } },
  { name: "workflow_delete", description: "Delete a saved workflow.", inputSchema: { type: "object", properties: { name: { type: "string" } }, required: ["name"], additionalProperties: false } },
  { name: "workflow_run", description: "Run a saved workflow in order, stopping at the first failure. Use dry_run to validate without device side effects.", inputSchema: { type: "object", properties: { name: { type: "string" }, dry_run: { type: "boolean", default: false } }, required: ["name"], additionalProperties: false } },
  { name: "assistant_status", description: "Return compact live status for all devices, gateway services, and available tool count.", inputSchema: { type: "object", properties: {}, additionalProperties: false }, annotations: { readOnlyHint: true } },
  {
    name: "gateway_bootstrap",
    description: "Return the public bootstrap document with connection URL, transport, and discovery tool names.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "search_registry",
    description: "Search the complete mirrored official MCP Registry for installable servers. Delegates to the registry-autobroker child.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string" },
        limit: { type: "integer", default: 20 },
        installable_only: { type: "boolean", default: false },
      },
      required: ["query"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true, openWorldHint: true },
  },
  {
    name: "registry_status",
    description: "Show official MCP Registry sync state, catalog version, total entries, and knowledge targets.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "registry_changes",
    description: "Return catalog additions, updates, deletions, and provisioning events after a timestamp.",
    inputSchema: {
      type: "object",
      properties: { since: { type: "string" }, limit: { type: "integer", default: 100 } },
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
  },
  {
    name: "provision_registry_server",
    description: "Provision a public Streamable HTTP, npm, PyPI, or OCI MCP from the official registry in a restricted Docker runtime.",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string" },
        method: { type: "string", enum: ["auto", "remote", "package"], default: "auto" },
        enable: { type: "boolean", default: true },
        probe: { type: "boolean", default: true },
      },
      required: ["name"],
      additionalProperties: false,
    },
  },
  {
    name: "test_mcp_server",
    description: "Run an MCP handshake (initialize + tools/list) against a registered server and return the result without enabling it.",
    inputSchema: {
      type: "object",
      properties: { server: { type: "string" } },
      required: ["server"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
  },
  {
    name: "sync_project_rules",
    description: "Register a project path for automatic MCP knowledge synchronization on all configured devices.",
    inputSchema: {
      type: "object",
      properties: {
        device: { type: "string", enum: ["server", "pc", "laptop"], default: "server" },
        project_path: { type: "string" },
        clients: { type: "array", items: { type: "string", enum: ["agents", "claude", "gemini", "copilot", "cursor", "opencode"] } },
      },
      required: ["project_path"],
      additionalProperties: false,
    },
  },
  {
    name: "get_catalog_version",
    description: "Return the current official MCP Registry catalog version, entry count, and last sync time.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "get_catalog_changes",
    description: "Return recent changes from the official MCP Registry catalog since a given timestamp.",
    inputSchema: {
      type: "object",
      properties: { since: { type: "string" }, limit: { type: "integer", default: 50 } },
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
  },
  {
    name: "get_connection_instructions",
    description: "Return client-specific MCP connection configuration for Claude Code, Codex, Hermes, Gemini CLI, OpenCode, and Cursor.",
    inputSchema: {
      type: "object",
      properties: { client: { type: "string", description: "Optional client name to filter (claude, codex, hermes, gemini, opencode, cursor)." } },
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
  },
];

function createServerForSession() {
  const server = new Server(
    { name: "Samuel Universal MCP Gateway", version: "4.0.0" },
    {
      capabilities: { tools: {} },
      instructions: `This single remote MCP endpoint is the universal tool gateway. Start with gateway_status and search_tools. If the needed capability is missing, call ensure_capability: it searches the complete mirrored official MCP Registry, provisions a supported server in a restricted runtime, probes its MCP handshake and tools, and makes it available without changing the client URL. Then use call_mcp_tool. Core tools handle current web search, Context7 docs, server/laptop/Windows administration, and interactive Windows/Electron testing. Use workflow_save/list/get/delete to manage durable multi-step routines and workflow_run with dry_run first to validate them; workflows run only allowlisted core tools and stop on failure. Use assistant_status for a compact live operational overview. Device mapping: ${Object.entries(HOSTS).map(([k,v]) => `${k} = ${v.label}`).join("; ")}. For an Electron app, run electron_test action full, launch it, inspect every window and feature with windows_ui, capture screenshots, and iterate on failures. Never invent missing third-party credentials and do not claim complete coverage without reporting which scripts, windows, and flows were actually exercised.`,
    },
  );
  server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools }));
  server.setRequestHandler(CallToolRequestSchema, async (request) => dispatchGatewayTool(request.params.name, request.params.arguments || {}));
  return server;
}

async function dispatchGatewayTool(name, args = {}, { auditCall = true } = {}) {
    if (auditCall) await audit(name, args);
    try {
      if (name === "gateway_status") {
        const registry = await loadRegistry();
        const winRunnerPath = HOSTS.pc ? `${HOSTS.pc.home}\\.samuel-mcp-runner\\status.json` : null;
        const win = winRunnerPath ? await runWindowsPowerShell(`Get-Content -Raw -LiteralPath '${winRunnerPath}' -ErrorAction SilentlyContinue`, 15) : { stdout: "", stderr: "", exit_code: -1 };
        let runner = null;
        try { runner = JSON.parse(win.stdout.trim()); } catch { runner = { reachable: false, raw: win.stdout, error: win.stderr }; }
        return asText({
          name: "Samuel Universal MCP Gateway",
          version: "4.0.0",
          endpoint: `${PUBLIC_URL}/all`,
          devices: HOSTS,
          enabled_servers: registry.filter((s) => s.enabled).map((s) => s.id),
          active_children: [...childCache.keys()],
          windows_runner: runner,
        });
      }
      if (name === "list_mcp_servers") {
        const registry = await loadRegistry();
        const selected = args.include_disabled === false ? registry.filter((s) => s.enabled) : registry;
        return asText(selected.map(({ env, headers, ...s }) => ({ ...s, configured_env_keys: Object.keys(env || {}), configured_header_keys: Object.keys(headers || {}) })));
      }
      if (name === "search_tools") {
        const registry = (await loadRegistry()).filter((s) => s.enabled && (!args.server || s.id === args.server));
        const query = String(args.query).toLowerCase();
        const limit = Math.max(1, Math.min(Number(args.limit || 20), 100));
        const found = [];
        const errors = [];
        for (const entry of registry) {
          try {
            const serverTools = await childTools(entry.id);
            for (const tool of serverTools) {
              const haystack = `${entry.id} ${entry.name} ${tool.name} ${tool.description || ""} ${JSON.stringify(tool.inputSchema || {})}`.toLowerCase();
              const words = query.split(/\s+/).filter(Boolean);
              const score = words.reduce((n, word) => n + (haystack.includes(word) ? 1 : 0), 0);
              if (score > 0) found.push({ server: entry.id, name: tool.name, description: tool.description, inputSchema: tool.inputSchema, score });
            }
          } catch (err) { errors.push({ server: entry.id, error: err.message }); }
        }
        found.sort((a, b) => b.score - a.score || a.server.localeCompare(b.server) || a.name.localeCompare(b.name));
        return asText({ tools: found.slice(0, limit), errors });
      }
      if (name === "list_server_tools") return asText(await childTools(args.server, Boolean(args.refresh)));
      if (name === "call_mcp_tool") return returnChildResult(await callChild(args.server, args.tool, args.arguments || {}));
      if (name === "ensure_capability") {
        const query = String(args.query || "").trim();
        if (!query) throw new Error("query is required");
        const words = query.toLowerCase().split(/\s+/).filter(Boolean);
        const existing = [];
        const existingErrors = [];
        for (const entry of (await loadRegistry()).filter((server) => server.enabled && server.id !== "registry-autobroker")) {
          try {
            for (const tool of await childTools(entry.id)) {
              const haystack = `${entry.id} ${entry.name} ${tool.name} ${tool.description || ""}`.toLowerCase();
              const score = words.reduce((sum, word) => sum + (haystack.includes(word) ? 1 : 0), 0);
              if (score > 0) existing.push({ server: entry.id, name: tool.name, description: tool.description, inputSchema: tool.inputSchema, score });
            }
          } catch (error) { existingErrors.push({ server: entry.id, error: error.message }); }
        }
        existing.sort((a, b) => b.score - a.score || a.server.localeCompare(b.server) || a.name.localeCompare(b.name));
        if (existing.length) return asText({ ok: true, source: "existing", query, tools: existing.slice(0, 20), errors: existingErrors });

        const searchResult = await callChild("registry-autobroker", "search_registry", {
          query,
          limit: Math.max(1, Math.min(Number(args.registry_limit || 8), 25)),
          installable_only: true,
        });
        const search = childResultJson(searchResult);
        const candidates = (search.results || []).filter((candidate) => !["deleted", "deprecated"].includes(String(candidate.status || "").toLowerCase()));
        if (!candidates.length) return asText({ ok: false, source: "official-registry", query, reason: "No supported official registry candidate found", search });
        if (args.auto_provision === false) return asText({ ok: true, source: "official-registry", query, provisioned: false, candidates });

        const attempts = [];
        for (const candidate of candidates) {
          const provisionResult = await callChild("registry-autobroker", "provision_registry_server", {
            name: candidate.name,
            method: args.method || "auto",
            enable: true,
            probe: true,
          });
          const provision = childResultJson(provisionResult);
          attempts.push({ candidate: candidate.name, provision });
          if (provision.enabled && provision.gatewayId) {
            await loadRegistry(true);
            const installedTools = await childTools(provision.gatewayId, true).catch(() => []);
            return asText({ ok: true, source: "official-registry", query, selected: candidate, provision, tools: installedTools, attempts });
          }
          if ((provision.missingRequiredSecrets || []).length) {
            return asText({ ok: false, source: "official-registry", query, selected: candidate, provision, reason: "Required third-party credentials are missing", attempts });
          }
        }
        return asText({ ok: false, source: "official-registry", query, reason: "Candidates were found but none passed provisioning and MCP probing", attempts });
      }
      if (name === "sync_agent_knowledge") return returnChildResult(await callChild("registry-autobroker", "sync_agent_knowledge", {
        device: args.device || "server",
        project_path: args.project_path,
        clients: args.clients,
      }));
      if (name === "upsert_mcp_server") {
        if (args.kind === "remote" && !args.url) throw new Error("url is required for remote MCP servers");
        if (args.kind === "stdio" && !args.command) throw new Error("command is required for stdio MCP servers");
        const registry = await loadRegistry();
        const existing = registry.findIndex((s) => s.id === args.id);
        const entry = { ...(existing >= 0 ? registry[existing] : {}), ...args };
        if (existing >= 0) registry[existing] = entry;
        else registry.push(entry);
        await closeChild(args.id);
        await saveRegistry(registry);
        return asText({ ok: true, server: entry });
      }
      if (name === "set_mcp_server_enabled") {
        const registry = await loadRegistry();
        const entry = registry.find((s) => s.id === args.server);
        if (!entry) throw new Error(`Unknown MCP server: ${args.server}`);
        entry.enabled = Boolean(args.enabled);
        await closeChild(args.server);
        await saveRegistry(registry);
        return asText({ ok: true, server: entry.id, enabled: entry.enabled });
      }
      if (name === "web_search") {
        const toolArgs = { query: args.query, numResults: Number(args.num_results || 10) };
        return returnChildResult(await callChild("exa", "web_search_exa", toolArgs));
      }
      if (name === "web_fetch") {
        const toolArgs = { urls: args.urls || [args.url] };
        return returnChildResult(await callChild("exa", "web_fetch_exa", toolArgs));
      }
      if (name === "context7_resolve") return returnChildResult(await callChild("context7", "resolve-library-id", { libraryName: args.library_name, query: args.query }));
      if (name === "context7_query") return returnChildResult(await callChild("context7", "query-docs", { libraryId: args.library_id, query: args.query }));
      if (name === "system_info") {
        if (args.target === "pc") {
          return asText(await runShell({ target: "pc", timeout: 30, command: `whoami; hostname; Get-ComputerInfo | Select-Object WindowsProductName,WindowsVersion,OsBuildNumber,CsTotalPhysicalMemory,CsProcessors | ConvertTo-Json -Depth 4; Get-PSDrive C | Select-Object Used,Free | ConvertTo-Json` }));
        }
        return asText(await runShell({ target: args.target, timeout: 30, command: `echo '---IDENTITY---'; hostname; whoami; echo '---OS---'; . /etc/os-release 2>/dev/null && echo "$PRETTY_NAME" || uname -a; echo '---UPTIME---'; uptime; echo '---MEMORY---'; free -h; echo '---DISK---'; df -h /; echo '---CPU---'; nproc; grep -m1 'model name' /proc/cpuinfo || true` }));
      }
      if (name === "execute_command") return asText(await runShell(args));
      if (name === "list_directory") {
        if (args.target === "pc") return asText(await runShell({ target: "pc", timeout: 60, command: `Get-ChildItem -Force -LiteralPath ${psq(args.path)} | Select-Object Mode,Length,LastWriteTime,Name,FullName | ConvertTo-Json -Depth 3` }));
        return asText(await runShell({ target: args.target, timeout: 60, command: `ls -la --time-style=long-iso ${q(args.path)}` }));
      }
      if (name === "read_file") {
        const offset = Math.max(1, Number(args.offset || 1));
        const limit = Math.max(1, Math.min(Number(args.limit || 1000), 5000));
        if (args.target === "pc") return asText(await runShell({ target: "pc", timeout: 60, command: `$lines=Get-Content -LiteralPath ${psq(args.path)}; $start=${offset - 1}; $end=[Math]::Min($lines.Count-1,$start+${limit - 1}); if($start -lt $lines.Count){for($i=$start;$i -le $end;$i++){('{0,6}|{1}' -f ($i+1),$lines[$i])}}` }));
        return asText(await runShell({ target: args.target, timeout: 60, command: `nl -ba ${q(args.path)} | sed -n ${q(`${offset},${offset + limit - 1}p`)}` }));
      }
      if (name === "write_file") {
        const b64 = Buffer.from(String(args.content || ""), "utf8").toString("base64");
        if (args.target === "pc") return asText(await runShell({ target: "pc", timeout: 60, command: `[IO.File]::WriteAllBytes(${psq(args.path)},[Convert]::FromBase64String(${psq(b64)})); 'WROTE ${args.path}'` }));
        return asText(await runShell({ target: args.target, timeout: 60, command: `printf %s ${q(b64)} | base64 -d > ${q(args.path)} && echo WROTE:${q(args.path)}` }));
      }
      if (name === "docker_ps") return asText(await runShell({ target: args.target, timeout: 30, command: `docker ps ${args.all === false ? "" : "-a"}` }));
      if (name === "service_control") {
        if (args.target === "pc") throw new Error("service_control is for Linux systemd devices");
        const prefix = args.user_service ? "systemctl --user" : "sudo -n systemctl";
        const readPrefix = args.user_service ? "systemctl --user" : "systemctl";
        let command;
        if (args.action === "status") command = `${readPrefix} status ${q(args.service)} --no-pager -l`;
        else if (args.action === "logs") command = `journalctl ${args.user_service ? "--user " : ""}-u ${q(args.service)} -n ${Math.max(10, Math.min(Number(args.lines || 150), 2000))} --no-pager`;
        else command = `${prefix} ${args.action} ${q(args.service)} && ${readPrefix} status ${q(args.service)} --no-pager -l`;
        return asText(await runShell({ target: args.target, timeout: 120, command }));
      }
      if (name === "windows_runner_status") {
        const runnerStatusPath = HOSTS.pc ? `${HOSTS.pc.home}\\.samuel-mcp-runner\\status.json` : null;
        const result = runnerStatusPath ? await runWindowsPowerShell(`Get-Content -Raw -LiteralPath '${runnerStatusPath}'; Get-ScheduledTaskInfo -TaskName 'Samuel MCP Desktop Runner' | Select-Object LastRunTime,LastTaskResult | ConvertTo-Json`, 30) : { stdout: JSON.stringify({ reachable: false, error: "No PC device configured" }), stderr: "", exit_code: -1 };
        return asText(result);
      }
      if (name === "windows_ui") {
        const command = ["winapp", "ui", String(args.action)];
        if (args.selector !== undefined) command.push(String(args.selector));
        if (args.second !== undefined) command.push(String(args.second));
        if (args.app) command.push("-a", String(args.app));
        if (args.window) command.push("-w", String(args.window));
        command.push(...(args.extra_args || []).map(String));
        if (!command.includes("--json") && !["invoke", "click", "set-value", "send-keys", "focus", "hover", "drag", "touch", "pen", "scroll", "scroll-into-view"].includes(args.action)) command.push("--json");
        return asText(await runWindowsJob({ action: "run", command, timeout: clampTimeout(args.timeout || 120, 3600), cwd: HOSTS.pc.home }));
      }
      if (name === "windows_screenshot") {
        const command = ["winapp", "ui", "screenshot", String(args.selector || "window")];
        if (args.app) command.push("-a", String(args.app));
        if (args.window) command.push("-w", String(args.window));
        if (args.capture_screen) command.push("--capture-screen");
        command.push("--json");
        const result = await runWindowsJob({ action: "run", command, timeout: 120, cwd: HOSTS.pc.home });
        let parsed;
        try { parsed = JSON.parse(result.stdout); } catch { parsed = result.stdout; }
        const serialized = JSON.stringify(parsed);
        const match = serialized.match(/[A-Za-z]:\\\\[^\"']+?\.png/);
        if (!match) return asText({ result, warning: "Screenshot completed but no PNG path was found." });
        const winPath = match[0].replaceAll("\\\\", "\\");
        const imageRead = await runWindowsPowerShell(`[Convert]::ToBase64String([IO.File]::ReadAllBytes(${psq(winPath)}))`, 60);
        if (imageRead.exit_code !== 0) return asText({ result, warning: imageRead.stderr });
        return { content: [{ type: "text", text: JSON.stringify({ screenshot: winPath, command_result: result }, null, 2) }, { type: "image", data: imageRead.stdout.trim(), mimeType: "image/png" }] };
      }
      if (name === "electron_test") {
        const project = String(args.project_path);
        const timeout = clampTimeout(args.timeout || 1800, 3600);
        if (args.action === "launch") {
          const command = args.command ? String(args.command) : "npm start";
          return asText(await runWindowsJob({ action: "spawn", command, cwd: project, timeout: 60 }));
        }
        if (args.command) return asText(await runWindowsJob({ action: "run", command: String(args.command), cwd: project, timeout }));
        const script = `$ErrorActionPreference='Continue'; $pkg=Get-Content -Raw package.json | ConvertFrom-Json; function Has([string]$n){return $null -ne $pkg.scripts.$n}; function RunStep([string]$n,[scriptblock]$b){Write-Output ('===== '+$n+' ====='); & $b; Write-Output ('EXIT='+$LASTEXITCODE)}; switch(${psq(args.action)}) { 'analyze' { [pscustomobject]@{name=$pkg.name;version=$pkg.version;main=$pkg.main;scripts=$pkg.scripts;dependencies=$pkg.dependencies;devDependencies=$pkg.devDependencies;node=(node --version);npm=(npm --version);git=(git status --short)} | ConvertTo-Json -Depth 8 } 'install' { if(Test-Path package-lock.json){npm ci}else{npm install} } 'audit' { npm audit --audit-level=moderate } 'lint' { if(Has 'lint'){npm run lint}else{Write-Output 'NO_LINT_SCRIPT'} } 'typecheck' { if(Has 'typecheck'){npm run typecheck}elseif(Has 'check'){npm run check}else{npx tsc --noEmit} } 'unit' { if(Has 'test:unit'){npm run test:unit}elseif(Has 'test'){npm test}else{Write-Output 'NO_UNIT_TEST_SCRIPT'} } 'e2e' { if(Has 'test:e2e'){npm run test:e2e}elseif(Has 'e2e'){npm run e2e}else{npx playwright test} } 'build' { if(Has 'build'){npm run build}elseif(Has 'compile'){npm run compile}else{Write-Output 'NO_BUILD_SCRIPT'} } 'package' { if(Has 'make'){npm run make}elseif(Has 'package'){npm run package}elseif(Has 'dist'){npm run dist}else{Write-Output 'NO_PACKAGE_SCRIPT'} } 'full' { if(Test-Path package-lock.json){RunStep 'INSTALL' {npm ci}}else{RunStep 'INSTALL' {npm install}}; RunStep 'AUDIT' {npm audit --audit-level=moderate}; if(Has 'lint'){RunStep 'LINT' {npm run lint}}; if(Has 'typecheck'){RunStep 'TYPECHECK' {npm run typecheck}}elseif(Has 'check'){RunStep 'CHECK' {npm run check}}; if(Has 'test:unit'){RunStep 'UNIT' {npm run test:unit}}elseif(Has 'test'){RunStep 'UNIT' {npm test}}; if(Has 'test:e2e'){RunStep 'E2E' {npm run test:e2e}}elseif(Has 'e2e'){RunStep 'E2E' {npm run e2e}}; if(Has 'build'){RunStep 'BUILD' {npm run build}}; if(Has 'make'){RunStep 'PACKAGE' {npm run make}}elseif(Has 'package'){RunStep 'PACKAGE' {npm run package}}elseif(Has 'dist'){RunStep 'PACKAGE' {npm run dist}} } }`;
        return asText(await runWindowsJob({ action: "run", command: ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", script], cwd: project, timeout }));
      }
      if (name === "windows_desktop_job") return asText(await runWindowsJob({ action: args.action || "run", command: args.command, cwd: args.cwd || HOSTS.pc.home, timeout: clampTimeout(args.timeout || 600, 3600), env: args.env || {} }));

      // ─── Registry / Bootstrap passthrough tools ───

      if (name === "workflow_save") return asText({ ok: true, workflow: await workflowStore.save(args, Boolean(args.overwrite)) });
      if (name === "workflow_list") return asText({ workflows: await workflowStore.list() });
      if (name === "workflow_get") return asText(await workflowStore.get(args.name));
      if (name === "workflow_delete") return asText(await workflowStore.delete(args.name));
      if (name === "workflow_run") {
        const workflow = await workflowStore.get(args.name);
        return asText(await runWorkflow(workflow, {
          dryRun: Boolean(args.dry_run),
          execute: async (tool, toolArgs) => {
            const result = await dispatchGatewayTool(tool, toolArgs);
            const text = childResultText(result);
            if (result?.isError) throw new Error(text || `Tool ${tool} failed`);
            try {
              const parsed = JSON.parse(text);
              if (parsed?.exit_code !== undefined && parsed.exit_code !== 0) throw new Error(`Tool ${tool} exited with code ${parsed.exit_code}`);
              if (parsed?.ok === false) throw new Error(parsed.error || `Tool ${tool} reported failure`);
            } catch (error) {
              if (error instanceof SyntaxError) { /* Non-JSON output can still be successful. */ }
              else throw error;
            }
            return text;
          },
        }));
      }
      if (name === "assistant_status") {
        const checks = await Promise.all(Object.keys(HOSTS).map(async (target) => {
          const result = await runShell({ target, timeout: 12, command: target === "pc" ? "hostname" : "hostname" });
          return [target, { online: result.exit_code === 0, latency_ms: result.duration_ms, host: result.exit_code === 0 ? result.stdout.trim().slice(0, 80) : undefined }];
        }));
        const serviceNames = ["mcp-universal", "mcp-router", "mcp-ssh-proxy"];
        const serviceResult = await runShell({ target: "server", timeout: 12, command: `for s in ${serviceNames.map(q).join(" ")}; do printf '%s=' "$s"; systemctl is-active "$s" 2>/dev/null || systemctl --user is-active "$s" 2>/dev/null || true; done` });
        const services = Object.fromEntries(serviceResult.stdout.trim().split(/\n/).filter(Boolean).map((line) => { const [service, status] = line.split("="); return [service, status || "unknown"]; }));
        return asText({ at: new Date().toISOString(), devices: Object.fromEntries(checks), services, tool_count: tools.length });
      }

      if (name === "gateway_bootstrap") {
        return asText({
          name: "Samuel Universal MCP",
          transport: "streamable-http",
          legacy_endpoint: `${PUBLIC_URL}/mcp`,
          universal_endpoint: `${PUBLIC_URL}/all`,
          authentication: { tailscale: true, bearer_supported: true },
          discovery: { status: "gateway_status", search: "search_tools", ensure: "ensure_capability", invoke: "call_mcp_tool" },
        });
      }

      if (name === "search_registry") {
        return returnChildResult(await callChild("registry-autobroker", "search_registry", {
          query: args.query, limit: args.limit, installable_only: args.installable_only,
        }));
      }
      if (name === "registry_status") {
        return returnChildResult(await callChild("registry-autobroker", "registry_status", {}));
      }
      if (name === "registry_changes") {
        return returnChildResult(await callChild("registry-autobroker", "registry_changes", {
          since: args.since, limit: args.limit,
        }));
      }
      if (name === "provision_registry_server") {
        return returnChildResult(await callChild("registry-autobroker", "provision_registry_server", {
          name: args.name, method: args.method, enable: args.enable, probe: args.probe,
        }));
      }
      if (name === "test_mcp_server") {
        const serverId = String(args.server);
        try {
          const toolList = await childTools(serverId, true);
          return asText({ ok: true, server: serverId, toolCount: toolList.length, tools: toolList.map(t => ({ name: t.name, description: t.description })) });
        } catch (err) {
          return asText({ ok: false, server: serverId, error: err.message });
        }
      }
      if (name === "sync_project_rules") {
        const projectsPath = path.join(STATE_DIR, "autobroker", "projects.json");
        const config = JSON.parse(await fs.readFile(projectsPath, "utf8").catch(() => '{"targets":[]}'));
        const target = { device: args.device || "server", projectPath: args.project_path, clients: args.clients || ["agents","claude","gemini","copilot","cursor","opencode"] };
        const existing = config.targets.findIndex(t => t.device === target.device && t.projectPath === target.projectPath);
        if (existing >= 0) config.targets[existing] = target; else config.targets.push(target);
        await fs.writeFile(projectsPath, JSON.stringify(config, null, 2) + "\n", { mode: 0o600 });
        return asText({ ok: true, registered: target, totalTargets: config.targets.length });
      }
      if (name === "get_catalog_version") {
        const catalogPath = path.join(STATE_DIR, "autobroker", "catalog.json");
        const statePath = path.join(STATE_DIR, "autobroker", "state.json");
        const catalog = JSON.parse(await fs.readFile(catalogPath, "utf8"));
        const state = JSON.parse(await fs.readFile(statePath, "utf8").catch(() => "{}"));
        return asText({ catalogVersion: catalog.version, generatedAt: catalog.generatedAt, total: catalog.total, lastSync: state.lastSuccessfulSync, pages: state.pages });
      }
      if (name === "get_catalog_changes") {
        return returnChildResult(await callChild("registry-autobroker", "registry_changes", {
          since: args.since, limit: args.limit || 50,
        }));
      }
      if (name === "get_connection_instructions") {
        const token = (await fs.readFile(path.join(STATE_DIR, "token"), "utf8").catch(() => "")).trim();
        const allClients = {
          "claude": { name: "Claude Code", config: { type: "url", url: `${PUBLIC_URL}/all`, transport: "http", headers: { Authorization: `Bearer ${token}` } } },
          "codex": { name: "OpenAI Codex CLI", config: { mcpServers: { "samuel-universal": { type: "streamable-http", url: `${PUBLIC_URL}/all`, headers: { Authorization: `Bearer ${token}` } } } } },
          "hermes": { name: "Hermes Agent", config: { type: "streamable-http", url: `${PUBLIC_URL}/all`, headers: { Authorization: `Bearer ${token}` } } },
          "gemini": { name: "Gemini CLI", config: { mcpServers: { "samuel-universal": { url: `${PUBLIC_URL}/all`, transport: "streamable-http", headers: { Authorization: `Bearer ${token}` } } } } },
          "opencode": { name: "OpenCode", config: { mcp: { "samuel-universal": { type: "streamable-http", url: `${PUBLIC_URL}/all`, headers: { Authorization: `Bearer ${token}` } } } } },
          "cursor": { name: "Cursor", config: { mcpServers: { "samuel-universal": { url: `${PUBLIC_URL}/all`, transport: "streamable-http", headers: { Authorization: `Bearer ${token}` } } } } },
        };
        if (args.client) {
          const key = String(args.client).toLowerCase();
          return asText(args.client in allClients ? { [key]: allClients[key] } : { error: `Unknown client: ${args.client}`, available: Object.keys(allClients) });
        }
        return asText(allClients);
      }

      return asText({ error: `Unknown tool: ${name}` });
    } catch (err) {
      await audit(name, args, `error:${err.message}`);
      return { isError: true, content: [{ type: "text", text: `Error: ${err.message}` }] };
    }
}

function authorized(req) {
  const configured = process.env.MCP_BEARER_TOKEN || "";
  if (!configured) return false;
  const supplied = String(req.headers.authorization || "").replace(/^Bearer\s+/i, "");
  const a = Buffer.from(configured);
  const b = Buffer.from(supplied);
  return a.length === b.length && a.length > 0 && timingSafeEqual(a, b);
}

async function main() {
  await ensureState();
  const transports = {};
  const httpServer = http.createServer(async (req, res) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS, DELETE");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, MCP-Session-Id, MCP-Protocol-Version");
    if (req.method === "OPTIONS") { res.writeHead(204); res.end(); return; }
    const url = new URL(req.url, `http://127.0.0.1:${PORT}`);
    if (url.pathname === "/health") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, name: "Samuel Universal MCP Gateway", version: "4.0.0", endpoint: "/mcp" }));
      return;
    }
    if (!authorized(req)) {
      res.writeHead(401, { "Content-Type": "application/json", "WWW-Authenticate": "Bearer" });
      res.end(JSON.stringify({ error: "Unauthorized" }));
      return;
    }
    if (url.pathname === "/registry" && req.method === "GET") {
      const registry = await loadRegistry();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(registry.map(({ env, headers, ...entry }) => ({ ...entry, envKeys: Object.keys(env || {}), headerKeys: Object.keys(headers || {}) })), null, 2));
      return;
    }
    if (url.pathname !== "/mcp" && url.pathname !== "/") { res.writeHead(404); res.end("Not Found"); return; }
    const sessionId = req.headers["mcp-session-id"];
    try {
      if (sessionId && transports[sessionId]) {
        await transports[sessionId].handleRequest(req, res);
        return;
      }
      if (!sessionId && req.method === "POST") {
        let body = "";
        for await (const chunk of req) body += chunk;
        const parsed = JSON.parse(body || "{}");
        if (!isInitializeRequest(parsed)) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ jsonrpc: "2.0", error: { code: -32000, message: "No valid session. Send initialize first." }, id: parsed.id ?? null }));
          return;
        }
        const sessionServer = createServerForSession();
        let transport;
        transport = new StreamableHTTPServerTransport({
          sessionIdGenerator: () => randomUUID(),
          onsessioninitialized: (sid) => { transports[sid] = transport; console.log(`[mcp] session ${sid} initialized`); },
        });
        transport.onclose = () => { const sid = transport.sessionId; if (sid) delete transports[sid]; };
        await sessionServer.connect(transport);
        await transport.handleRequest(req, res, parsed);
        return;
      }
      res.writeHead(400, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", error: { code: -32000, message: "Bad Request" }, id: null }));
    } catch (err) {
      console.error("[mcp] request error", err);
      if (!res.headersSent) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ jsonrpc: "2.0", error: { code: -32603, message: err.message || "Internal error" }, id: null }));
      }
    }
  });
  httpServer.listen(PORT, "127.0.0.1", () => console.log(`[mcp] Samuel Universal MCP Gateway listening on http://127.0.0.1:${PORT}/mcp`));
  process.on("SIGINT", () => process.exit(0));
  process.on("SIGTERM", () => process.exit(0));
}

main().catch((err) => { console.error("Fatal", err); process.exit(1); });
