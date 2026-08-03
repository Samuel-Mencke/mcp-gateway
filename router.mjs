import fs from 'node:fs/promises';
import http from 'node:http';
import crypto from 'node:crypto';
import os from 'node:os';
import path from 'node:path';

const PORT = Number.parseInt(process.env.MCP_ROUTER_PORT || '8798', 10);
const LEGACY = { host: '127.0.0.1', port: Number.parseInt(process.env.MCP_LEGACY_PORT || '8787', 10) };
const UNIVERSAL = { host: '127.0.0.1', port: Number.parseInt(process.env.MCP_UNIVERSAL_PORT || '8799', 10) };
const STATE_DIR = process.env.MCP_STATE_DIR || path.join(os.homedir(), '.mcp-gateway');
const CATALOG = path.join(STATE_DIR, 'autobroker', 'catalog.json');
const STATE = path.join(STATE_DIR, 'autobroker', 'state.json');
const TOKEN_FILE = path.join(STATE_DIR, 'token');
const ISSUER = process.env.MCP_PUBLIC_URL || `http://localhost:${PORT}`;
const TOKEN_USER = process.env.MCP_TOKEN_USER || os.userInfo().username;
const TOKEN_HOST = process.env.MCP_TOKEN_HOST || os.hostname();

// ─── OAuth2 PKCE In-Memory Store ───
// Stores code_verifier + state per authorization request
const authCodes = new Map(); // code → { code_challenge, code_challenge_method, redirect_uri, state, client_id, code_verifier_pending }
const CODE_TTL_MS = 5 * 60 * 1000; // 5 minutes

const bootstrap = {
  name: 'MCP Universal Gateway',
  version: '2.0.0',
  setup_url: ISSUER,
  transport: 'streamable-http',
  legacy_endpoint: `${ISSUER}/mcp`,
  universal_endpoint: `${ISSUER}/all`,
  catalog_url: `${ISSUER}/catalog`,
  client_config_url: `${ISSUER}/client-config`,
  recommended_mcp_url: `${ISSUER}/all`,
  legacy_mcp_url: `${ISSUER}/mcp`,
  authentication: {
    tailscale: true,
    bearer_supported: true,
    type: 'bearer',
    token_source_for_tailscale_agents: `ssh ${TOKEN_USER}@${TOKEN_HOST} cat ${TOKEN_FILE}`,
    header: 'Authorization: Bearer ***',
    warning: 'Never print or commit the token. Read it directly over Tailscale SSH and store it in the client secret or environment mechanism.'
  },
  discovery: {
    status: 'gateway_status',
    bootstrap: 'gateway_bootstrap',
    search: 'search_tools',
    ensure: 'ensure_capability',
    invoke: 'call_mcp_tool',
    server_list: 'list_mcp_servers',
    list_server_tools: 'list_server_tools',
    registry_status: 'registry_status',
    search_registry: 'search_registry',
    registry_changes: 'registry_changes',
    provision_registry_server: 'provision_registry_server',
    test_mcp_server: 'test_mcp_server',
    sync_agent_knowledge: 'sync_agent_knowledge',
    sync_project_rules: 'sync_project_rules',
    get_catalog_version: 'get_catalog_version',
    get_connection_instructions: 'get_connection_instructions'
  },
  devices: Object.fromEntries(Object.entries({
    server: 'Local server (local execution)',
    laptop: 'Linux laptop over SSH/Tailscale',
    pc: 'Windows desktop over SSH/Tailscale with interactive Windows/Electron automation'
  }).filter(([k]) => k === 'server')), // Only 'server' by default; router doesn't know HOSTS
  autonomous_setup: [
    `Read this bootstrap document from ${ISSUER}/`,
    `Read the bearer token over Tailscale SSH: ssh ${TOKEN_USER}@${TOKEN_HOST} cat ${TOKEN_FILE}`,
    `Add ${ISSUER}/all as a Streamable HTTP MCP server with the Authorization header`,
    'Call gateway_status, then search_tools for the task at hand',
    'If a capability is missing, call ensure_capability — it searches the full official MCP Registry and provisions in a restricted Docker runtime',
    'Use sync_agent_knowledge to add current gateway instructions to the active project'
  ],
  security: {
    dynamic_isolation: 'npm, PyPI, and OCI MCPs run in restricted Docker containers (read-only root, no caps, no host mounts, 1 CPU, 768MB RAM, PID limit, blocked private/Tailscale egress)',
    quarantine_states: ['discovered', 'probing', 'needs_auth', 'healthy', 'trusted', 'disabled', 'deprecated', 'blocked'],
    rule: 'Admin, SSH, Windows, and write tools are never delegated to untrusted child MCPs'
  }
};

function json(res, status, body, headers = {}) {
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'access-control-allow-origin': '*',
    ...headers
  });
  res.end(JSON.stringify(body, null, 2));
}

async function readJson(file, fallback) {
  try { return JSON.parse(await fs.readFile(file, 'utf8')); }
  catch { return fallback; }
}

async function readToken() {
  try { return (await fs.readFile(TOKEN_FILE, 'utf8')).trim(); }
  catch { return ''; }
}

function proxy(req, res, target, rewrittenPath) {
  const headers = { ...req.headers, host: `${target.host}:${target.port}` };
  const upstream = http.request({
    hostname: target.host,
    port: target.port,
    method: req.method,
    path: rewrittenPath,
    headers
  }, upstreamRes => {
    const contentType = (upstreamRes.headers['content-type'] || '').toLowerCase();
    const isSSE = contentType.includes('text/event-stream');
    res.writeHead(upstreamRes.statusCode || 502, upstreamRes.headers);

    if (isSSE) {
      // SSE keepalive: inject comment frames every 15s to prevent idle timeout
      const PING = ': ping\n\n';
      let pingTimer = setInterval(() => {
        try { res.write(PING); } catch { clearInterval(pingTimer); }
      }, 15000);
      const cleanup = () => clearInterval(pingTimer);
      res.on('close', cleanup);
      res.on('error', cleanup);
      upstreamRes.on('end', cleanup);
      upstreamRes.on('error', cleanup);
    }

    upstreamRes.pipe(res);
  });
  upstream.on('error', err => {
    if (!res.headersSent) res.writeHead(502, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'upstream_unavailable', message: err.message }));
  });
  req.pipe(upstream);
}

// ─── OAuth2 Helpers ───

function base64UrlEncode(buf) {
  return Buffer.from(buf).toString('base64url');
}

async function verifyPkce(codeVerifier, codeChallenge, method) {
  if (method === 'S256') {
    const hash = crypto.createHash('sha256').update(codeVerifier).digest();
    return base64UrlEncode(hash) === codeChallenge;
  }
  // plain
  return codeVerifier === codeChallenge;
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);

  // CORS preflight
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'access-control-allow-origin': '*',
      'access-control-allow-methods': 'GET,POST,OPTIONS,DELETE',
      'access-control-allow-headers': 'Content-Type,Authorization,MCP-Session-Id,MCP-Protocol-Version'
    });
    res.end();
    return;
  }

  // ─── OAuth2 Endpoints (no auth required) ───

  // OpenID Connect / OAuth2 well-known discovery
  if (url.pathname === '/.well-known/openid-configuration') {
    json(res, 200, {
      issuer: ISSUER,
      authorization_endpoint: `${ISSUER}/authorize`,
      token_endpoint: `${ISSUER}/token`,
      registration_endpoint: `${ISSUER}/register`,
      jwks_uri: `${ISSUER}/.well-known/jwks.json`,
      scopes_supported: ['openid', 'mcp:tools'],
      response_types_supported: ['code'],
      grant_types_supported: ['authorization_code'],
      subject_types_supported: ['public'],
      id_token_signing_alg_values_supported: ['none'],
      token_endpoint_auth_methods_supported: ['none'],
      code_challenge_methods_supported: ['S256', 'plain'],
      require_pushed_authorization_requests: false
    });
    return;
  }

  // JWKS (empty since we don't sign tokens — opaque bearer token)
  if (url.pathname === '/.well-known/jwks.json') {
    json(res, 200, { keys: [] });
    return;
  }

  // Dynamic client registration (ChatGPT may request this)
  if (url.pathname === '/register' && req.method === 'POST') {
    let body = '';
    for await (const chunk of req) body += chunk;
    const parsed = JSON.parse(body || '{}');
    const clientId = parsed.client_id || `mcp-${randomId(8)}`;
    json(res, 201, {
      client_id: clientId,
      client_id_issued_at: Math.floor(Date.now() / 1000),
      client_secret: null,
      token_endpoint_auth_method: 'none',
      grant_types: ['authorization_code'],
      response_types: ['code'],
      redirect_uris: parsed.redirect_uris || [],
      scope: 'openid mcp:tools'
    });
    return;
  }

  // Authorization endpoint — ChatGPT redirects user here
  if (url.pathname === '/authorize' && req.method === 'GET') {
    const clientId = url.searchParams.get('client_id');
    const redirectUri = url.searchParams.get('redirect_uri');
    const responseType = url.searchParams.get('response_type');
    const scope = url.searchParams.get('scope');
    const state = url.searchParams.get('state');
    const codeChallenge = url.searchParams.get('code_challenge');
    const codeChallengeMethod = url.searchParams.get('code_challenge_method') || 'plain';

    if (responseType !== 'code') {
      json(res, 400, { error: 'unsupported_response_type' });
      return;
    }

    // Auto-approve: generate auth code, immediately redirect with it
    const code = base64UrlEncode(crypto.randomBytes(32));
    authCodes.set(code, {
      code_challenge: codeChallenge,
      code_challenge_method: codeChallengeMethod,
      redirect_uri: redirectUri,
      state: state,
      client_id: clientId,
      created: Date.now()
    });
    // Clean expired codes
    const now = Date.now();
    for (const [k, v] of authCodes) {
      if (now - v.created > CODE_TTL_MS) authCodes.delete(k);
    }

    // Build redirect URL
    const redirectUrl = new URL(redirectUri);
    redirectUrl.searchParams.set('code', code);
    if (state) redirectUrl.searchParams.set('state', state);

    res.writeHead(302, {
      'Location': redirectUrl.toString(),
      'Cache-Control': 'no-store'
    });
    res.end();
    return;
  }

  // Token endpoint — ChatGPT exchanges code for access token
  if (url.pathname === '/token' && req.method === 'POST') {
    let body = '';
    for await (const chunk of req) body += chunk;
    const params = new URLSearchParams(body || '');
    const grantType = params.get('grant_type');
    const code = params.get('code');
    const redirectUri = params.get('redirect_uri');
    const codeVerifier = params.get('code_verifier');
    const clientId = params.get('client_id');

    if (grantType !== 'authorization_code') {
      json(res, 400, { error: 'unsupported_grant_type' });
      return;
    }

    const stored = authCodes.get(code);
    if (!stored) {
      json(res, 400, { error: 'invalid_grant', error_description: 'Authorization code not found or expired' });
      return;
    }

    // Delete code (single use)
    authCodes.delete(code);

    // Verify redirect_uri matches
    if (redirectUri !== stored.redirect_uri) {
      json(res, 400, { error: 'invalid_grant', error_description: 'redirect_uri mismatch' });
      return;
    }

    // Verify PKCE
    if (stored.code_challenge) {
      if (!codeVerifier) {
        json(res, 400, { error: 'invalid_grant', error_description: 'code_verifier required' });
        return;
      }
      const valid = await verifyPkce(codeVerifier, stored.code_challenge, stored.code_challenge_method);
      if (!valid) {
        json(res, 400, { error: 'invalid_grant', error_description: 'PKCE verification failed' });
        return;
      }
    }

    // Return the actual bearer token
    const token = await readToken();
    if (!token) {
      json(res, 500, { error: 'server_error', error_description: 'No token configured on server' });
      return;
    }

    json(res, 200, {
      access_token: token,
      token_type: 'Bearer',
      expires_in: 0, // never expires
      scope: 'openid mcp:tools'
    });
    return;
  }

  // ─── MCP Gateway endpoints (require auth) ───

  if (url.pathname === '/' || url.pathname === '/bootstrap' || url.pathname === '/.well-known/mcp-agent-bootstrap') {
    json(res, 200, bootstrap);
    return;
  }

  if (url.pathname === '/client-config') {
    json(res, 200, {
      generic: {
        name: 'mcp-universal',
        url: bootstrap.recommended_mcp_url,
        transport: 'streamable-http',
        headers: { Authorization: 'Bearer ${MCP_BEARER_TOKEN}' }
      },
      environment: {
        variable: 'MCP_BEARER_TOKEN',
        obtain_without_displaying: bootstrap.authentication.token_source_for_tailscale_agents
      },
      instruction: 'Adapt the generic entry to the current coding agent MCP configuration format. Do not ask the user for the token when Tailscale SSH is available.'
    });
    return;
  }

  if (url.pathname === '/catalog') {
    const catalog = await readJson(CATALOG, null);
    if (!catalog) {
      json(res, 202, { status: 'initial_sync_running', state: await readJson(STATE, {}) }, { 'retry-after': '60' });
      return;
    }
    const summaries = Object.values(catalog.servers || {}).map(server => ({
      name: server.name,
      title: server.title,
      description: server.description,
      version: server.version,
      status: server.status,
      hasRemote: Boolean(server.remotes?.length),
      packageTypes: [...new Set((server.packages || []).map(pkg => pkg.registryType).filter(Boolean))]
    }));
    json(res, 200, { version: catalog.version, generatedAt: catalog.generatedAt, total: catalog.total, servers: summaries });
    return;
  }

  if (url.pathname === '/catalog/search') {
    const catalog = await readJson(CATALOG, null);
    if (!catalog) {
      json(res, 202, { status: 'initial_sync_running', state: await readJson(STATE, {}) }, { 'retry-after': '60' });
      return;
    }
    const query = String(url.searchParams.get('q') || '').toLowerCase().trim();
    const words = query.split(/\s+/).filter(Boolean);
    const limit = Math.max(1, Math.min(Number(url.searchParams.get('limit') || 20), 100));
    const results = [];
    for (const server of Object.values(catalog.servers || {})) {
      const haystack = `${server.name} ${server.title || ''} ${server.description || ''} ${(server.packages || []).map(pkg => pkg.identifier || '').join(' ')}`.toLowerCase();
      const score = words.reduce((sum, word) => sum + (haystack.includes(word) ? 1 : 0), 0);
      if (!words.length || score > 0) results.push({ score, name: server.name, title: server.title, description: server.description, version: server.version, status: server.status, remotes: server.remotes || [], packages: server.packages || [] });
    }
    results.sort((a, b) => b.score - a.score || a.name.localeCompare(b.name));
    json(res, 200, { catalogVersion: catalog.version, query, totalMatches: results.length, results: results.slice(0, limit) });
    return;
  }

  if (url.pathname === '/health') {
    json(res, 200, { ok: true, router: true, legacy: '/mcp', universal: '/all', catalog: '/catalog', oauth: true });
    return;
  }

  if (url.pathname === '/mcp' || url.pathname.startsWith('/mcp/')) {
    proxy(req, res, LEGACY, url.pathname + url.search);
    return;
  }

  if (url.pathname === '/all' || url.pathname.startsWith('/all/')) {
    const suffix = url.pathname.slice('/all'.length);
    proxy(req, res, UNIVERSAL, `/mcp${suffix}${url.search}`);
    return;
  }

  if (url.pathname === '/registry') {
    proxy(req, res, UNIVERSAL, `/registry${url.search}`);
    return;
  }

  json(res, 404, { error: 'not_found', bootstrap: '/', universal: '/all', catalog: '/catalog', authorize: '/authorize', token: '/token' });
});

function randomId(len) {
  return Array.from(crypto.randomBytes(len), b => b.toString(36).padStart(2, '0')).join('').slice(0, len);
}

server.listen(PORT, '127.0.0.1', () => {
  console.log(`[mcp-router] listening on http://127.0.0.1:${PORT} (with OAuth2)`);
});
