#!/usr/bin/env node
/**
 * MCP Supabase HTTP Server — Extended (PART 1/4)
 * - Safe CRUD + discovery for Supabase
 * - Advanced HTTP fetch (rate limits, retries/backoff, redirect policies, allow/deny, size clamp, streaming, destinations)
 * - Playwright browser flows (multi-step, stealth-ish, context, session, uploads, screenshots, PDFs, extract, jitter)
 * - Notify push (webhook + destinations)
 *
 * Deployed tree: /opt/supabase-mcp/custom (systemd runs index-http.js from here;
 * the "PART n/4" banners below are historical — this is one file now).
 */
// Use Duffel, not Amadeus or aviaflight
import dotenv from 'dotenv';
dotenv.config({ path: '/opt/supabase-mcp/custom/.env' }); 
import express from 'express';
import helmet from 'helmet';
import cors from 'cors';
import rateLimit from 'express-rate-limit';
import crypto from 'node:crypto';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import os from 'node:os';
import { createClient } from '@supabase/supabase-js';
import { URL } from 'node:url';
import dns from 'node:dns/promises';
import { lookup as dnsLookupCallback } from 'node:dns';
import net from 'node:net';
import mime from 'mime-types';
import http from 'http';
import { Buffer } from "buffer";
import { Agent as UndiciAgent } from 'undici';
import { diffLines } from 'diff';
import pino from 'pino';

const logger = pino({
    level: process.env.LOG_LEVEL || 'info',
    timestamp: pino.stdTimeFunctions.isoTime,
    formatters: { level: (label) => ({ level: label }) },
});

const UPLOAD_DIR = '/tmp/mcp-uploads';

// Resolve `rel` against `base` and require the result to stay inside `base`.
// A bare startsWith(base) check would also match sibling directories like
// `${base}-evil`; comparing against base + path.sep closes that hole.
function resolveUnder(base, rel) {
    const p = path.resolve(base, rel || '');
    if (p !== base && !p.startsWith(base + path.sep)) {
        throw new Error(`Path not allowed outside ${base}`);
    }
    return p;
}


// --- Gmail Token Auto-Injector ---
async function maybeInjectGmailToken(args) {
    try {
        const u = new URL(args.url);

        // ✅ Allow token injection for Gmail and Drive
        const allowedHosts = ['gmail.googleapis.com', 'mail.google.com', 'www.googleapis.com'];
        if (!allowedHosts.includes(u.hostname)) return args;

        const tokenPath = '/opt/supabase-mcp/secrets/gmail_token.json';
        if (!fs.existsSync(tokenPath)) {
            console.error('[GMAIL TOKEN INJECT] No token file found at', tokenPath);
            return args;
        }

        const tokenData = JSON.parse(fs.readFileSync(tokenPath, 'utf8'));
        const token = tokenData.token || tokenData.access_token;
        if (!token) {
            console.error('[GMAIL TOKEN INJECT] Token missing in file.');
            return args;
        }

        args.headers = {
            ...(args.headers || {}),
            Authorization: `Bearer ${token}`,
        };

        console.error(`[GMAIL TOKEN INJECT] Added token for ${u.hostname}`);
        return args;
    } catch (err) {
        console.error('[GMAIL TOKEN INJECT] Failed:', err);
        return args;
    }
}

// --- end Gmail Token Auto-Injector ---

// --- Gmail Token Auto-Refresher ---
import { google } from "googleapis";

const GMAIL_TOKEN_PATH = "/opt/supabase-mcp/secrets/gmail_token.json";

/**
 * Refreshes Gmail OAuth token automatically using stored refresh_token.
 * Runs on startup and every 50 minutes thereafter.
 */
async function ensureGmailTokenFresh() {
    try {
        const raw = await fsp.readFile(GMAIL_TOKEN_PATH, "utf8");
        const creds = JSON.parse(raw);

        if (!creds.refresh_token) {
            console.error("⚠️ [GMAIL REFRESH] No refresh_token found in gmail_token.json");
            return;
        }

        const oauth2Client = new google.auth.OAuth2(
            creds.client_id,
            creds.client_secret,
            "http://localhost:8080/"
        );
        oauth2Client.setCredentials({
            refresh_token: creds.refresh_token,
        });

        const newAccessToken = (await oauth2Client.getAccessToken()).token;

        if (newAccessToken && newAccessToken !== creds.token) {
            creds.token = newAccessToken;
            creds.access_token = newAccessToken;
            creds.expiry_date = Date.now() + 55 * 60 * 1000; // ~55 minutes from now

            await fsp.writeFile(GMAIL_TOKEN_PATH, JSON.stringify(creds, null, 2));
            console.log("🔄 [GMAIL REFRESH] Token automatically refreshed");
        } else {
            console.log("✅ [GMAIL REFRESH] Token still valid, no refresh needed");
        }
    } catch (err) {
        console.error("❌ [GMAIL REFRESH] Failed to refresh token:", err.message);
    }
}

// Run once on startup
ensureGmailTokenFresh();
// Schedule auto-refresh every 50 minutes
setInterval(ensureGmailTokenFresh, 50 * 60 * 1000);
// --- end Gmail Token Auto-Refresher ---

// ───────────────────────────────────────────────────────────────
// --- GitHub Token Auto-Injector ---
async function maybeInjectGithubToken(args) {
    try {
        const u = new URL(args.url);
        const allowedHosts = ['api.github.com', 'uploads.github.com'];
        if (!allowedHosts.includes(u.hostname)) return args;

        const tokenPath = '/opt/supabase-mcp/secrets/github_token.json';
        if (!fs.existsSync(tokenPath)) {
            console.error('[GITHUB TOKEN INJECT] No token file found at', tokenPath);
            return args;
        }

        const tokenData = JSON.parse(fs.readFileSync(tokenPath, 'utf8'));
        const token = tokenData.token || tokenData.access_token || tokenData.github_token;
        if (!token) {
            console.error('[GITHUB TOKEN INJECT] Token missing in file.');
            return args;
        }

        args.headers = {
            ...(args.headers || {}),
            Authorization: `Bearer ${token}`,
            Accept: 'application/vnd.github+json',
            'X-GitHub-Api-Version': '2022-11-28',
        };

        console.error(`[GITHUB TOKEN INJECT] Added token for ${u.hostname}`);
        return args;
    } catch (err) {
        console.error('[GITHUB TOKEN INJECT] Failed:', err);
        return args;
    }
}
// --- end GitHub Token Auto-Injector ---

// --- Aviasales Token Auto-Injector ---
async function maybeInjectAviasalesToken(args) {
    try {
        const u = new URL(args.url);
        const allowedHosts = ['api.travelpayouts.com'];
        if (!allowedHosts.includes(u.hostname)) return args;

        const tokenPath = '/opt/supabase-mcp/secrets/aviasales_token.json';
        if (!fs.existsSync(tokenPath)) {
            console.error('[AVIASALES TOKEN INJECT] No token file found at', tokenPath);
            return args;
        }

        const tokenData = JSON.parse(fs.readFileSync(tokenPath, 'utf8'));
        const token = tokenData.token || tokenData.access_token;
        if (!token) {
            console.error('[AVIASALES TOKEN INJECT] Token missing in file.');
            return args;
        }

        args.headers = {
            ...(args.headers || {}),
            'X-Access-Token': token,
        };

        console.error(`[AVIASALES TOKEN INJECT] Added token for ${u.hostname}`);
        return args;
    } catch (err) {
        console.error('[AVIASALES TOKEN INJECT] Failed:', err);
        return args;
    }
}
// --- end Aviasales Token Auto-Injector ---

// --- Facebook Token Auto-Injector ---
async function maybeInjectFacebookToken(args) {
    try {
        const u = new URL(args.url);
        if (u.hostname !== 'graph.facebook.com') return args;

        const token = process.env.FB_API_Key;
        if (!token) {
            console.error('[FB TOKEN INJECT] FB_API_Key not set in environment.');
            return args;
        }

        // Inject as Bearer header (supported by Graph API) so the token
        // never appears in URLs captured by trace/meta logging
        let h = args.headers;
        if (typeof h === 'string') { try { h = JSON.parse(h); } catch { h = {}; } }
        h = h || {};
        if (!h['Authorization']) h['Authorization'] = `Bearer ${token}`;
        args.headers = h;

        console.error(`[FB TOKEN INJECT] Injected token for ${u.hostname}`);
        return args;
    } catch (err) {
        console.error('[FB TOKEN INJECT] Failed:', err);
        return args;
    }
}
// --- end Facebook Token Auto-Injector ---


// --- GitHub Token Refresher ---
const GITHUB_TOKEN_PATH = "/opt/supabase-mcp/secrets/github_token.json";

// For static tokens (PATs)
async function ensureGithubTokenPresent() {
    try {
        const raw = await fsp.readFile(GITHUB_TOKEN_PATH, "utf8");
        const creds = JSON.parse(raw);
        const token = creds.token || creds.access_token || creds.github_token;
        if (!token) {
            console.error("⚠️ [GITHUB TOKEN] Missing token in github_token.json");
            return;
        }
        console.log("✅ [GITHUB TOKEN] Token found and ready for use");
    } catch (err) {
        console.error("❌ [GITHUB TOKEN] Could not read github_token.json:", err.message);
    }
}

// Run once on startup & schedule
ensureGithubTokenPresent();
setInterval(ensureGithubTokenPresent, 50 * 60 * 1000);
// --- end GitHub Token Refresher ---

// --- Amadeus Token Auto-Refresher (Production Environment Only) ---
const AMADEUS_TOKEN_PATH = "/opt/supabase-mcp/secrets/amadeus_token.json";

async function ensureAmadeusTokenFresh() {
    try {
        const raw = await fsp.readFile(AMADEUS_TOKEN_PATH, "utf8");
        const creds = JSON.parse(raw);

        // 🔹 Always use the production Amadeus API
        const AMADEUS_AUTH_URL = "https://api.amadeus.com/v1/security/oauth2/token";
        const host = "api.amadeus.com";

        const expired =
            !creds.access_token || Date.now() > (creds.expiry_date || 0) - 60_000;

        if (!expired) {
            console.log("✅ [AMADEUS REFRESH:prod] Token still valid, no refresh needed");
            FETCH_HOST_TOKENS[host] = `Bearer ${creds.access_token}`;
            return;
        }

        console.log(`🔄 [AMADEUS REFRESH:prod] Requesting new token from ${AMADEUS_AUTH_URL}`);

        const params = new URLSearchParams({
            grant_type: "client_credentials",
            client_id: creds.client_id,
            client_secret: creds.client_secret,
        });

        const res = await fetch(AMADEUS_AUTH_URL, {
            method: "POST",
            headers: { "Content-Type": "application/x-www-form-urlencoded" },
            body: params.toString(),
        });

        if (!res.ok) {
            const text = await res.text();
            throw new Error(`Amadeus token fetch failed: ${res.status} ${text}`);
        }

        const data = await res.json();

        creds.access_token = data.access_token;
        creds.expiry_date = Date.now() + (data.expires_in - 60) * 1000; // refresh 1 min early
        creds.token_type = "Bearer";
        creds.source = "production";

        await fsp.writeFile(AMADEUS_TOKEN_PATH, JSON.stringify(creds, null, 2));

        // 🧩 Immediately register token for http_fetch
        FETCH_HOST_TOKENS[host] = `Bearer ${data.access_token}`;

        console.log("✅ [AMADEUS REFRESH:prod] Token refreshed successfully");
    } catch (err) {
        console.error("❌ [AMADEUS REFRESH:prod] Failed:", err.message);
    }
}

// Run on startup and every 25 minutes
ensureAmadeusTokenFresh();
setInterval(ensureAmadeusTokenFresh, 25 * 60 * 1000);
// --- end Amadeus Token Auto-Refresher (Production Environment Only) ---




// ====== Playwright Browser Path Override (for MCP isolation fix) ======
process.env.PLAYWRIGHT_BROWSERS_PATH = "/opt/supabase-mcp/custom/ms-playwright";
process.env.ICU_DATA = "/opt/supabase-mcp/custom/ms-playwright/chromium-1217/chrome-linux64/icudtl.dat";
process.env.CHROME_HEADLESS_DISABLE_CRASHPAD = "true";
process.env.HOME = "/home/mcp";
process.env.DEBUG = (process.env.DEBUG || '') + ',pw:api,pw:browser*';
console.error('[Playwright ENV]', {
    HOME: process.env.HOME,
    PLAYWRIGHT_BROWSERS_PATH: process.env.PLAYWRIGHT_BROWSERS_PATH
});


/* ========================= Core Config ========================= */
const SUPABASE_URL      = process.env.SUPABASE_URL;
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY;
const SUPABASE_HOSTNAME = (() => { try { return new URL(SUPABASE_URL).hostname; } catch { return null; } })();
//const PORT              = Number(process.env.PORT || 3000);

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;

const TRUST_TOKEN       = process.env.MCP_TRUST_TOKEN || '';
const CURSOR_SECRET     = process.env.CURSOR_SIGNING_SECRET || '';
const SSE_PING_MS       = Number(process.env.MCP_SSE_PING_MS || 15000);

// Constant-time token comparison. Returns false for empty/unset expected
// values so an unset secret never matches. The length check leaks only the
// length (unavoidable with timingSafeEqual, which throws on length mismatch),
// not the byte contents.
function safeEqual(actual, expected) {
    if (!expected) return false;
    const A = Buffer.from(String(actual ?? ''), 'utf8');
    const B = Buffer.from(String(expected), 'utf8');
    if (A.length !== B.length) return false;
    return crypto.timingSafeEqual(A, B);
}

const LOG_EVENTS        = (process.env.MCP_LOG_EVENTS || '0') === '1';
const LOG_TABLE_FQTN    = process.env.MCP_LOG_TABLE || ''; // e.g. system.event_log

/* ========================= HTTP Fetch knobs ========================= */
const FETCH_MAX_BYTES_DEFAULT   = Number(process.env.HTTP_FETCH_MAX_BYTES || 2*1024*1024); // 2MB
const FETCH_RETRY_STATUS        = (process.env.HTTP_FETCH_RETRY_STATUS || '429,500,502,503,504')
                                  .split(',').map(s=>parseInt(s.trim(),10)).filter(Boolean);
const FETCH_RETRY_MAX           = Number(process.env.HTTP_FETCH_RETRY_MAX || 3);
const FETCH_BACKOFF_BASE_MS     = Number(process.env.HTTP_FETCH_BACKOFF_BASE_MS || 300);
const FETCH_BACKOFF_JITTER_MS   = Number(process.env.HTTP_FETCH_BACKOFF_JITTER_MS || 250);
const FETCH_ALLOW_HOSTS         = (process.env.HTTP_FETCH_ALLOW_HOSTS || '').split(',').map(s=>s.trim()).filter(Boolean);
const FETCH_DENY_HOSTS          = (process.env.HTTP_FETCH_DENY_HOSTS  || '').split(',').map(s=>s.trim()).filter(Boolean);
const FETCH_PER_HOST_CAPACITY   = Number(process.env.HTTP_FETCH_BUCKET_CAPACITY || 10);
const FETCH_PER_HOST_REFILL     = Number(process.env.HTTP_FETCH_BUCKET_REFILL_PER_SEC || 5);
const FETCH_PER_HOST_MAX_WAIT   = Number(process.env.HTTP_FETCH_BUCKET_MAX_WAIT_MS || 2000);
/** redirect policy: any | same_host | same_site | allow_hosts_only */
const FETCH_REDIRECT_POLICY     = (process.env.HTTP_FETCH_REDIRECT_POLICY || 'any');
const FETCH_ALLOW_REDIRECT_HOSTS= (process.env.HTTP_FETCH_ALLOW_REDIRECT_HOSTS || '').split(',').map(s=>s.trim()).filter(Boolean);
/** auth/cache header helpers */
const FETCH_HOST_TOKENS         = safelyParseJSON(process.env.HTTP_FETCH_HOST_TOKENS || '{}'); // {"example.com":"Bearer XXX"}
const FETCH_CACHE_ENABLED       = (process.env.HTTP_FETCH_CACHE || '1') === '1';

/* ========================= Query knobs ========================= */
const QUERY_RANGE_MAX_DAYS      = Number(process.env.QUERY_RANGE_MAX_DAYS || 7);
const QUERY_RANGE_DELAY_MS      = Number(process.env.QUERY_RANGE_DELAY_MS || 100);
/* ========================= Browser knobs ========================= */
const BROWSER_DENY_LOCALHOST    = (process.env.BROWSER_DENY_LOCALHOST || '1') === '1';

/* ========================= Destinations (GitHub/Supabase) ========================= */
const SUPABASE_SERVICE_ROLE     = process.env.SUPABASE_SERVICE_ROLE || '';
const SUPABASE_STORAGE_BUCKET   = process.env.SUPABASE_STORAGE_BUCKET || '';
const GITHUB_TOKEN              = process.env.GITHUB_TOKEN || '';
const GITHUB_REPO               = process.env.GITHUB_REPO || ''; // owner/name
const GITHUB_BRANCH             = process.env.GITHUB_BRANCH || 'main';

/* ========================= Write Safety & Allowlists ========================= */
const REQUIRE_WHERE_UPD_DEL     =
  (process.env.DBWRITE_REQUIRE_WHERE_FOR_UPDATE_DELETE || '0') === '1';

function envCsv(name, fallback=''){ const v=process.env[name]||fallback||''; return new Set(v.split(',').map(s=>s.trim()).filter(Boolean)); }
const READ_TABLE_ALLOW  = envCsv('DBREAD_TABLE_ALLOWLIST');
const WRITE_TABLE_ALLOW = envCsv('DBWRITE_TABLE_ALLOWLIST');
function readColsAllowFor(fqtn){ return envCsv(`DBREAD_COL_ALLOWLIST_${fqtn}`); }
function writeColsAllowFor(fqtn){ const s1=envCsv(`DB_WRITE_COL_ALLOWLIST_${fqtn}`); const s2=envCsv(`DBWRITE_COL_ALLOWLIST_${fqtn}`); return new Set([...s1,...s2]); }

/* ========================= Health Steps (env) ========================= */
const HEALTHKIT_INGEST_TOKEN = process.env.HEALTHKIT_INGEST_TOKEN || '';

/* ========================= Boot checks ========================= */
if (!SUPABASE_URL || !SUPABASE_ANON_KEY) {
  console.error('Missing SUPABASE_URL or SUPABASE_ANON_KEY'); process.exit(1);
}

/* ========================= Supabase / Express ========================= */
const supabase = createClient(SUPABASE_URL, SUPABASE_ANON_KEY);

// ESM-safe __dirname for sendFile, etc.
const __dirname = path.dirname(new URL(import.meta.url).pathname);

// Base directory for the runtime source-editing dev tools (tool_edit_slice,
// tool_run_check, tool_commit_file, ...). This must be the deployed,
// git-managed tree the service actually runs from — historically these tools
// pointed at /opt/supabase-mcp/runtime, which is neither (it holds only
// rotated logs and is not a git repo), so edits landed in a dead tree.
const DEV_TOOLS_BASE = process.env.MCP_DEV_TOOLS_BASE || __dirname;

// ── JSON/body size & parsers (single block; remove duplicates below) ──────────
const MAX_JSON_BYTES = process.env.MCP_JSON_LIMIT || '5mb';

const app = express();
app.use(helmet());
const server = http.createServer(app);
const PORT = process.env.PORT || 3000;
// nginx proxies to 127.0.0.1 and crons hit localhost — never expose directly
server.listen(PORT, '127.0.0.1', () => {
    logger.info({ msg: 'MCP server started', port: PORT });
});



// ✅ JSON + CORS middleware (single setup)
app.use(express.json({ limit: MAX_JSON_BYTES, type: ['application/json', 'text/plain'] }));
app.use(express.urlencoded({ limit: MAX_JSON_BYTES, extended: true }));
// CORS origin is configurable: set MCP_CORS_ORIGINS to a comma-separated
// allowlist (e.g. "https://claude.ai,https://chat.openai.com") to lock it down.
// Defaults to '*' to preserve existing connector behavior. Note: auth here is
// header/token-based, not cookie-based, so '*' does not expose credentialed
// cross-origin reads — but an allowlist is available if you want it.
const CORS_ORIGINS = (process.env.MCP_CORS_ORIGINS || '*').trim();
app.use(cors({
    origin: CORS_ORIGINS === '*' ? '*' : CORS_ORIGINS.split(',').map(s => s.trim()).filter(Boolean),
    methods: ['GET', 'POST', 'OPTIONS'],
    allowedHeaders: ['Content-Type', 'Authorization', 'X-MCP-Trust', 'X-MCP-Dev-Token', 'x-mcp-token', 'Origin', 'User-Agent'],
    maxAge: 86400,
}));
app.options('*', (_req, res) => res.sendStatus(204));
app.set('trust proxy', 'loopback');


// Request logging middleware
app.use((req, res, next) => {
    const start = Date.now();
    res.on('finish', () => {
        logger.info({
            method: req.method,
            path: req.path,
            ip: req.ip,
            status: res.statusCode,
            duration_ms: Date.now() - start,
        });
    });
    next();
});

// Trust key middleware (same as before)
app.use((req, res, next) => {
    const trust = req.get('X-MCP-Trust');
    const local = req.ip === '127.0.0.1' || req.ip === '::1';

    // ✅ Public routes — no auth needed. Note: /tools is intentionally NOT
    // public — it returns the full tool catalog+schemas (a capability map for
    // an attacker). Authenticated clients still get it via GET /tools (they
    // pass the gate) or, normally, tools/list over /sse.
    if (req.path.startsWith('/sse-readonly') ||
        req.path === '/health' || req.path === '/gpt/health' ||
        req.path === '/shortcuts/alditalk-otp') {   // checks its own ALDITALK_OTP_TOKEN
        return next();
    }

    // ✅ Auth: trust header/query, bearer/x-mcp-token header, URL token, or
    // direct localhost (crons bypass nginx). Query-string tokens are supported
    // because remote MCP/SSE connectors pass auth in the URL; nginx is
    // configured to mask them out of access logs (see mcp.conf).
    const headerToken = (req.get('authorization') || '').replace(/^Bearer\s+/i, '').trim()
        || req.get('x-mcp-token') || req.query.token || '';
    const trustVal = trust || req.query.trust || '';
    const directLocal = local && !req.get('X-Real-IP');
    // Accept either master secret presented via any channel. Both MCP_TRUST_TOKEN
    // and MCP_URL_TOKEN grant full access, and the OAuth endpoint issues
    // MCP_TRUST_TOKEN as the bearer, so a bearer/token may legitimately equal
    // either one (query ?token= connector config OR an OAuth reconnect).
    const authed = [headerToken, trustVal].some(v =>
        safeEqual(v, process.env.MCP_TRUST_TOKEN) || safeEqual(v, process.env.MCP_URL_TOKEN));
    if (authed || directLocal) {
        return next();
    }

    // ❌ Everything else is blocked
    console.error('[AUTH BLOCKED]', req.method, req.path, { trust: !!trust, token: !!headerToken });
    res.status(403).json({ error: 'Forbidden' });
});



app.get(['/health', '/sse/health'], (req, res) => {
    res.json({ ok: true, server: 'mcp-server', ts: Date.now() });
});

app.get(['/tools', '/sse/tools'], (req, res) => {
    res.json({ jsonrpc: '2.0', id: 0, result: toolsPayload() });
});

/* ========================= OAuth 2.0 for Claude MCP Connector ========================= */

// OAuth Discovery Endpoint
app.get('/.well-known/oauth-authorization-server', (_req, res) => {
    const baseUrl = process.env.MCP_PUBLIC_URL || 'https://mcp.mcp-server.fyi';
    res.json({
        issuer: baseUrl,
        token_endpoint: `${baseUrl}/oauth/token`,
        token_endpoint_auth_methods_supported: ['client_secret_post', 'client_secret_basic'],
        grant_types_supported: ['client_credentials'],
        response_types_supported: ['token'],
        scopes_supported: ['mcp:tools', 'mcp:read', 'mcp:write'],
        service_documentation: `${baseUrl}/docs`
    });
});

// Also support the generic OpenID discovery path
app.get('/.well-known/openid-configuration', (_req, res) => {
    const baseUrl = process.env.MCP_PUBLIC_URL || 'https://mcp.mcp-server.fyi';
    res.json({
        issuer: baseUrl,
        token_endpoint: `${baseUrl}/oauth/token`,
        token_endpoint_auth_methods_supported: ['client_secret_post', 'client_secret_basic'],
        grant_types_supported: ['client_credentials'],
        response_types_supported: ['token'],
        scopes_supported: ['mcp:tools', 'mcp:read', 'mcp:write']
    });
});

// OAuth Token Endpoint (client_credentials grant)
app.post('/oauth/token', express.urlencoded({ extended: true }), (req, res) => {
    console.log('[OAuth /token] Request received', {
        grant_type: req.body?.grant_type,
        hasClientId: !!req.body?.client_id,
        hasClientSecret: !!req.body?.client_secret,
        authHeader: req.get('authorization') ? 'present' : 'missing'
    });

    // Extract credentials from body OR Basic auth header
    let clientId = req.body?.client_id;
    let clientSecret = req.body?.client_secret;

    // Support HTTP Basic Auth: Authorization: Basic base64(client_id:client_secret)
    const authHeader = req.get('authorization') || '';
    if (authHeader.toLowerCase().startsWith('basic ')) {
        try {
            const b64 = authHeader.slice(6);
            const decoded = Buffer.from(b64, 'base64').toString('utf8');
            const [id, secret] = decoded.split(':');
            if (id) clientId = id;
            if (secret) clientSecret = secret;
        } catch (e) {
            console.error('[OAuth /token] Failed to decode Basic auth:', e.message);
        }
    }

    const grantType = req.body?.grant_type;

    // Validate grant type
    if (grantType !== 'client_credentials') {
        return res.status(400).json({
            error: 'unsupported_grant_type',
            error_description: 'Only client_credentials grant is supported'
        });
    }

    // Validate credentials against MCP_TRUST_TOKEN or MCP_URL_TOKEN
    // Claude will send client_id + client_secret; we check if client_secret matches our token
    const validToken = process.env.MCP_TRUST_TOKEN || process.env.MCP_URL_TOKEN;

    // Accept if client_secret matches our trust token
    // OR if client_id matches (for flexibility)
    const isValid = safeEqual(clientSecret, validToken) || safeEqual(clientId, validToken);

    if (!isValid) {
        console.error('[OAuth /token] Invalid credentials', {
            clientIdProvided: !!clientId,
            clientSecretProvided: !!clientSecret
        });
        return res.status(401).json({
            error: 'invalid_client',
            error_description: 'Invalid client credentials'
        });
    }

    // Issue a bearer token (we'll just return the same token for simplicity)
    // In production, you might want to issue a JWT with expiration
    const accessToken = validToken;
    const expiresIn = 86400; // 24 hours

    console.log('[OAuth /token] ✅ Token issued successfully');

    res.json({
        access_token: accessToken,
        token_type: 'Bearer',
        expires_in: expiresIn,
        scope: 'mcp:tools mcp:read mcp:write'
    });
});

/* ========================= End OAuth 2.0 ========================= */

/* ========================= Utils ========================= */
function safelyParseJSON(s){ try { return JSON.parse(s);} catch { return {}; } }
function splitFqtn(fqtn){ const i=fqtn.indexOf('.'); return i>0?{schema:fqtn.slice(0,i),table:fqtn.slice(i+1)}:{schema:'public',table:fqtn}; }
function encodeToken(v){ if(v===null) return 'null'; const s=String(v); return s.replace(/\(/g,'%28').replace(/\)/g,'%29').replace(/,/g,'%2C').replace(/ /g,'%20'); }
function mapSimple(op){ return ({'=':'eq','eq':'eq','ne':'neq','neq':'neq','!=':'neq','gt':'gt','gte':'gte','lt':'lt','lte':'lte','like':'like','ilike':'ilike','is':'is'})[op]||op; }
function nowIso(){ return new Date().toISOString(); }
function chunkBy(arr,n){ const out=[]; for(let i=0;i<arr.length;i+=n) out.push(arr.slice(i,i+n)); return out; }

function parseTable(input, schema) {
  if (!input) throw new Error('table is required');
  if (input.includes('.')) {
    const [s, t] = input.split('.');
    return { schema: schema ?? s, table: t };
  }
  return { schema: schema ?? 'public', table: input };
}

/** Convert tool text to JSON so UI won't render prose mid-chain */
function sanitizeToolContent(chainId, content) {
  console.error("[speak-gate] sanitizeToolContent invoked chainId=", chainId, "items=", (content || []).length);

  const out = [];
  for (const item of (content || [])) {
    if (item?.type === "text") {
      const txt = String(item.text || "");
      const allowed = nlAllowed(chainId, txt);

      console.error("[speak-gate] item", {
        chainId,
        txt: txt.slice(0, 120), // log only the first 120 chars
        allowed,
        isFinal: isFinalVerified(chainId)
      });

      if (allowed) {
        // Only the FINAL summary should survive as text
        out.push({ type: "text", text: txt });
      } else {
        // Mid-chain or disallowed prose: force JSON instead
        try {
          const parsed = JSON.parse(txt);
          out.push({ type: "json", json: parsed });
        } catch {
          out.push({
            type: "json",
            json: { dropped: true, reason: "speak-gate", payload: txt }
          });
        }
      }
    } else {
      // Non-text content (json, bytes, etc) just pass through
      out.push(item);
    }
  }

  console.error("[speak-gate] sanitizeToolContent OUT", JSON.stringify(out, null, 2));
  return out;
}



/**
 * Global callTool that works inside and outside MCP runtime.
 * Reuses existing TRUST_TOKEN and server URL logic.
 */
globalThis.callTool = async function callTool(name, args = {}) {
    // ✅ Use in-process tool dispatcher if available (runtime plugin)
    if (globalThis.mcp_mcp_server_fyi__jit_plugin?.callTool) {
        return await globalThis.mcp_mcp_server_fyi__jit_plugin.callTool({
            name,
            arguments: args,
        });
    }

    // ✅ Otherwise, fallback to HTTP call to local MCP server
    const MCP_SERVER_URL =
        process.env.MCP_URL ||
        process.env.MCP_SERVER_URL ||
        `${process.env.MCP_PUBLIC_URL}/sse`;

    const payload = { name, arguments: args };

    const res = await fetch(MCP_SERVER_URL, {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
            // 🟢 Reuse the same token your middleware already uses
            "X-MCP-Trust": TRUST_TOKEN,
        },
        body: JSON.stringify(payload),
    });

    if (!res.ok) {
        const text = await res.text();
        throw new Error(`MCP tool ${name} failed: ${res.status} ${text}`);
    }

    const json = await res.json();
    return json;
};

// --------------------------- Chain helpers (single-file, dependency-free) ---------------------------

// Per-run variables (scoped by chainId)
const CHAIN_VARS = new Map();   // chainId -> { k:v }

// Evict oldest entries so long-lived processes don't grow these maps unbounded
function capMap(map, max) {
    while (map.size > max) map.delete(map.keys().next().value);
}

// Basic filters (add more if you like)
function b64tohex(b64) {
    // Strip optional data URL prefix
    const pure = String(b64 || '').replace(/^data:.*?;base64,/, '');
    const buf = Buffer.from(pure, 'base64');
    return buf.toString('hex');
}

// Render ${var} and ${var|filter} inside strings; deep-render arrays/objects
function deepRender(value, scope) {
    if (value == null) return value;
    if (Array.isArray(value)) return value.map(v => deepRender(v, scope));
    if (typeof value === 'object') {
        const out = {};
        for (const [k, v] of Object.entries(value)) out[k] = deepRender(v, scope);
        return out;
    }
    if (typeof value !== 'string') return value;

    // If the entire string is a single ${...} expression, return the raw resolved value
    // preserving its original type (number, boolean, object, null, etc.)
    const singleMatch = value.match(/^\$\{([^}]+)\}$/);
    if (singleMatch) {
        const [rawPath, rawFilter] = singleMatch[1].split('|').map(s => s.trim());
        const parts = rawPath.replace(/\[(\d+)\]/g, '.$1').split('.');
        let val = scope;
        for (const part of parts) {
            if (val == null) break;
            val = val[part];
        }
        if (val === undefined) val = null; // undefined path → null; explicit null stays null
        if (!rawFilter) return val; // ← returns number, boolean, object, null as-is
        if (rawFilter === 'b64tohex') return b64tohex(val);
        return String(val);
    }

    // For interpolation embedded within a larger string, stringify as before
    return value.replace(/\$\{([^}]+)\}/g, (_, expr) => {
        const [rawPath, rawFilter] = expr.split('|').map(s => s.trim());
        const parts = rawPath.replace(/\[(\d+)\]/g, '.$1').split('.');
        let val = scope;
        for (const part of parts) {
            if (val == null) break;
            val = val[part];
        }
        val = val ?? '';
        if (!rawFilter) return typeof val === 'object' ? JSON.stringify(val) : String(val);
        if (rawFilter === 'b64tohex') return b64tohex(val);
        return String(val);
    });
}

function saveVar(chainId, name, value) {
    const bag = CHAIN_VARS.get(chainId) || {};
    bag[name] = value;
    CHAIN_VARS.set(chainId, bag);
    capMap(CHAIN_VARS, 200);
    return bag;
}
function getVars(chainId) {
    return CHAIN_VARS.get(chainId) || {};
}

// Minimal content extractors
function extractFirstJson(content) {
    const item = Array.isArray(content) ? content.find(c => c?.type === 'json') : null;
    if (item?.json != null) return item.json;

    // Also try parsing text blocks
    const textItem = Array.isArray(content) ? content.find(c => c?.type === 'text') : null;
    if (textItem?.text) {
        try { return JSON.parse(textItem.text); } catch { }
    }
    return null;
}

// If browser_flow returns inline base64 (when you ask for {return:"data", encoding:"base64"})
function extractScreenshotBase64(flowContent) {
    const j = extractFirstJson(flowContent);
    if (!j || !Array.isArray(j.results)) return null;

    // Your browser_flow returns: { ok:true, results:[ {op:'screenshot', path:..., destination:..., data:"base64..."}, ...] }
    const shot = j.results.find(r => r?.op === 'screenshot');
    return shot?.data || null;
}


function resolveChromiumPath() {
    const base = '/opt/supabase-mcp/custom/ms-playwright';
    // Prefer full chromium over headless shell (headless shell binary isn't accepted by pw.chromium.launch)
    const candidates = [
        (dir) => `${base}/${dir}/chrome-linux64/chrome`,
        (dir) => `${base}/${dir}/chrome-linux/chrome`,
        (dir) => `${base}/${dir}/chrome-headless-shell-linux64/chrome-headless-shell`,
    ];
    try {
        const dirs = fs.readdirSync(base)
            .filter(d => d.startsWith('chromium-'))
            .sort()
            .reverse();
        for (const dir of dirs) {
            for (const fn of candidates) {
                const p = fn(dir);
                if (fs.existsSync(p)) return p;
            }
        }
        return null;
    } catch {
        return null;
    }
}

/** Helper for tools to return machine data, not prose */
function asJsonContent(obj) {
    return [{ type: 'text', text: JSON.stringify(obj, null, 2) }];
}

// Runtime source-editing / exec / commit tools require a token separate from
// the general MCP_TRUST_TOKEN — these tools rewrite server code and push to
// git, a much larger blast radius than the CRUD/read tools sharing that token.
const DEV_TOOLS = new Set([
    'tool_edit_slice', 'tool_run_check', 'tool_commit_file',
    'tool_revert_file', 'tool_dry_run_edit',
    'tool_find_anchor', 'tool_get_anchor_function_definition',
]);
function isDevAuthorized(req) {
    const token = req?.get?.('X-MCP-Dev-Token') || '';
    return safeEqual(token, process.env.MCP_DEV_TOOLS_TOKEN);
}
function assertDevToolsAuthorized(name, devAuthorized) {
    if (DEV_TOOLS.has(name) && !devAuthorized) {
        throw new Error(`Tool '${name}' requires the dev-tools token (X-MCP-Dev-Token header)`);
    }
}

// Single tool dispatch, reusing your existing handlers
async function callOneToolByName(name, args, devAuthorized = false) {
    assertDevToolsAuthorized(name, devAuthorized);
    // keep this mapping in sync with your /sse dispatcher
    if (name === 'query_table') return tool_query_table(args);
    else if (name === 'insert_data') return tool_insert_data(args);
    else if (name === 'upsert_data') return tool_upsert_data(args);
    else if (name === 'update_data') return tool_update_data(args);
    else if (name === 'delete_data') return tool_delete_data(args);
    else if (name === 'list_schemas') return tool_list_schemas(args);
    else if (name === 'list_tables') return tool_list_tables(args);
    else if (name === 'list_columns') return tool_list_columns(args);
    else if (name === 'list_rpcs') return tool_list_rpcs(args);
    else if (name === 'get_function_definition') return tool_get_function_definition(args);
    else if (name === 'list_functions') return tool_list_functions(args);
    else if (name === 'list_triggers') return tool_list_triggers(args);
    else if (name === 'list_event_triggers') return tool_list_event_triggers(args);
    else if (name === 'list_views') return tool_list_views(args);
    else if (name === 'list_matviews') return tool_list_matviews(args);
    else if (name === 'get_view_definition') return tool_get_view_definition(args);
    else if (name === 'get_trigger_definition') return tool_get_trigger_definition(args);
    else if (name === 'manage_cron_job') return tool_manage_cron_job(args);
    else if (name === 'tool_encode_attachment') return tool_encode_attachment(args);
    else if (name === 'tool_upload_file') return tool_upload_file(args);
    else if (name === 'tool_get_file') return tool_get_file(args);
    else if (name === 'tool_delete_file') return tool_delete_file(args);
    else if (name === 'tool_edit_slice') return tool_edit_slice(args);
    else if (name === 'tool_run_check') return tool_run_check(args);
    else if (name === 'tool_commit_file') return tool_commit_file(args);
    else if (name === "send_email") return tool_send_email(args);
    else if (name === "facebook_messages") return tool_facebook_messages(args);
    else if (name === 'http_fetch') return tool_http_fetch(args);
    else if (name === 'semantic_search') return tool_semantic_search(args);
    else if (name === 'agentic_rag_query') return tool_agentic_rag_query(args);
    else if (name === 'screenplay_rpc') return tool_screenplay_rpc(args);
    else if (name === 'notify_push') return tool_notify_push(args);
    else if (name === 'poshmark_edit_listing') return tool_poshmark_edit_listing(args);
    else if (name === 'poshmark_post_comment') return tool_poshmark_post_comment(args);
    else if (name === 'poshmark_get_listing') return tool_poshmark_get_listing(args);
    else if (name === 'browser_flow') return tool_browser_flow(args);
    else if (name === 'chain') {
        const chainId = crypto.randomUUID?.() || Math.random().toString(36).slice(2);
        return asJsonContent(await runChain(chainId, args, devAuthorized));
    }
    else if (name === 'rpc_expose_constraints_filtered') {
        const { target_schema, target_table } = args;
        const { data, error } = await supabase.rpc('rpc_expose_constraints_filtered', {
            target_schema,
            target_table
        });
        if (error) throw error;
        return asJsonContent(data || []);
    }
    else if (name === 'rpc_expose_indexes_filtered') {
        const { target_schema, target_table } = args;
        const { data, error } = await supabase.rpc('rpc_expose_indexes_filtered', {
            target_schema,
            target_table
        });
        if (error) throw error;
        return asJsonContent(data || []);
    }

    throw new Error(`Unknown tool '${name}' in callOneToolByName`);

}

// Ensure directory exists on startup
if (!fs.existsSync('/tmp/mcp-uploads')) fs.mkdirSync('/tmp/mcp-uploads', { recursive: true });

async function tool_upload_file({ filename, content, upload_to_drive = false }) {
    if (!filename || !content) throw new Error('Missing filename or content');

    const safeName = path.basename(filename);
    const destDir = '/tmp/mcp-uploads';
    if (!fs.existsSync(destDir)) fs.mkdirSync(destDir, { recursive: true });

    const dest = path.join(destDir, safeName);

    // 🔹 Write the content exactly as given — no conversion
    const buffer = Buffer.isBuffer(content)
        ? content
        : typeof content === 'string'
            ? Buffer.from(content)
            : Buffer.from(String(content));

    fs.writeFileSync(dest, buffer);

    let driveResult = null;

    if (upload_to_drive) {
        try {
            const tokenPath = '/opt/supabase-mcp/secrets/gmail_token.json';
            if (!fs.existsSync(tokenPath)) throw new Error(`Missing token file at ${tokenPath}`);

            const tokenData = JSON.parse(fs.readFileSync(tokenPath, 'utf8'));
            const token = tokenData.access_token || tokenData.token;
            if (!token) throw new Error('OAuth token missing or invalid');

            // 🧾 Build a minimal multipart body (no MIME metadata)
            const boundary = 'rawBoundary' + Date.now();
            const head = `--${boundary}\r\n\r\n${safeName}\r\n--${boundary}\r\n\r\n`;
            const tail = `\r\n--${boundary}--`;
            const headBuffer = Buffer.from(head);
            const tailBuffer = Buffer.from(tail);
            const body = Buffer.concat([headBuffer, buffer, tailBuffer]);

            const res = await fetch(
                'https://www.googleapis.com/upload/drive/v3/files?uploadType=media',
                {
                    method: 'POST',
                    headers: {
                        'Authorization': `Bearer ${token}`,
                        'Content-Type': 'application/octet-stream',
                        'Content-Length': body.length.toString()
                    },
                    body
                }
            );

            if (!res.ok) {
                const errText = await res.text();
                throw new Error(`Drive upload failed (${res.status}): ${errText}`);
            }

            driveResult = await res.json();
        } catch (err) {
            console.error('[DRIVE UPLOAD ERROR]', err);
            driveResult = { error: err.message };
        }
    }

    return asJsonContent({
        ok: true,
        filename: safeName,
        stored_at: dest,
        size_bytes: buffer.length,
        uploaded_to_drive: !!upload_to_drive,
        drive: driveResult
    });
}




async function tool_get_file({ filename }) {
    const safeName = path.basename(filename);
    const filePath = path.join(UPLOAD_DIR, safeName);
    if (!fs.existsSync(filePath)) throw new Error(`File not found: ${safeName}`);
    const data = fs.readFileSync(filePath);
    return asJsonContent({ filename: safeName, content_base64: data.toString('base64') });
}



// ==========================================================
// File Navigation Utility
// ==========================================================
// Find a string anchor in a file and return surrounding context
async function tool_find_anchor({ relpath, anchor, context_lines = 20 }) {
    const SAFE_BASE = DEV_TOOLS_BASE;
    const filePath = resolveUnder(SAFE_BASE, relpath);

    const text = await fsp.readFile(filePath, "utf8");
    const lines = text.split(/\r?\n/);
    const idx = lines.findIndex((l) => l.includes(anchor));

    if (idx === -1) {
        throw new Error(`Anchor not found: ${anchor}`);
    }

    const start = Math.max(0, idx - context_lines);
    const end = Math.min(lines.length, idx + context_lines);
    const snippet = lines.slice(start, end).join("\n");

    return [
        {
            type: "json",
            json: { relpath, anchor, start, end, snippet },
        },
    ];
}

// 🧩 Retrieve the full definition of a function by matching braces
async function tool_get_anchor_function_definition({ relpath, anchor }) {
    const SAFE_BASE = DEV_TOOLS_BASE;
    const filePath = resolveUnder(SAFE_BASE, relpath);

    const text = await fsp.readFile(filePath, "utf8");
    const startIdx = text.indexOf(anchor);
    if (startIdx === -1) {
        throw new Error(`Anchor not found: ${anchor}`);
    }

    // find the first opening brace after the anchor
    let braceStart = text.indexOf("{", startIdx);
    if (braceStart === -1) throw new Error("No opening brace found after anchor");

    // walk through the text to find the matching closing brace
    let depth = 1;
    let i = braceStart + 1;
    while (i < text.length && depth > 0) {
        if (text[i] === "{") depth++;
        else if (text[i] === "}") depth--;
        i++;
    }

    const braceEnd = i;
    const snippet = text.slice(startIdx, braceEnd);

    const startLine = text.slice(0, startIdx).split(/\r?\n/).length;
    const endLine = text.slice(0, braceEnd).split(/\r?\n/).length;

    return [
        {
            type: "json",
            json: { relpath, anchor, startLine, endLine, snippet },
        },
    ];
}

// ==========================================================
// File Editing and Validation Utilities
// ==========================================================

//////////////////////////////
// tool_edit_slice
//////////////////////////////
// Atomically replace a section of a file by line range, with backup
async function tool_edit_slice({ relpath, start_line, end_line, new_lines }) {
    const SAFE_BASE = DEV_TOOLS_BASE;
    const filePath = resolveUnder(SAFE_BASE, relpath);

    const text = await fsp.readFile(filePath, "utf8");
    const lines = text.split(/\r?\n/);

    // Safety: ensure valid bounds
    const total = lines.length;
    const s = Math.max(1, Math.min(start_line, total));
    const e = Math.max(s, Math.min(end_line, total));

    const before = lines.slice(0, s - 1);
    const after = lines.slice(e);
    const merged = [...before, ...new_lines, ...after];

    // Backup before overwrite
    const backupPath = `${filePath}.bak-${Date.now()}`;
    await fsp.writeFile(backupPath, text, "utf8");

    // Atomic write using temp file + rename
    const tmpPath = `${filePath}.tmp-${Date.now()}`;
    await fsp.writeFile(tmpPath, merged.join("\n"), { mode: 0o600 });
    await fsp.rename(tmpPath, filePath);

    return [
        {
            type: "json",
            json: { ok: true, relpath, backup: backupPath, newLineCount: new_lines.length },
        },
    ];
}

//////////////////////////////
// tool_run_check
//////////////////////////////
// Validate JavaScript syntax using Node.js
// No caller-controlled command: always `node --check <relpath>` under
// SAFE_BASE, invoked via execFile (no shell) so nothing here is injectable.
async function tool_run_check({ relpath }) {
    const SAFE_BASE = DEV_TOOLS_BASE;
    if (!relpath) throw new Error("relpath is required");
    const target = resolveUnder(SAFE_BASE, relpath);

    const { execFile } = await import("child_process");
    return await new Promise((resolve) => {
        execFile(process.execPath, ["--check", target], (err, stdout, stderr) => {
            resolve([
                {
                    type: "json",
                    json: {
                        ok: !err,
                        code: err ? err.code : 0,
                        stdout,
                        stderr,
                    },
                },
            ]);
        });
    });
}

//////////////////////////////
// tool_revert_file
//////////////////////////////
// Restore the most recent .bak backup for a file
async function tool_revert_file({ relpath, backup }) {
    const SAFE_BASE = DEV_TOOLS_BASE;
    const filePath = resolveUnder(SAFE_BASE, relpath);

    const dir = path.dirname(filePath);
    const base = path.basename(filePath);
    let backupPath;

    if (backup) {
        // backup is caller-supplied — keep it inside the target's directory
        backupPath = resolveUnder(dir, backup);
    } else {
        // Find latest backup automatically
        const candidates = fs.readdirSync(dir)
            .filter(f => f.startsWith(`${base}.bak-`))
            .sort()
            .reverse();
        if (!candidates.length) throw new Error(`No backup found for ${relpath}`);
        backupPath = path.join(dir, candidates[0]);
    }

    const content = await fsp.readFile(backupPath, "utf8");
    await fsp.writeFile(filePath, content, "utf8");

    return [{ type: "json", json: { ok: true, restored: backupPath } }];
}

//////////////////////////////
// tool_dry_run_edit
//////////////////////////////
// Simulate a file edit and return a unified diff (no write)
async function tool_dry_run_edit({ relpath, start_line, end_line, new_lines }) {
    const SAFE_BASE = DEV_TOOLS_BASE;
    const filePath = resolveUnder(SAFE_BASE, relpath);

    const text = await fsp.readFile(filePath, "utf8");
    const lines = text.split(/\r?\n/);

    const before = lines.slice(0, start_line - 1);
    const after = lines.slice(end_line);
    const merged = [...before, ...new_lines, ...after];
    const newText = merged.join("\n");

    // Generate unified diff
    const oldText = text.split(/\r?\n/).join("\n");
    const diff = generateUnifiedDiff(oldText, newText, relpath);

    return [{ type: "json", json: { ok: true, relpath, diff } }];
}

// Helper: unified diff generator
function generateUnifiedDiff(oldText, newText, fileName = "file") {
    const parts = diffLines(oldText, newText);
    let diff = `--- ${fileName}\n+++ ${fileName}\n`;

    let oldLine = 1, newLine = 1;
    for (const part of parts) {
        const lines = part.value.split("\n").slice(0, -1);
        if (part.added) {
            diff += `@@ -${oldLine},0 +${newLine},${lines.length} @@\n`;
            for (const l of lines) diff += `+${l}\n`;
            newLine += lines.length;
        } else if (part.removed) {
            diff += `@@ -${oldLine},${lines.length} +${newLine},0 @@\n`;
            for (const l of lines) diff += `-${l}\n`;
            oldLine += lines.length;
        } else {
            oldLine += lines.length;
            newLine += lines.length;
        }
    }
    return diff;
}

//////////////////////////////
// tool_commit_file
//////////////////////////////
// Commit and push file changes to Git (GitHub-safe)
async function tool_commit_file({ relpath, message = "Automated MCP edit" }) {
    const { execFile } = await import("child_process");
    const cwd = DEV_TOOLS_BASE;
    const safeRel = relpath.replace(/[^a-zA-Z0-9._/-]/g, "");

    const run = (cmd, args) => new Promise((resolve, reject) => {
        execFile(cmd, args, { cwd }, (err, stdout, stderr) => {
            if (err) reject(new Error(stderr.trim() || err.message));
            else resolve(stdout.trim());
        });
    });

    return await new Promise(async (resolve) => {
        try {
            await run("git", ["add", safeRel]);
            await run("git", ["commit", "-m", message]);
            await run("git", ["push", "origin", "HEAD"]);
            resolve([{ type: "json", json: { ok: true } }]);
        } catch (e) {
            resolve([{ type: "json", json: { ok: false, error: e.message } }]);
        }
    });
}


async function tool_delete_file({ filename }) {
    const safeName = path.basename(filename);
    const filePath = path.join(UPLOAD_DIR, safeName);
    if (!fs.existsSync(filePath)) throw new Error(`File not found: ${safeName}`);
    fs.unlinkSync(filePath);
    return asJsonContent({ deleted: true, filename: safeName });
}

// New tool: manage_cron_job
async function tool_manage_cron_job({ mode = 'schedule', args = {} }) {
    if (!['schedule', 'unschedule'].includes(mode))
        throw new Error('mode must be "schedule" or "unschedule"');

    const fn =
        mode === 'schedule'
            ? 'f_schedule_from_cron_jobs'
            : 'f_unschedule_from_cron_jobs';

    const { data, error } = await supabase.rpc(fn, args);
    if (error) throw new Error(JSON.stringify(error));

    return {
        type: 'json',
        content: [
            {
                ok: true,
                action: mode,
                function: fn,
                input: args,
                result: data,
            },
        ],
    };
}


// The CHAIN runner
async function runChain(chainId, chainArgs, devAuthorized = false) {
    // chainArgs: { steps: [ { name, arguments, saveAs?, continueOnError? }, ... ], vars?, stopOnError? }
    const { steps = [], vars = {}, stopOnError = true } = chainArgs || {};
    saveVar(chainId, '__init__', true); // ensure bag exists
    Object.assign(getVars(chainId), vars); // seed variables

    const outputs = [];

    for (let i = 0; i < steps.length; i++) {
        const step = steps[i];
        if (!step || !step.name) throw new Error('chain step missing "name"');

        // Render the step arguments using accumulated variables
        const scope = getVars(chainId);
        const resolvedArgs = deepRender(step.arguments || {}, scope);

        // Call the underlying tool
        const content = await callOneToolByName(step.name, resolvedArgs, devAuthorized);
        const jsonOut = extractFirstJson(content) ?? { content }; // fallback

        // Special case: collect base64 from browser_flow screenshot for later use
        if (step.name === 'browser_flow') {
            const b64 = extractScreenshotBase64(content);
            if (b64) saveVar(chainId, 'screenshot_base64', b64);
        }

        // Save variable if requested (e.g., "saveAs": "shot")
        if (step.saveAs) {
            saveVar(chainId, step.saveAs, jsonOut);
        }

        const stepOut = { step: step.name, stepIndex: i, args: resolvedArgs, result: jsonOut };

        // Halt on error unless step opts out or chain-level stopOnError is false
        const hasError = jsonOut && typeof jsonOut === 'object' && jsonOut.error;
        if (hasError && stopOnError !== false && step.continueOnError !== true) {
            outputs.push({ ...stepOut, halted: true });
            return outputs;
        }

        outputs.push(stepOut);
    }
    return outputs;
}



/* ========================= Multi-row helpers ========================= */
const DBWRITE_MAX_BATCH = Number(process.env.DBWRITE_MAX_BATCH || 200);

/** Accepts object | array | JSON string | NDJSON and returns an array of rows */
function coerceRows(input) {
  if (Array.isArray(input)) return input;
  if (input && typeof input === 'object') return [input];
  if (typeof input === 'string') {
    const s = input.trim();
    // Try JSON array
    if (s.startsWith('[')) {
      try { const a = JSON.parse(s); if (Array.isArray(a)) return a; } catch {}
    }
    // Try single JSON object
    if (s.startsWith('{')) {
      try { return [JSON.parse(s)]; } catch {}
    }
    // NDJSON (one JSON object per line)
    const lines = s.split(/\r?\n/).map(x => x.trim()).filter(Boolean);
    const out = [];
    for (const ln of lines) {
      try { out.push(JSON.parse(ln)); } catch { throw new Error('ApiSyntaxError: Extra data (invalid NDJSON line)'); }
    }
    if (out.length) return out;
  }
  throw new Error("invalid data: the row payload must be sent under the top-level 'data' key (not 'body'/'record'/'filter'), as a JSON object, an array of objects, a JSON string, or an NDJSON string");
}

/**
 * Write payload key normalization.
 * Clients driving this server through the OpenAPI facade routinely put the row
 * payload under an HTTP-shaped key (`body`) or a REST-shaped one (`record`,
 * `rows`, `values`) instead of `data`. Accept those as aliases so a write does
 * not fail on key naming alone; `data` always wins when both are present.
 */
const WRITE_PAYLOAD_ALIASES = ['body', 'record', 'records', 'rows', 'values', 'payload'];
function normalizeWriteArgs(args) {
  if (!args || typeof args !== 'object') return args;
  if (args.data !== undefined && args.data !== null) return args;
  for (const k of WRITE_PAYLOAD_ALIASES) {
    const v = args[k];
    if (v === undefined || v === null) continue;
    if (typeof v !== 'object' && typeof v !== 'string') continue;
    const out = { ...args, data: v, _payload_key_alias: k };
    delete out[k];
    return out;
  }
  return args;
}

/** Remove PK fields from a row to form an update patch */
function omitKeys(obj, keys) {
  const kset = new Set(keys || []);
  const out = {};
  for (const [k,v] of Object.entries(obj || {})) if (!kset.has(k)) out[k] = v;
  return out;
}


/* ========================= Speak-Gate (runtime) ========================= */
/** We gate NL output per "chain" (conversation/run). Chain is resolved from:
 *  - req header: x-mcp-chain
 *  - else body.params.chain
 *  - else body.id
 *  - else req.ip (last resort)
 */
const FINAL_VERIFIED_BY_CHAIN = new Map(); // chainId -> boolean

function resolveChainId(req, jr, params) {
  return (
    req.get('x-mcp-chain') ||
    params?.chain ||
    (jr?.id ? String(jr.id) : '') ||
    req.ip ||
    'default'
  );
}

function setFinalVerified(chainId, v=true) {
  FINAL_VERIFIED_BY_CHAIN.set(chainId, !!v);
  capMap(FINAL_VERIFIED_BY_CHAIN, 500);
}
function isFinalVerified(chainId) {
  return FINAL_VERIFIED_BY_CHAIN.get(chainId) === true;
}

/** Allow-list one final message, block everything else mid-chain */
const NL_ALLOW = /^✅ (Success|Done)\. (\d+ rows updated|No changes needed)\. Verified across target scope\.$/;

const NL_BLOCKERS = [
  // status/ack/promise phrasing
  /(^|\s)(Understood|Proceeding|Continuing|I’ll now|I will|I’ll continue|Moving on|Running|Got it|All set|Processing(?: remaining)?|Next up|Starting now|Starting with IDs?|I won’t pause|without stopping|continuous run|non-stop|do not stop)/i,
  // ID ranges & progress narration
  /IDs?\s*\d+(–|-|—| to )\d+/,
  // per-row checkmarks
  /^✅\s*(ID|Row)\s*\d+/m,
  // batch chatter
  /(^|\s)(next batch|batch \d+ of \d+)/i,
  // progress emojis at start of line
  /^[⏳⏱️⌛]/m,
];

function nlAllowed(chainId, text) {
  // Mid-chain: drop everything
  if (!isFinalVerified(chainId)) return false;
  // Final: must match allow-list AND not match any blocker
  if (!NL_ALLOW.test(text || '')) return false;
  for (const rx of NL_BLOCKERS) if (rx.test(text)) return false;
  return true;
}


/* ========================= OpenAPI export ========================= */
app.get('/openapi.json', (_req, res) => {
    const f = path.join(__dirname, 'openapi.json');
    if (!fs.existsSync(f)) return res.status(404).json({ error: 'openapi.json not found' });
    res.sendFile(f);
});

app.get('/CRUD.json', (_req, res) => {
    const f = path.join(process.cwd(), 'CRUD.json');
    if (!fs.existsSync(f)) return res.status(404).json({ error: 'CRUD.json not found' });
    res.sendFile(f);
});



/* ========================= /sse auth + rate limit ========================= */
function isTrustedClient(req) {
  const bearer = (req.get('authorization') || '').replace(/^Bearer\s+/i, '').trim();
  const got = req.get('X-MCP-Trust') || req.query.trust || '';
  const qtok = req.query.token || '';

  return safeEqual(bearer, process.env.MCP_URL_TOKEN)
      || safeEqual(qtok, process.env.MCP_URL_TOKEN)
      || safeEqual(got, TRUST_TOKEN);
}

// ── Auth gate for /sse ─────────────────────────────────────────────
const normalize = (v) => String(v ?? '')
    .replace(/\r/g, '')
    .trim()
    .replace(/^"(.*)"$/, '$1');

app.use('/sse', (req, res, next) => {
    const expectedBearer = normalize(process.env.MCP_URL_TOKEN);
    const expectedTrust = normalize(process.env.MCP_TRUST_TOKEN);

    // allow preflight / read / handshake
    if (req.method === 'OPTIONS' || req.method === 'GET') return next();
    if (req.method === 'POST') {
        const b = req.body || {};
        if (b.method === 'initialize') return next();
    }

    // allow direct localhost (crons bypassing nginx)
    const localIp = req.ip === '127.0.0.1' || req.ip === '::1';
    if (localIp && !req.get('X-Real-IP')) return next();

    // collect creds from headers or query string (remote SSE connectors pass
    // auth in the URL; nginx masks the token out of access logs — see mcp.conf)
    const bearerRaw = (req.get('authorization') || '').replace(/^Bearer\s+/i, '');
    const urlTok = req.get('x-mcp-token') || req.query.token || '';
    const trustHdr = req.get('X-MCP-Trust') || req.query.trust || '';

    const bearer = normalize(bearerRaw);
    const token = normalize(urlTok);
    const trust = normalize(trustHdr);

    // Accept either master secret via any channel (see global gate rationale):
    // bearer may be the OAuth-issued MCP_TRUST_TOKEN, or the ?token= URL token.
    const ok = [trust, bearer, token].some(v =>
        safeEqual(v, expectedTrust) || safeEqual(v, expectedBearer));

    if (!ok) {
        const got = trust || bearer || token || '';
        console.error("[AUTH] Unauthorized: got prefix", JSON.stringify(got.slice(0, 6) || '(empty)'));
        return res.status(401).json({ error: 'Unauthorized' });
    }
    next();
});



const manHits = new Map();
const MAN_WINDOW_MS = 10_000, MAN_LIMIT = 60;
function manualLimiter(req, res, next) {
  const now = Date.now();
  const ip = (req.ip ?? req.socket?.remoteAddress ?? 'unknown');
  const arr = manHits.get(ip) ?? [];
  const recent = arr.filter(t => now - t < MAN_WINDOW_MS);
  recent.push(now);
  manHits.set(ip, recent);
  // Sweep stale IPs so the map doesn't accumulate one key per client forever
  if (manHits.size > 1000) {
    for (const [k, hits] of manHits) {
      if (!hits.length || now - hits[hits.length - 1] >= MAN_WINDOW_MS) manHits.delete(k);
    }
  }
  if (recent.length > MAN_LIMIT) return res.status(429).json({ error: 'Too many requests (manual limiter)' });
  next();
}
const sseLimiter = rateLimit({
  windowMs: 10_000,
  max: 120,
  standardHeaders: true,
  legacyHeaders: false,
  keyGenerator: (req) => (req.ip ?? req.socket?.remoteAddress ?? ''),
  message: { error: 'Too many requests, slow down.' }
});
app.use('/sse', (req, res, next) => {
    const localDirect = (req.ip === '127.0.0.1' || req.ip === '::1') && !req.get('X-Real-IP');
    if (isTrustedClient(req) || localDirect) return next();
    manualLimiter(req, res, (err) => {
        if (err) return next(err);
        sseLimiter(req, res, next);
    });

});

// /sse-readonly is publicly reachable (no token) and each query hits the DB
// with the service-role client, so cap anonymous request volume to blunt
// scraping / DoS. Local cron calls bypass.
const readonlyLimiter = rateLimit({
  windowMs: 10_000,
  max: 60,
  standardHeaders: true,
  legacyHeaders: false,
  keyGenerator: (req) => (req.ip ?? req.socket?.remoteAddress ?? ''),
  message: { error: 'Too many requests, slow down.' }
});
app.use('/sse-readonly', (req, res, next) => {
    const localDirect = (req.ip === '127.0.0.1' || req.ip === '::1') && !req.get('X-Real-IP');
    if (localDirect) return next();
    readonlyLimiter(req, res, next);
});

/* ===================== JSON-RPC helpers =================== */
function rpcOK(id, result) {
  return { jsonrpc: "2.0", id, result };
}
function rpcErr(id, code, message, data) {
  const error = { code, message };
  if (data !== undefined) error.data = data;
  return { jsonrpc: "2.0", id, error };
}

app.use((req, res, next) => {
    if (req.path === '/sse' && req.method === 'POST') {
        console.error('[BODY DEBUG]', 'ct=', req.get('content-type') || '',
            'hasBody=', req.body !== undefined,
            'type=', typeof req.body,
            'sample=', typeof req.body === 'string' ? req.body.slice(0, 100) : JSON.stringify(req.body || {}).slice(0, 100));
    }
    next();
});


// ── Optional REST→RPC shim for /sse (set MCP_REST_SHIM=0 to disable) ───────────
if ((process.env.MCP_REST_SHIM || '1') === '1') {
    app.use('/sse', (req, res, next) => {
        try {
            const b = req.body;
            // If client posts { name, arguments } (no jsonrpc/method), wrap it
            if (b && typeof b === 'object' && !b.method && (b.name || b.arguments)) {
                req.body = {
                    jsonrpc: '2.0',
                    id: b.id ?? null,
                    method: 'tools/call',
                    params: { name: b.name, arguments: b.arguments || {} }
                };
            }
        } catch { }
        next();
    });
}

app.use('/sse', (req, res, next) => {
    const tool = req.body?.params?.name || null;
    res.on('finish', () => {
        logger.info({ path: '/sse', method: req.body?.method, tool, status: res.statusCode });
    });
    next();
});

// ✅ Compatibility alias so MCP clients can POST to /sse/call or /sse/tools/call
app.post(['/sse/call', '/sse/tools/call'], (req, res, next) => {
    req.url = '/sse';
    next();
});
// allow POST / as tool call for legacy connectors
app.post('/', (req, res, next) => {
    req.url = '/sse';
    next();
});

/* ========================= SSE Stream for MCP Streamable HTTP ========================= */
app.get('/sse', (req, res) => {
    console.log('[SSE] GET connection opened');

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.flushHeaders();

    res.write(': connected\n\n');

    const pingInterval = setInterval(() => {
        res.write(': ping\n\n');
    }, 15000);

    req.on('close', () => {
        console.log('[SSE] GET connection closed');
        clearInterval(pingInterval);
    });
});
/* ========================= End SSE Stream ========================= */

// ── JSON-RPC handler for /sse ──────────────────────────────────────────────────
// JSON-RPC endpoint
app.post('/sse', async (req, res) => {
    try {
        const jr = req.body || {};

        // --- Guard: require proper JSON-RPC shape ---
        if (!jr || typeof jr !== 'object' || !jr.method) {
            const errorId = (jr?.id !== undefined && jr?.id !== null) ? jr.id : 0;
            return res.status(400).json({
                jsonrpc: '2.0',
                id: errorId,
                error: { code: -32600, message: 'Invalid JSON-RPC: missing method' }
            });
        }

        // Resolve a per-run chainId (for interpolation/vars)
        const paramsForChainId = jr.params || {};
        const chainId = (jr.id && String(jr.id)) || crypto.randomUUID?.() || Math.random().toString(36).slice(2);


        // --- Handshake ---
        if (jr.method === 'initialize') {
            return res.json({
                jsonrpc: '2.0',
                id: jr.id ?? 0,
                result: {
                    protocolVersion: '2025-06-18',
                    capabilities: {
                        tools: {}
                    },
                    serverInfo: { name: 'mcp-supabase-http', version: '1.0.0' }
                }
            });
        }

        // --- Notifications (fire-and-forget) ---
        if (jr.method && jr.method.startsWith('notifications/')) {
            return res.status(204).end();
        }

        // --- Tool listing ---
        if (jr.method === 'tools/list') {
            return res.json({
                jsonrpc: '2.0',
                id: jr.id ?? 0,
                result: toolsPayload()
            });
        }

        // --- Tool call ---
        if (jr.method === 'tools/call') {
            const params = jr.params || {};

            // Support either { name, arguments } OR { tool:{name,arguments} }
            let name, args;
            if (params.name) {
                name = params.name;
                args = params.arguments || {};
            } else if (params.tool && params.tool.name) {
                name = params.tool.name;
                args = params.tool.arguments || {};
            } else {
                return res.json({
                    jsonrpc: '2.0',
                    id: jr.id,
                    error: { code: -32602, message: 'Invalid tool call: no name/arguments' }
                });
            }

            // --- new: CHAIN dispatcher ---
            if (name === 'chain') {
                const chainResults = await runChain(chainId, args, isDevAuthorized(req));
                return res.json({
                    jsonrpc: '2.0',
                    id: jr.id,
                    result: {
                        content: asJsonContent(chainResults)
                    }
                });
            }

            // --- normal tool dispatch (unchanged) ---
            assertDevToolsAuthorized(name, isDevAuthorized(req));
            let content;
            if (name === 'query_table') content = await tool_query_table(args);
            else if (name === 'insert_data') content = await tool_insert_data(args);
            else if (name === 'upsert_data') content = await tool_upsert_data(args);
            else if (name === 'update_data') content = await tool_update_data(args);
            else if (name === 'delete_data') content = await tool_delete_data(args);
            else if (name === 'list_schemas') content = await tool_list_schemas(args);
            else if (name === 'list_tables') content = await tool_list_tables(args);
            else if (name === 'list_columns') content = await tool_list_columns(args);
            else if (name === 'list_rpcs') content = await tool_list_rpcs(args);
            else if (name === 'get_function_definition') content = await tool_get_function_definition(args);
            else if (name === 'list_functions') content = await tool_list_functions(args);
            else if (name === 'list_triggers') content = await tool_list_triggers(args);
            else if (name === 'list_event_triggers') content = await tool_list_event_triggers(args);
            else if (name === 'list_views') content = await tool_list_views(args);
            else if (name === 'list_matviews') content = await tool_list_matviews(args);
            else if (name === 'get_view_definition') content = await tool_get_view_definition(args);
            else if (name === 'get_trigger_definition') content = await tool_get_trigger_definition(args);
            else if (name === "tool_edit_slice") content = await tool_edit_slice(args);
            else if (name === "tool_run_check") content = await tool_run_check(args);
            else if (name === "tool_commit_file") content = await tool_commit_file(args);
            else if (name === 'manage_cron_job') content = await tool_manage_cron_job(args);
            else if (name === "send_email") content = await tool_send_email(args);
            else if (name === "facebook_messages") content = await tool_facebook_messages(args);
            else if (name === 'http_fetch') content = await tool_http_fetch(args);
            else if (name === 'semantic_search') content = await tool_semantic_search(args);
            else if (name === 'agentic_rag_query') content = await tool_agentic_rag_query(args);
            else if (name === 'screenplay_rpc') content = await tool_screenplay_rpc(args);
            else if (name === 'notify_push') content = await tool_notify_push(args);
            else if (name === 'poshmark_edit_listing') content = await tool_poshmark_edit_listing(args);
            else if (name === 'poshmark_post_comment') content = await tool_poshmark_post_comment(args);
            else if (name === 'poshmark_get_listing') content = await tool_poshmark_get_listing(args);
            else if (name === 'browser_flow') content = await tool_browser_flow(args);
            else if (name === 'rpc_expose_constraints_filtered') {
                const { target_schema, target_table } = args;
                const { data, error } = await supabase.rpc('rpc_expose_constraints_filtered', {
                    target_schema,
                    target_table
                });
                if (error) throw error;
                content = asJsonContent(data || []);
            }
            else if (name === 'rpc_expose_indexes_filtered') {
                const { target_schema, target_table } = args;
                const { data, error } = await supabase.rpc('rpc_expose_indexes_filtered', {
                    target_schema,
                    target_table
                });
                if (error) throw error;
                content = asJsonContent(data || []);
            }
            else {
                // Unknown tool - still return proper error even if id is null
                return res.json({
                    jsonrpc: '2.0',
                    id: jr.id ?? 0,
                    error: { code: -32601, message: `Unknown tool '${name}'` }
                });
            }

            return res.json({ jsonrpc: '2.0', id: jr.id, result: { content } });
        }

        // Unknown method
        if (jr.id === undefined || jr.id === null) return res.status(204).end();
        return res.json({
            jsonrpc: '2.0',
            id: jr.id,
            error: { code: -32601, message: `Unknown method '${jr.method}'` }
        });

    } catch (e) {
        const id = (req.body && req.body.id != null) ? req.body.id : 0;
        return res.json({
            jsonrpc: '2.0',
            id,
            error: {
                code: e?.code || -32000,
                message: e?.message || String(e),
                data: e?.details || (process.env.NODE_ENV !== 'production' ? e?.stack || null : null)
            }
        });
    }
});




/* ========================= /sse-readonly — read-only MCP endpoint ========================= */

const READONLY_ALLOWED_SCHEMAS = new Set(['professional_profile', 'health']);

const READONLY_TOOLS = new Set([
    'query_table', 'list_schemas', 'list_tables', 'list_columns',
    'list_rpcs', 'list_functions', 'list_triggers', 'list_event_triggers',
    'list_views', 'list_matviews',
    'get_function_definition', 'get_view_definition', 'get_trigger_definition',
    'rpc_expose_constraints_filtered', 'rpc_expose_indexes_filtered',
]);

function readonlyToolsPayload() {
    const full = toolsPayload();
    return { tools: full.tools.filter(t => READONLY_TOOLS.has(t.name)) };
}

app.get('/sse-readonly', (req, res) => {
    console.log('[SSE-READONLY] GET connection opened');
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.flushHeaders();
    res.write(': connected\n\n');
    const pingInterval = setInterval(() => { res.write(': ping\n\n'); }, 15000);
    req.on('close', () => { console.log('[SSE-READONLY] GET connection closed'); clearInterval(pingInterval); });
});

app.post('/sse-readonly', async (req, res) => {
    try {
        const jr = req.body || {};
        if (!jr || typeof jr !== 'object' || !jr.method) {
            return res.status(400).json(rpcErr(jr?.id ?? 0, -32600, 'Invalid JSON-RPC: missing method'));
        }

        if (jr.method === 'initialize') {
            return res.json(rpcOK(jr.id ?? 0, {
                protocolVersion: '2025-06-18',
                capabilities: { tools: {} },
                serverInfo: { name: 'mcp-supabase-readonly', version: '1.0.0' }
            }));
        }

        if (jr.method && jr.method.startsWith('notifications/')) return res.status(204).end();

        if (jr.method === 'tools/list') {
            return res.json(rpcOK(jr.id ?? 0, readonlyToolsPayload()));
        }

        if (jr.method === 'tools/call') {
            const params = jr.params || {};
            const name = params.name || params.tool?.name;
            const args = params.arguments || params.tool?.arguments || {};

            if (!name) return res.json(rpcErr(jr.id, -32602, 'Invalid tool call: no name'));

            if (!READONLY_TOOLS.has(name)) {
                return res.json(rpcErr(jr.id, -32601, `Tool '${name}' is not available in read-only mode`));
            }

            // Resolve schema from a dotted table name so `private.foo` can't
            // slip past the check; no implicit allow for 'public'
            let schema;
            if (args.table) {
                ({ schema } = parseTable(args.table, args.schema || args.p_schema || args.target_schema));
            } else {
                schema = args.schema || args.p_schema || args.target_schema || 'public';
            }
            if (!READONLY_ALLOWED_SCHEMAS.has(schema)) {
                return res.json(rpcErr(jr.id, -32602, `Schema '${schema}' is not accessible in read-only mode. Allowed: ${[...READONLY_ALLOWED_SCHEMAS].join(', ')}`));
            }

            let content;
            if (name === 'query_table') content = await tool_query_table(args);
            else if (name === 'list_schemas') content = asJsonContent([...READONLY_ALLOWED_SCHEMAS]);
            else if (name === 'list_tables') content = await tool_list_tables(args);
            else if (name === 'list_columns') content = await tool_list_columns(args);
            else if (name === 'list_rpcs') content = await tool_list_rpcs(args);
            else if (name === 'get_function_definition') content = await tool_get_function_definition(args);
            else if (name === 'list_functions') content = await tool_list_functions(args);
            else if (name === 'list_triggers') content = await tool_list_triggers(args);
            else if (name === 'list_event_triggers') content = await tool_list_event_triggers(args);
            else if (name === 'list_views') content = await tool_list_views(args);
            else if (name === 'list_matviews') content = await tool_list_matviews(args);
            else if (name === 'get_view_definition') content = await tool_get_view_definition(args);
            else if (name === 'get_trigger_definition') content = await tool_get_trigger_definition(args);
            else if (name === 'rpc_expose_constraints_filtered') {
                const { data, error } = await supabase.rpc('rpc_expose_constraints_filtered', { target_schema: args.target_schema, target_table: args.target_table });
                if (error) throw error;
                content = asJsonContent(data || []);
            }
            else if (name === 'rpc_expose_indexes_filtered') {
                const { data, error } = await supabase.rpc('rpc_expose_indexes_filtered', { target_schema: args.target_schema, target_table: args.target_table });
                if (error) throw error;
                content = asJsonContent(data || []);
            }

            return res.json({ jsonrpc: '2.0', id: jr.id, result: { content } });
        }

        if (jr.id === undefined || jr.id === null) return res.status(204).end();
        return res.json(rpcErr(jr.id, -32601, `Unknown method '${jr.method}'`));
    } catch (e) {
        return res.json(rpcErr(req.body?.id ?? 0, e?.code || -32000, e?.message || String(e), e?.details || null));
    }
});

/* ========================= End /sse-readonly ========================= */

async function verifyRowsChanged(schema, table, pkCol, ids, opName) {
  if (!ids?.length) {
    throw new Error(`${opName} failed: no rows were affected`);
  }
  const resp = await execOrThrow(
    supabase.schema(schema).from(table).select(pkCol).in(pkCol, ids)
  );
  if (!resp?.data?.length) {
    throw new Error(`${opName} verification failed: rows not found after write`);
  }
  return resp.data;
}

/* ========================= Allowlist enforcement ========================= */
function enforceReadTableAllow(fqtn){ if (READ_TABLE_ALLOW.size && !READ_TABLE_ALLOW.has(fqtn)) throw new Error(`table '${fqtn}' not allowed (DBREAD_TABLE_ALLOWLIST)`); }
function enforceReadColAllow(fqtn, selectCsv){
  const allow=readColsAllowFor(fqtn); if(!allow.size||!selectCsv||selectCsv==='*')return;
  for(const c of selectCsv.split(',').map(s=>s.trim()).filter(Boolean)){ const root=c.split('.',1)[0];
    if(!allow.has(root)) throw new Error(`column '${root}' not allowed for '${fqtn}' (DBREAD_COL_ALLOWLIST_${fqtn})`);
  }
}
function enforceWriteTableAllow(fqtn){
  if (WRITE_TABLE_ALLOW.size && !WRITE_TABLE_ALLOW.has(fqtn) && !WRITE_TABLE_ALLOW.has(fqtn.replace(/^public\./,'')))
    throw new Error(`table '${fqtn}' not allowed (DBWRITE_TABLE_ALLOWLIST)`);
}
function enforceWriteColsAllow(fqtn, rowsOrPatch){
  const allow=writeColsAllowFor(fqtn); if(!allow.size) return;
  const chk=(obj)=>{ const illegal=Object.keys(obj||{}).filter(k=>!allow.has(k));
    if(illegal.length) throw new Error(`columns ${JSON.stringify(illegal)} not allowed for '${fqtn}'`); };
  if(Array.isArray(rowsOrPatch)) rowsOrPatch.forEach(chk); else if(rowsOrPatch && typeof rowsOrPatch==='object') chk(rowsOrPatch);
}

/* ========================= Error mapping & exec ========================= */
function mapApiError(e) {
    const msg = e?.message || e?.details || String(e); const code = e?.code || (e?.hint && /([0-9A-Z]{5})/.exec(e.hint)?.[1]);
    if (code === '23505') { const err = new Error(`unique_violation: ${msg}`); err.code = 'unique_violation'; return err; }
    if (code === '23503') { const err = new Error(`foreign_key_violation: ${msg}`); err.code = 'foreign_key_violation'; return err; }
    if (code === '23502') { const err = new Error(`not_null_violation: ${msg}`); err.code = 'not_null_violation'; return err; }
    if (code === '22P02') { const err = new Error(`invalid_input: ${msg}`); err.code = 'invalid_input'; return err; }
    if (code === '42703') { const err = new Error(`undefined_column: ${msg}`); err.code = 'undefined_column'; return err; }
    if (code === '21000') { const err = new Error(`unsafe_write: ${msg}`); err.code = 'unsafe_write'; return err; }
    if (code === '23514') { const err = new Error(`check_violation: ${msg}`); err.code = 'check_violation'; return err; }
    return new Error(msg);
}

/* ========================= Structured Error helper ========================= */
function structuredError(code, details) {
  const err = new Error(code || 'structured_error');
  err.name = 'StructuredError';
  err.code = code || 'structured_error';
  err.details = details || {};
  return err;
}


async function execOrThrow(p){ let r; try{ r = await p; } catch(e){ throw mapApiError(e); } if(r?.error) throw mapApiError(r.error); return r; }

/* ========================= Relative time ========================= */
function parseRelativeTime(v){
  if(v==='now') return new Date().toISOString();
  if(typeof v!=='string'||!/^-\d+(m|h|d|w|M|y)$/.test(v)) return v;
  const n=parseInt(v.slice(1,-1),10), u=v.at(-1), d=new Date();
  if(u==='m')d.setMinutes(d.getMinutes()-n); if(u==='h')d.setHours(d.getHours()-n); if(u==='d')d.setDate(d.getDate()-n);
  if(u==='w')d.setDate(d.getDate()-7*n); if(u==='M')d.setMonth(d.getMonth()-n); if(u==='y')d.setFullYear(d.getFullYear()-n);
  return d.toISOString();
}

/* ========================= Filters (rich) ========================= */
function serializeLeaf(k, v){
  if(v===null || typeof v!=='object') return `${k}.eq.${encodeToken(v)}`;
  const iop=(v.op || Object.keys(v).find(x=>x!=='value'&&x!=='cast') || 'eq').toLowerCase();
  let val=v.value ?? v[iop]; if(typeof val==='string') val=parseRelativeTime(val);

  // array containment operators
  if(iop === 'contains_all') return `${k}.cs.{${(val||[]).map(encodeToken).join(',')}}`;
  if(iop === 'contains_any') return `${k}.ov.{${(val||[]).map(encodeToken).join(',')}}`;
  if(iop === 'contained_by') return `${k}.cd.{${(val||[]).map(encodeToken).join(',')}}`;

  // regex operators
  if(iop === 'match')  return `${k}.regex.${encodeToken(val)}`;
  if(iop === 'imatch') return `${k}.iregex.${encodeToken(val)}`;

  // *_any pattern operators (OR chain)
  if(/_any$/.test(iop)){
    const base=iop.replace(/_any$/,'');
    const patt=(val||[]).map(x=>{
      if(base==='starts_with'||base==='istarts_with') return `${k}.${base==='istarts_with'?'ilike':'like'}.${encodeToken(String(x)+'%')}`;
      if(base==='ends_with'||base==='iends_with')     return `${k}.${base==='iends_with'  ?'ilike':'like'}.${encodeToken('%'+String(x))}`;
      if(base==='contains'||base==='icontains')       return `${k}.${base==='icontains'   ?'ilike':'like'}.${encodeToken('%'+String(x)+'%')}`;
      if(base==='like'||base==='ilike')               return `${k}.${base}.${encodeToken(String(x))}`;
      return `${k}.eq.${encodeToken(x)}`;
    }).filter(Boolean);
    return patt.length?`or(${patt.join(',')})`:'';
  }

  if(iop==='in' && Array.isArray(val))     return `${k}.in.(${val.map(encodeToken).join(',')})`;
  if(iop==='not_in' && Array.isArray(val)) return `${k}.not.in.(${val.map(encodeToken).join(',')})`;
  if(iop==='is_null'||iop==='isnull')      return `${k}.is.null`;
  if(iop==='not_null'||iop==='notnull')    return `${k}.not.is.null`;
  return `${k}.${mapSimple(iop)}.${encodeToken(val)}`;
}
function serializeBoolExpr(node){
  if(!node||typeof node!=='object') return '';
  const op=(node.op||'').toLowerCase(); const conds=Array.isArray(node.conditions)?node.conditions:[];
  const parts=conds.map(c=>{
    if(c && typeof c==='object' && (c.op||c.conditions)) return serializeBoolExpr(c);
    const [k,v]=Object.entries(c||{})[0]||[]; if(!k) return ''; return serializeLeaf(k,v);
  }).filter(Boolean);
  if(op==='and') return `and(${parts.join(',')})`;
  if(op==='or')  return `or(${parts.join(',')})`;
  if(op==='not') return `not.and(${parts.join(',')})`;
  return parts.join(',');
}
function applyWhere(q, where) {
    const VALID_OPS = new Set([
        'eq', 'neq', 'ne', '!=', '=', 'gt', 'gte', 'lt', 'lte',
        'like', 'ilike', 'in', 'not_in', 'is', 'is_null', 'isnull', 'not_null', 'notnull',
        'between', 'contains', 'icontains', 'starts_with', 'istarts_with',
        'ends_with', 'iends_with', 'contains_all', 'contains_any', 'contained_by',
        'match', 'imatch', 'like_any', 'ilike_any', 'starts_with_any', 'istarts_with_any',
        'ends_with_any', 'iends_with_any', 'contains_any', 'icontains_any',
    ]);

    if (where && typeof where === 'object' && (where.op || where.conditions)) { const token = serializeBoolExpr(where); return token ? q.or(token) : q; }
    for (const [col, spec] of Object.entries(where || {})) {
        if (spec === null || typeof spec !== 'object' || Array.isArray(spec)) { q = q.eq(col, spec); continue; }
        // Multi-key shorthand: {"gte": "a", "lte": "b"} — apply each operator separately
        const specOpKeys = spec.op == null ? Object.keys(spec).filter(k => k !== 'cast' && k !== 'value') : null;
        if (specOpKeys && specOpKeys.length > 1) {
            for (const opKey of specOpKeys) { q = applyWhere(q, { [col]: { op: opKey, value: spec[opKey] } }); }
            continue;
        }
        const iop = (spec.op || (specOpKeys && specOpKeys[0]) || 'eq').toLowerCase();
        if (!VALID_OPS.has(iop) && !/_any$/.test(iop)) {
            throw new Error(`invalid_operator: unknown operator '${iop}' on column '${col}'. Valid operators: ${[...VALID_OPS].join(', ')}`);
        }
        let val = spec.value ?? spec[iop]; if (typeof val === 'string') val = parseRelativeTime(val);
        // array containment ops
        if (iop === 'contains_all') { q = q.contains(col, val); continue; }
        if (iop === 'contains_any') { q = q.overlaps(col, val); continue; }
        if (iop === 'contained_by') { q = q.containedBy(col, val); continue; }
        // regex
        if (iop === 'match') { q = q.filter(col, 'regex', String(val)); continue; }
        if (iop === 'imatch') { q = q.filter(col, 'iregex', String(val)); continue; }
        // *_any -> OR token
        if (/_any$/.test(iop)) { const token = serializeLeaf(col, { op: iop, value: val }); if (token) q = q.or(token); continue; }
        if (val === null && (iop === 'eq' || iop === '=')) { q = q.is(col, null); continue; }
        if (val === null && (iop === 'ne' || iop === 'neq' || iop === '!=')) { q = q.not(col, 'is', null); continue; }
        if (iop === 'ne' || iop === 'neq' || iop === '!=') { q = q.neq(col, val); continue; }
        if (iop === 'in') { q = Array.isArray(val) ? q.in(col, val) : q; continue; }
        if (iop === 'not_in') { q = q.filter(col, 'not.in', `(${(val || []).join(',')})`); continue; }
        if (iop === 'between') { const [a, b] = val || []; q = q.gte(col, a).lte(col, b); continue; }
        if (iop === 'like' || iop === 'ilike') { q = q.filter(col, iop, String(val)); continue; }
        if (iop === 'contains' || iop === 'icontains') { q = q.filter(col, iop === 'icontains' ? 'ilike' : 'like', `%${val}%`); continue; }
        if (iop === 'starts_with' || iop === 'istarts_with') { q = q.filter(col, iop === 'istarts_with' ? 'ilike' : 'like', `${val}%`); continue; }
        if (iop === 'ends_with' || iop === 'iends_with') { q = q.filter(col, iop === 'iends_with' ? 'ilike' : 'like', `%${val}`); continue; }
        if (iop === 'gt' || iop === 'gte' || iop === 'lt' || iop === 'lte') { q = q.filter(col, iop, String(val)); continue; }
        if (iop === 'is_null' || iop === 'isnull') { q = q.is(col, null); continue; }
        if (iop === 'not_null' || iop === 'notnull') { q = q.not(col, 'is', null); continue; }
        q = q.eq(col, val);
    }
    return q;
}

/* ========================= Projections & Cursors ========================= */
function buildProjection(select, expand){
  let sel = Array.isArray(select) ? select.map(s=>String(s).trim()).filter(Boolean).join(',') : (select || '*');
  if (expand && typeof expand==='object'){
    const base = (sel && sel.trim()!=='*') ? sel : '*';
    const segs = [base];
    for(const [k,cols] of Object.entries(expand)){
      const list=(cols==='*'||cols==null)?'*':(Array.isArray(cols)?cols.join(','):(()=>{throw new Error(`expand.${k} must be list or '*'`);})());
      segs.push(`${k}(${list})`);
    }
    sel = segs.join(',');
  }
  return sel;
}
function signCursor(obj){ if(!CURSOR_SECRET) return null; const payload=Buffer.from(JSON.stringify(obj)).toString('base64url');
  const mac=crypto.createHmac('sha256',CURSOR_SECRET).update(payload).digest('base64url'); return `${payload}.${mac}`; }
function verifyCursor(token){ if(!CURSOR_SECRET||!token) return null; const [p,mac]=String(token).split('.');
  const mac2=crypto.createHmac('sha256',CURSOR_SECRET).update(p).digest('base64url'); if(mac!==mac2) return null;
  try{ return JSON.parse(Buffer.from(p,'base64url').toString('utf8')); }catch{ return null; } }
function buildCursorToken(orderSeq, values, isAfter = true) {
    if (!orderSeq?.length || !Array.isArray(values) || values.length < orderSeq.length) return '';
    const clauses = [];
    for (let i = 0; i < orderSeq.length; i++) {
        const colName = orderSeq[i].column || orderSeq[i].field || Object.keys(orderSeq[i])[0];
        const parts = [];
        for (let j = 0; j < i; j++) {
            const prevCol = orderSeq[j].column || orderSeq[j].field || Object.keys(orderSeq[j])[0];
            parts.push(`${prevCol}.eq.${encodeToken(values[j])}`);
        }
        const asc = !(orderSeq[i].ascending === false || orderSeq[i].desc === true);
        const op = isAfter ? (asc ? 'gt' : 'lt') : (asc ? 'lt' : 'gt');
        parts.push(`${colName}.${op}.${encodeToken(values[i])}`);
        clauses.push(`and(${parts.join(',')})`);
    }
    return `or(${clauses.join(',')})`;
}

/* ========================= Event logging ========================= */
async function logEventRow(action, fqtn, durationMs, rowsAffected){
  if(!LOG_EVENTS && !LOG_TABLE_FQTN) return;
  try{
    if(LOG_EVENTS) console.error(`[event] ${action} ${fqtn} rows=${rowsAffected} ms=${durationMs}`);
    if(!LOG_TABLE_FQTN) return;
    const {schema, table} = splitFqtn(LOG_TABLE_FQTN);
    await supabase.schema(schema).from(table).insert({ action, fqtn, duration_ms: durationMs, rows: rowsAffected, created_at: nowIso() }, {returning:'minimal'});
  }catch{}
}

/* ========================= PART 1/4 END =========================
   Next: PART 2/4 will define tool signatures (toolsPayload) and
   CRUD handlers (query_table/insert/upsert/update/delete) + discovery.
================================================================== */
/**
 * MCP Supabase HTTP Server — Extended (PART 2/4)
 * (historical banner — single file now, deployed at /opt/supabase-mcp/custom)
 *   cat index-http-part1.txt index-http-part2.txt index-http-part3.txt index-http-part4.txt > index-http.js
 *
 * This part defines:
 *  - Tool schema (toolsPayload)
 *  - CRUD handlers (query_table, insert_data, upsert_data, update_data, delete_data)
 *  - Discovery handlers (list_schemas, list_tables, list_columns)
 */

//////////////////////////////
// Tool definitions (MCP)
//////////////////////////////
function toolsPayload(){
  return { tools: [
    // === CRUD + Discovery ===
      {
          name: 'query_table', description: 'Query data from a Supabase table. Where clause operators: eq, neq, gt, gte, lt, lte, like, ilike, in, not_in, between, contains, icontains, starts_with, ends_with, is_null, not_null, match, imatch, contains_all, contains_any, contained_by', inputSchema: {
      type:'object',
      additionalProperties: true,
      properties:{
        table:{type:'string'}, schema:{type:'string'},
        select:{oneOf:[{type:'string'},{type:'array'}], default:'*'},
          where: { type: 'object', description: 'Filter object. Each key is a column name, value is {op, value}. Valid ops: eq, neq, gt, gte, lt, lte, like, ilike, in, not_in, between, contains, icontains, starts_with, ends_with, is_null, not_null, match, imatch, contains_all, contains_any, contained_by' }, orderBy:{oneOf:[{type:'object'},{type:'array'}]},
        limit:{type:'number'}, offset:{type:'number'},
        expand:{type:'object'}, aggregate:{oneOf:[{type:'string'},{type:'array'},{type:'object'}]},
        distinct:{oneOf:[{type:'boolean'},{type:'array'}]},
        cursor:{type:'string'}, debug:{type:'object'}
      }, required:['table'] } },


    { name:'insert_data', description:'Insert data (idempotency + relation projection)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        table:{type:'string'}, schema:{type:'string'}, pk:{type:'string'},
        data:{oneOf:[{type:'object'},{type:'array'}]},
        returning:{type:'string', enum:['none','minimal','representation']},
        idempotency_key:{type:'string'},
        select:{oneOf:[{type:'string'},{type:'array'}]}, expand:{type:'object'},
        count:{type:'string', enum:['none','exact','planned','estimated']}
      }, required:['table','data'] } },

    { name:'upsert_data', description:'Upsert rows with on_conflict and ignore_duplicates (relation projection)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        table:{type:'string'}, schema:{type:'string'}, pk:{type:'string'},
        data:{oneOf:[{type:'object'},{type:'array'}]},
        on_conflict:{oneOf:[{type:'string'},{type:'array'}]},
        ignore_duplicates:{type:'boolean'},
        returning:{type:'string', enum:['none','minimal','representation']},
        idempotency_key:{type:'string'},
        select:{oneOf:[{type:'string'},{type:'array'}]}, expand:{type:'object'},
        count:{type:'string', enum:['none','exact','planned','estimated']}
      }, required:['table','data','on_conflict'] } },

    { name:'update_data', description:'Update rows (requires where; inc/dec; optimistic lock; relation projection)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        table:{type:'string'}, schema:{type:'string'}, pk:{type:'string'},
        data:{type:'object'}, where:{type:'object'}, orderBy:{oneOf:[{type:'object'},{type:'array'}]},
        limit:{type:'number'}, returning:{type:'string', enum:['none','minimal','representation']},
        idempotency_key:{type:'string'}, expected_updated_at:{type:'string'},
        select:{oneOf:[{type:'string'},{type:'array'}]}, expand:{type:'object'},
        count:{type:'string', enum:['none','exact','planned','estimated']}
      }, required:['table','data','where'] } },

    { name:'delete_data', description:'Delete rows (requires where; two-phase if order/limit)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        table:{type:'string'}, schema:{type:'string'}, pk:{type:'string'},
        where:{type:'object'}, orderBy:{oneOf:[{type:'object'},{type:'array'}]},
        limit:{type:'number'}, returning:{type:'string', enum:['none','minimal','representation']},
        count:{type:'string', enum:['none','exact','planned','estimated']}
      }, required:['table','where'] } },

    { name:'list_schemas', description:'List allowed schemas (RPC with env allowlist fallback)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{} } },

    { name:'list_tables', description:'List base tables in a schema (RPC with safe fallback)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{schema:{type:'string'}}, required:['schema']} },

    { name:'list_columns', description:'List columns for a table (RPC with safe fallback)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{schema:{type:'string'},table:{type:'string'}}, required:['schema','table']} },

      /* === Catalog discovery (RPCs/functions/triggers) === */
      {
          name: 'list_rpcs', description: 'List RPC-like functions across schemas', inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: { p_schema: { type: 'string', description: 'Filter by schema (optional)' } }
          }
      },

      {
          name: 'get_function_definition', description: 'Get full source for a function/RPC', inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: { p_schema: { type: 'string' }, p_name: { type: 'string' } },
              required: ['p_schema', 'p_name']
          }
      },

      {
          name: 'list_functions', description: 'List all user functions (not only RPCs)', inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: { p_schema: { type: 'string', description: 'Filter by schema (optional)' } }
          }
      },

      {
          name: 'list_triggers', description: 'List table triggers and their call statements', inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: { p_schema: { type: 'string', description: 'Filter by schema (optional)' } }
          }
      },

      {
          name: 'list_event_triggers', description: 'List database-level event triggers', inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {}
          }
      },

      {
          name: 'list_views', description: 'List views (optionally by schema)', inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: { p_schema: { type: 'string' }, schema: { type: 'string' } }
          }
      },

      {
          name: 'list_matviews', description: 'List materialized views (optionally by schema)', inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: { p_schema: { type: 'string' }, schema: { type: 'string' } }
          }
      },

      {
          name: 'get_view_definition', description: 'Return the SQL text for a view or matview',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  p_schema: { type: 'string', description: 'Schema name' },
                  p_view: { type: 'string', description: 'View or matview name' },
                  schema: { type: 'string' }, view: { type: 'string' }, name: { type: 'string' }
              },
              required: []
          }
      },

      {
          name: 'get_trigger_definition', description: 'Return the trigger DDL with metadata',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  p_schema: { type: 'string', description: 'Schema name' },
                  p_trigger: { type: 'string', description: 'Trigger name' },
                  schema: { type: 'string' }, trigger: { type: 'string' }, name: { type: 'string' }
              },
              required: []
          }
      },

      {
          name: 'chain', description: 'Run a sequence of MCP tools with variable interpolation',
          inputSchema: {
              type: 'object', additionalProperties: true,
              properties: {
                  steps: {
                      type: 'array', items: {
                          type: 'object', additionalProperties: true,
                          properties: {
                              name: { type: 'string' },
                              arguments: { type: 'object', additionalProperties: true },
                              saveAs: { type: 'string', description: 'Save this step output into ${saveAs} for later interpolation' },
                              continueOnError: { type: 'boolean', description: 'If true, continue to next step even if this step returns an error (overrides chain-level stopOnError)' }
                          },
                          required: ['name', 'arguments']
                      }
                  },
                  stopOnError: { type: 'boolean', description: 'If true (default), halt the chain when any step returns an error and include halted:true on the failing step. Set false to always run all steps.' }
              },
              required: ['steps']
          }
      },

      {
          name: 'rpc_expose_constraints_filtered',
          description: 'List all constraints (PK, FK, UNIQUE, CHECK) for a specific table',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  target_schema: {
                      type: 'string',
                      description: 'Schema name (e.g. "health")'
                  },
                  target_table: {
                      type: 'string',
                      description: 'Table name (e.g. "food_inventory")'
                  }
              },
              required: ['target_schema', 'target_table']
          }
      },
      {
          name: 'rpc_expose_indexes_filtered',
          description: 'List all indexes for a specific table with their properties and definitions',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  target_schema: {
                      type: 'string',
                      description: 'Schema name (e.g. "health")'
                  },
                  target_table: {
                      type: 'string',
                      description: 'Table name (e.g. "food_inventory")'
                  }
              },
              required: ['target_schema', 'target_table']
          }
      },

      // === Developer / Runtime Editing Tools ===
      {
          name: 'tool_edit_slice',
          description: 'Replace a section of a file between specific line numbers',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  relpath: { type: 'string', description: 'Relative path to the target file (within runtime)' },
                  start_line: { type: 'integer', description: 'Line number to start replacing (0-based index)' },
                  end_line: { type: 'integer', description: 'Line number to end replacing (exclusive)' },
                  new_lines: {
                      type: 'array',
                      items: { type: 'string' },
                      description: 'New lines of code to insert in place of the range'
                  }
              },
              required: ['relpath', 'start_line', 'end_line', 'new_lines']
          }
      },
      {
          name: 'facebook_messages',
          description: 'Interact with Facebook Marketplace conversations via the Messenger Platform API. Actions: list_conversations, get_thread, send_reply, get_profile.',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  action: {
                      type: 'string',
                      enum: ['list_conversations', 'get_thread', 'send_reply', 'get_profile'],
                      description: 'list_conversations: fetch open Marketplace threads; get_thread: fetch messages in a conversation; send_reply: send a message to a buyer; get_profile: get buyer name/profile pic'
                  },
                  page_id: { type: 'string', description: 'Facebook Page ID (defaults to "me")' },
                  conversation_id: { type: 'string', description: 'Conversation ID — required for get_thread and send_reply' },
                  recipient_id: { type: 'string', description: 'Buyer PSID — required for send_reply' },
                  message: { type: 'string', description: 'Text to send — required for send_reply' },
                  user_id: { type: 'string', description: 'Buyer PSID — required for get_profile' },
                  limit: { type: 'number', description: 'Max results to return (default 20)' },
                  after: { type: 'string', description: 'Pagination cursor' },
              },
              required: ['action']
          }
      },
      {
          name: 'tool_run_check',
          description: 'Perform syntax or lint validation on a file (e.g., `node --check`)',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  relpath: { type: 'string', description: 'Relative path of the file to check' }
              },
              required: ['relpath']
          }
      },
      {
          name: 'tool_commit_file',
          description: 'Commit the modified file with a git message (used after edit validation)',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  relpath: { type: 'string', description: 'Relative path of the file to commit' },
                  message: { type: 'string', description: 'Git commit message', default: 'Automated MCP edit' }
              },
              required: ['relpath']
          }
      },

      {
          name: 'send_email',
          description: 'Send a tracked Gmail message and log it to Supabase tables',
          inputSchema: {
              type: 'object',
              additionalProperties: true,
              properties: {
                  to: {
                      type: 'string',
                      description: 'Recipient email address'
                  },
                  cc: {                                    
                      type: 'string',
                      description: 'CC email address(es)'
                  },
                  bcc: {                                   
                      type: 'string',
                      description: 'BCC email address(es)'
                  },
                  subject: {
                      type: 'string',
                      description: 'Email subject line. Required for new emails; omit on replies (thread_id set) to get "Re: <parent subject>"'
                  },
                  body: {
                      type: 'string',
                      description: 'Plaintext or HTML email body'
                  },
                  track: {
                      type: 'boolean',
                      description: 'Whether to track replies (default true)',
                      default: true
                  },
                  mode: {
                      type: 'string',
                      enum: ['draft', 'send'],
                      default: 'draft',
                      description: 'Create draft or send immediately'
                  },
                  attachments: {
                      type: 'array',
                      description: 'Array of {filename, filepath, mimeType} or {filename, content, mimeType}',
                      items: {
                          type: 'object',
                          properties: {
                              filename: { type: 'string' },
                              filepath: { type: 'string' },
                              content: { type: 'string', description: 'Base64 encoded content' },
                              mimeType: { type: 'string' }
                          }
                      }
                  },
                  thread_id: {
                      type: 'string',
                      description: 'Gmail thread ID for replies; the server resolves the parent message and sets In-Reply-To/References'
                  },
                  in_reply_to: {
                      type: 'string',
                      description: 'Optional parent: the RFC Message-ID or the Gmail message ID (either works). Omit to reply to the newest received message in the thread'
                  },

                  // ✅ NEW SIGNATURE PARAMETERS
                  signature_template: {
                      type: 'string',
                      enum: ['professional', 'basic', 'none'],
                      default: 'professional',
                      description: 'Signature style: professional (full credentials + LinkedIn), basic (name only), none (no signature)'
                  },
                  include_signature: {
                      type: 'boolean',
                      default: false,
                      description: 'Set to false to omit signature entirely'
                  },
                  sender_template: {
                      type: 'string',
                      enum: ['consulting', 'professional', 'basic'],
                      default: 'basic',
                      description: 'From address template: consulting (Harvard Statistics credential), professional (Steven Elliott), basic (Steve Elliott personal)'
                  },
                  create_followup_event: {
                      type: 'boolean',
                      default: false,
                      description: 'Enable automatic follow-up calendar event creation'
                  },
                  followup_days: {
                      type: 'number',
                      default: 7,
                      description: 'Days until follow-up (default 7)'
                  },
                  followup_time: {
                      type: 'string',
                      default: '15:00:00',
                      description: 'Time of day for follow-up in HH:MM:SS format (Chicago time)'
                  }

              },
              required: ['body']  // ← Note: 'to' removed from required (drafts don't need it)
          }
      },



    { name:'semantic_search', description:'Hybrid semantic (RAG) search via the Supabase search Edge Functions; auth is handled server-side. Use this instead of http_fetch for semantic-search, gmail-semantic-search and screenplay-semantic-search', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        target:{ type:'string', enum:['generic','gmail','screenplay'], default:'generic', description:'generic=semantic-search (any table; requires table_name), gmail=gmail-semantic-search (defaults to gmail.all_emails), screenplay=screenplay-semantic-search' },
        query_text:{ type:'string', description:'Natural-language search query' },
        table_name:{ type:'string', description:'Table containing embeddings (required for generic target)' },
        schema:{ type:'string', description:'Postgres schema of the table (generic default: public)' },
        match_count:{ type:'number', default:5 },
        script_id:{ type:'number', description:'(screenplay) script id' },
        timeout_ms:{ type:'number', default:30000 }
      },
      required:['query_text']
    }},

    { name:'agentic_rag_query', description:'Answer a natural-language question over the professional_profile work-experience corpus using a self-correcting (corrective-RAG) LangGraph pipeline: hybrid retrieve, grade documents, generate, then verify groundedness, with bounded retries. Runs as a short-lived Python subprocess (rag-service) so it uses no memory when idle. Returns a grounded answer plus the supporting documents.', inputSchema:{
      type:'object',
      additionalProperties: false,
      properties:{
        question:{ type:'string', description:'Natural-language question to answer from the work-experience corpus' },
        match_count:{ type:'number', default:5, description:'Max supporting documents used to ground the answer' }
      },
      required:['question']
    }},

    { name:'screenplay_rpc', description:'Call one of the screenplay positioning RPCs (insert_element, insert_scene, move_element) with server-side auth. Use this instead of http_fetch against /rest/v1/rpc/*', inputSchema:{
      type:'object',
      properties:{
        function:{ type:'string', enum:['insert_element','insert_scene','move_element'], description:'RPC to call' },
        args:{ type:'object', description:'RPC arguments, e.g. { "p_element_id": 5, "p_after_id": 3 }' }
      },
      required:['function','args']
    }},

    // === Adapters (unchanged) ===
    { name:'http_fetch', description:'Fetch an HTTP(S) resource with safety, retries, destinations', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        url:{type:'string'}, method:{type:'string', default:'GET'},
        headers:{type:'object'}, body:{oneOf:[{type:'string'},{type:'object'}]},
        timeout_ms:{type:'number'}, response_type:{type:'string', enum:['text','json','bytes'], default:'text'},
        allow_hosts:{oneOf:[{type:'string'},{type:'array'}]},
        deny_hosts:{oneOf:[{type:'string'},{type:'array'}]},
        redirect_policy:{type:'string', enum:['any','same_host','same_site','allow_hosts_only'], default:'any'},
        allow_redirect_hosts:{oneOf:[{type:'string'},{type:'array'}]},
        max_bytes:{type:'number'}, save_to:{type:'string'},
        paginate:{type:'boolean'},
        destination:{type:'string', enum:['none','github','supabase_storage','supabase_table']},
        destination_opts:{type:'object'}, destination_chain:{type:'array'},
        allow_unthreaded:{type:'boolean', description:'Gmail sends only: bypass the reply-threading guard (default false)'},
        ua_pool:{type:'array', items:{type:'string'}},
        lang_pool:{type:'array', items:{type:'string'}},
        trace:{type:'boolean'}
      }, required:['url']
    }},

    { name:'poshmark_edit_listing', description:'Edit a Poshmark listing (title, description, price) using the saved session', inputSchema:{
      type:'object',
      properties:{
        listing_url:{ type:'string', description:'Full Poshmark listing URL (or edit-listing URL) — listing ID is extracted automatically' },
        title:{ type:'string', description:'New listing title (max 80 chars)' },
        description:{ type:'string', description:'New listing description (max 1500 chars)' },
        price:{ type:'number', description:'New listing price in USD' },
      },
      required:['listing_url']
    }},

    { name:'poshmark_post_comment', description:'Post a comment on a Poshmark listing using the saved session', inputSchema:{
      type:'object',
      properties:{
        listing_url:{ type:'string', description:'Full canonical Poshmark listing URL' },
        comment_text:{ type:'string', description:'Text of the comment to post' },
      },
      required:['listing_url','comment_text']
    }},

    { name:'poshmark_get_listing', description:'Read the current state of a Poshmark listing (title, description, price, original price, size, brand, condition, category) without making any changes', inputSchema:{
      type:'object',
      properties:{
        listing_url:{ type:'string', description:'Full Poshmark listing URL (or edit-listing URL) — listing ID is extracted automatically' },
      },
      required:['listing_url']
    }},

    { name:'notify_push', description:'Send a push/notify event (Slack, Pushover, webhook)', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        provider:{type:'string', enum:['slack.webhook','pushover','webhook'], default:'slack.webhook'},
        webhook_url:{type:'string'}, channel:{type:'string'}, title:{type:'string'}, body:{type:'string'},
        message:{type:'string'}, level:{type:'string', enum:['info','warn','error'], default:'info'},
        meta:{type:'object'}, data:{type:'object'},
        user_key:{type:'string'}, api_token:{type:'string'}, priority:{type:'number'},
        no_log:{type:'boolean'},
        destination:{type:'string', enum:['none','github','supabase_storage','supabase_table']},
        destination_opts:{type:'object'}
      }, required:['title','body']
    }},

    { name:'browser_flow', description:'Run a multi-step Playwright automation flow with context, stealth, artifacts. Ops: goto, click, fill, type, press, wait (=wait_for: selector and/or ms), wait_for_text, assert_text, extract, extract_all, evaluate, capture_network, read_network, screenshot, pdf, set_files. Unknown ops fail. A failing step returns ok:false with error, failed_step, a screenshot file path and capped page text', inputSchema:{
      type:'object',
      additionalProperties: true,
      properties:{
        steps:{ type:'array', items:{
          type:'object',
          properties:{
            op:{type:'string'},
            url:{type:'string'}, selector:{type:'string'}, value:{type:'string'}, text:{type:'string'},
            delay_ms:{type:'number'}, wait_until:{type:'string', enum:['load','domcontentloaded','networkidle'], default:'load'},
            timeout_ms:{type:'number'}, full_page:{type:'boolean'}, path:{type:'string'}, format:{type:'string'},
            script:{type:'string'}, kind:{type:'string', enum:['text','html'], default:'text'},
            ms:{type:'number'}, key:{type:'string'},
            pattern:{type:'string', description:'wait_for_text/assert_text: regex source (or give literal `text`)'},
            flags:{type:'string', description:'regex flags, default "i"'},
            absent:{type:'boolean', description:'wait_for_text: wait until the text is gone'},
            present:{type:'boolean', description:'assert_text: false = fail if the text IS there'},
            limit:{type:'number'}, max_chars:{type:'number'},
            url_pattern:{type:'string', description:'capture_network/read_network: regex on the request URL'},
            max_body_bytes:{type:'number'}, include_body:{type:'boolean'}, min:{type:'number'}, require:{type:'boolean'},
            files:{oneOf:[{type:'string'},{type:'array'}]},
            destination:{type:'string', enum:['none','github','supabase_storage','supabase_table']},
            destination_opts:{type:'object'}
          }
        }},
        options:{ type:'object', properties:{
          proxy:{type:'object'}, geolocation:{type:'object'}, timezone:{type:'string'}, locale:{type:'string'},
          user_agent:{type:'string'}, viewport:{type:'object'}, storage_state_in:{type:'string'}, storage_state_out:{type:'string'},
          stealth:{type:'boolean'}, jitter_ms:{type:'number'},
          budget_ms:{type:'number', description:'Time limit for this call (default 180000). On expiry the call returns ok:false with evidence'},
          keep_open:{type:'boolean', description:'Keep the browser alive after the steps; result returns session_id (auto-closes after 10 min idle, max 3 open)'},
          session_id:{type:'string', description:'Run the steps in an existing kept-open session (same page, same state)'},
          close:{type:'boolean', description:'With session_id: close the session after running the steps'}
        }}
      }, required:['steps']
    }}
  ]};
}

async function tool_encode_attachment({ filePath, encoding = 'base64url' }) {
    if (!filePath) throw new Error('Missing filePath');

    // Resolve path (absolute or relative to uploads directory) and ensure it
    // doesn't escape the upload dir — including sibling dirs like /tmp/mcp-uploadsX
    let normalized;
    try {
        normalized = resolveUnder(UPLOAD_DIR, filePath);
    } catch {
        throw new Error(`Unsafe file path outside uploads directory: ${filePath}`);
    }

    // Verify existence
    if (!fs.existsSync(normalized)) {
        throw new Error(`File not found: ${normalized}`);
    }

    // Read + encode
    const data = fs.readFileSync(normalized);
    let encoded = data.toString('base64');

    // Gmail-safe Base64URL variant
    if (encoding === 'base64url') {
        encoded = encoded
            .replace(/\+/g, '-')
            .replace(/\//g, '_')
            .replace(/=+$/, ''); // strip padding
    }

    return asJsonContent({
        filename: path.basename(normalized),
        encoded,
        encoding,
        size_bytes: data.length,
        source_path: normalized
    });
}


//////////////////////////////
// Helpers used by CRUD
//////////////////////////////
//////////////////////////////
// CRUD: query_table
//////////////////////////////
async function tool_query_table(args){
    try {
        // Note: This function is called by tool_query_table_range for each day.
        const t0 = Date.now();
        const {
            schema:sArg, table:tArg, select='*', where, orderBy, limit, offset,
            expand, aggregate, distinct, cursor, debug
        } = args || {};

        const { schema, table } = parseTable(tArg, sArg);
        const fqtn = `${schema}.${table}`;
        enforceReadTableAllow(fqtn);

        // projection & allowlist
        let sel = buildProjection(select, expand);
        const baseSelect = Array.isArray(select) ? select.join(',') : (select || '*');
        enforceReadColAllow(fqtn, baseSelect);

        // aggregates
        const aggItems=[]; let countMode=null;
        const pushAgg=(fn,col)=>aggItems.push(`${fn}_${col}:${col}.${fn}()`);
        const aggObj=(typeof aggregate==='string'||Array.isArray(aggregate))?(Array.isArray(aggregate)?aggregate:[aggregate]):aggregate;
        if(Array.isArray(aggObj)){
            for(const token of aggObj){
            const t=String(token).trim().toLowerCase();
            if(t==='count'){ countMode='planned'; continue; }
            if(t.startsWith('count:')){ countMode=t.split(':',2)[1]; continue; }
            if(t.includes(':')){ const [fn,col]=t.split(':',2); if(['min','max','avg','sum'].includes(fn)) pushAgg(fn,col); }
            }
        } else if (aggObj && typeof aggObj==='object'){
            const v=aggObj.count; if(v) countMode=(v===true?'planned':String(v));
            for(const fn of ['min','max','avg','sum']){ const col=aggObj[fn]; if(col) pushAgg(fn,String(col)); }
        }
        if(aggItems.length) sel = sel ? `${sel},${aggItems.join(',')}` : aggItems.join(',');

        // count-only guardrail: strip ordering, force limit(0)
        let q;
        if(countMode && (Number(args?.limit||0)===0)){
            q = supabase.schema(schema).from(table).select('*',{count:countMode}).limit(0);
        } else {
            q = countMode
            ? supabase.schema(schema).from(table).select(sel,{count:countMode})
            : supabase.schema(schema).from(table).select(sel);
        }

        // where
        let whereToken;
        if(where && typeof where==='object'){
            if(where.op||where.conditions) whereToken=serializeBoolExpr(where);
            q = applyWhere(q, where);
        }

        // order
        let ob = Array.isArray(orderBy)?orderBy:(orderBy?[orderBy]:[]);
        if(ob.length===0) ob=[{column:'id',ascending:true}];
        if(!(countMode && (Number(args?.limit||0)===0))){
            for (const item of ob) {
                let col, desc;
                if (item.column || item.field) {
                    col = item.column || item.field;
                    desc = item.ascending === false || item.desc === true || String(item.direction).toLowerCase() === 'desc';
                } else {
                    // shorthand: {"colName": "asc"|"desc"}
                    const keys = Object.keys(item);
                    col = keys[0];
                    desc = keys[0] && String(item[keys[0]]).toLowerCase() === 'desc';
                }
                if (!col) continue; // guard against empty objects
                const nf = (item.nulls || '').toLowerCase();
                q = (nf === 'first' || nf === 'last')
                    ? q.order(col, { ascending: !desc, nullsFirst: nf === 'first' })
                    : q.order(col, { ascending: !desc });
            }
        }

        // multi-column cursor
        if(cursor && CURSOR_SECRET){
            const payload=verifyCursor(cursor); // { after:[...], before:[...], cols:[...] }
            if(payload?.cols && Array.isArray(payload.cols)){
            const seq = ob.length ? ob : payload.cols.map(c=>({column:c,ascending:true}));
            if(payload.after){ const token=buildCursorToken(seq,payload.after,true);  if(token) q=q.or(token); }
            if(payload.before){const token=buildCursorToken(seq,payload.before,false); if(token) q=q.or(token); }
            }
        }

            // paging
            if (!(countMode && (Number(args?.limit || 0) === 0))) {
                if (Number.isInteger(offset) && offset >= 0) { const lim = (Number.isInteger(limit) && limit > 0) ? limit : 100; q = q.range(offset, offset + lim - 1); }
                else if (Number.isInteger(limit) && limit > 0) q = q.limit(limit);
            }

        const resp = await execOrThrow(q);
        if (resp?.error) throw mapApiError(resp.error);
        let rows = resp?.data ?? resp ?? [];

        // distinct client-side
        let distinctTruncated = false;
        if (distinct) {
            const keys = Array.isArray(distinct) ? distinct
                : (typeof baseSelect === 'string' && baseSelect !== '*' ? baseSelect.split(',').map(s => s.trim()).filter(Boolean) : []);
            if (keys.length) {
                const preDedupCount = rows.length;
                const seen = new Set(), dedup = [];
                for (const r of rows) { const k = JSON.stringify(keys.map(k => r?.[k])); if (seen.has(k)) continue; seen.add(k); dedup.push(r); }
                rows = dedup;
                // warn if DB returned a full page before dedup — distinct results may be incomplete
                if (Number.isInteger(limit) && limit > 0 && preDedupCount === limit) {
                    distinctTruncated = true;
                }
            }
        }

        // next cursor
        let nextCursor=null;
        if(CURSOR_SECRET && rows?.length && Number.isInteger(limit) && limit>0){
            const cols = ob.map(o => o.column || o.field || Object.keys(o)[0]);
            const last = cols.map(c=>rows.at(-1)?.[c]);
            nextCursor = signCursor({ after:last, cols });
        }

        // count-only
        if(countMode && (Number(args?.limit||0)===0)){
            const cnt = resp?.count ?? 0;
            const body=[{count:Number(cnt)}];
            const meta=debug?.explain?{projection:sel,countMode,where:whereToken||'(compiled)',orderApplied:false}:undefined;
            await logEventRow('read', fqtn, Date.now()-t0, body.length);
            if (meta) return asJsonContent({ rows: body, meta });
            
            return asJsonContent({ rows: body });
        }

        const meta=debug?.explain?{projection:sel,where:whereToken||'(compiled)',aggregate:aggItems,orderBy:ob,cursorUsed:Boolean(cursor)}:undefined;
        const out = nextCursor || meta || distinctTruncated
            ? { rows, ...(nextCursor ? { nextCursor } : {}), ...(meta ? { meta } : {}), ...(distinctTruncated ? { warning: 'distinct results may be incomplete — page was full before deduplication, increase limit or paginate' } : {}) }
            : rows;
        await logEventRow('read', fqtn, Date.now()-t0, Array.isArray(rows)?rows.length:0);

        return asJsonContent(out);
    } catch (e) {
        const msg = (e && typeof e === 'object' && e.message) ? e.message : String(e);
        const details = (e && typeof e === 'object' && e.details) ? e.details : null;
        return asJsonContent({
            error: e?.code || "query_error",
            message: msg,
            details: details,
            hint: details?.hint || null,
            stack: process.env.NODE_ENV !== 'production' ? e?.stack || null : null
        });
    }
}


//////////////////////////////
// CRUD: idempotency helpers
//////////////////////////////
async function idempoCheck(key, op, fqtn, args){
  if(!key) return null;
  try{ const r=await supabase.schema('system').from('idempo_cache').select('result').eq('key',key).single();
    if(r?.data?.result) return r.data.result; }catch{}
  return null;
}
async function idempoStore(key, op, fqtn, args, result){
  if(!key) return;
  try{ await supabase.schema('system').from('idempo_cache').insert({ key, op, fqtn, args, result }, { returning:'minimal' }); }catch{}
}
function buildWriteMeta(rows, count){ if(!count||count==='none') return undefined; return { count: rows?.length ?? 0, mode: count }; }

//////////////////////////////
// Helper: detect math ops
//////////////////////////////
function hasMathOps(p) {
  return Object.values(p || {}).some(
    v => v && typeof v === 'object' && (v.op === 'inc' || v.op === 'dec')
  );
}

//////////////////////////////
// CRUD: insert_data (robust batched, JSON array friendly)
//////////////////////////////
async function tool_insert_data(args) {
    try {
        const t0 = Date.now();
        args = normalizeWriteArgs(args);
        const {
            schema: sArg,
            table: tArg,
            data,
            idempotency_key,
            select,
            expand,
            count,
            pk,
            returning
        } = args || {};

        const { schema, table } = parseTable(tArg, sArg);
        const fqtn = `${schema}.${table}`;
        const pkCol = pk || 'id';

        enforceWriteTableAllow(fqtn);

        // Accept object | array | JSON string | NDJSON
        const rows = coerceRows(data);
        enforceWriteColsAllow(fqtn, rows);

        const hit = await idempoCheck(idempotency_key, 'insert', fqtn, args);
        if (hit) return asJsonContent(hit);

        const projection = buildProjection(select || '*', expand);
        const collected = [];
        const BATCH = Number(process.env.DBWRITE_MAX_BATCH || 200);

        for (const chunk of chunkBy(rows, BATCH)) {
            const base = supabase.schema(schema).from(table).insert(chunk);
            const resp = await execOrThrow((select || expand) ? base.select(projection) : base.select());
            const part = resp?.data ?? [];
            if (!part.length && returning !== 'none') {
                throw new Error(`insert_silent_fail: No rows returned from ${fqtn} — possible permission denial, constraint violation, or empty result`);
            }
            if (part?.length) collected.push(...part);
        }

        if (collected.length) {
            const ids = collected.map(r => r?.[pkCol]).filter(v => v != null);
            if (ids.length) await verifyRowsChanged(schema, table, pkCol, ids, 'insert_data');
        }

        const result = {
            rows: collected,
            ...(buildWriteMeta(collected, count) ? { meta: buildWriteMeta(collected, count) } : {})
        };

        await idempoStore(idempotency_key, 'insert', fqtn, args, result);
        await logEventRow('insert', fqtn, Date.now() - t0, collected.length);

        return asJsonContent(result);
    } catch (e) {
        const msg = (e && typeof e === 'object' && e.message) ? e.message : String(e);
        const details = (e && typeof e === 'object' && e.details) ? e.details : null;
        return asJsonContent({
            error: e?.code || "insert_error",
            message: msg,
            details: details,
            hint: details?.hint || null,
            stack: process.env.NODE_ENV !== 'production' ? e?.stack || null : null
        });
    }
}


// ---- Upsert helpers (full-row merge) ---------------------------------------

function getConflictKeyCols(onConflict, pkCol) {
    if (Array.isArray(onConflict) && onConflict.length) return onConflict;
    if (typeof onConflict === 'string' && onConflict.trim()) {
        return onConflict.split(',').map(s => s.trim());
    }
    return [pkCol];
}

async function getAllColumns(schema, table) {
    try {
        const { data, error } = await supabase.rpc('list_columns', { p_schema: schema, p_table: table });
        if (error) throw error;
        return (data || []).map(r => r.column_name);
    } catch (err) {
        // If RPC fails, fall back to information_schema
        const { data, error: fbErr } = await supabase
            .from('information_schema.columns')
            .select('column_name')
            .eq('table_schema', schema)
            .eq('table_name', table)
            .order('ordinal_position', { ascending: true });
        if (fbErr) throw fbErr;
        return (data || []).map(r => r.column_name);
    }
}

async function prefetchExistingByPk(schema, table, pkCol, rows) {
    const ids = rows.map(r => r?.[pkCol]).filter(v => v != null);
    if (!ids.length) return new Map();
    const res = await supabase.schema(schema).from(table).select('*').in(pkCol, ids);
    if (res.error) throw mapApiError(res.error);
    const map = new Map();
    for (const row of (res?.data || [])) map.set(row[pkCol], row);
    return map;
}

async function prefetchExistingByKeys(schema, table, keyCols, rows) {
    const map = new Map();
    for (const r of rows) {
        let q = supabase.schema(schema).from(table).select('*').limit(1);
        for (const c of keyCols) q = q.eq(c, r?.[c]);
        const res = await q;
        if (res.error) throw mapApiError(res.error);
        const got = Array.isArray(res?.data) ? res.data[0] : null;
        if (got) map.set(JSON.stringify(keyCols.map(k => r?.[k])), got);
    }
    const keyFor = (r) => JSON.stringify(keyCols.map(k => r?.[k]));
    return { map, keyFor };
}

//////////////////////////////
// CRUD: upsert_data (multi-row, batched, Supabase JS v2)
//////////////////////////////
async function tool_upsert_data(args) {
    try {
        const t0 = Date.now();
        args = normalizeWriteArgs(args);
        const {
            schema: sArg,
            table: tArg,
            data,
            on_conflict,
            ignore_duplicates,
            idempotency_key,
            select,
            expand,
            count,
            pk
        } = args || {};

        const { schema, table } = parseTable(tArg, sArg);
        const fqtn = `${schema}.${table}`;
        const pkCol = pk || 'id';

        enforceWriteTableAllow(fqtn);

        // Accept object | array | JSON | NDJSON
        const rows = coerceRows(data);
        enforceWriteColsAllow(fqtn, rows);

        // Idempotency
        const hit = await idempoCheck(idempotency_key, 'upsert', fqtn, args);
        if (hit) return asJsonContent(hit);

        // Determine conflict keys
        const conflictKeys = getConflictKeyCols(on_conflict, pkCol);

        // Fatal errors that should never be swallowed
        const FATAL_CODES = new Set([
            '42P01', 'undefined_table',
            '42703', 'undefined_column',
            '23503', 'foreign_key_violation',
            '23502', 'not_null_violation',
            '23514', 'check_violation'
        ]);

        function isFatal(err) {
            const code = err?.code || err?.details?.code;
            const msg = err?.message || '';
            return (
                FATAL_CODES.has(code) ||
                /relation .+ does not exist/i.test(msg) ||
                /does not exist/i.test(msg) ||
                /foreign key/i.test(msg) ||
                /not.null/i.test(msg) ||
                /check constraint/i.test(msg) ||
                /invalid input syntax/i.test(msg)
            );
        }

        // ---- Prefetch existing rows and merge full rows before upsert ------------
        let mergedRows = rows;

        try {
            if (conflictKeys.length === 1) {
                const key = conflictKeys[0];
                if (key === pkCol) {
                    const existingMap = await prefetchExistingByPk(schema, table, pkCol, rows);
                    mergedRows = rows.map(r => {
                        const base = existingMap.get(r?.[pkCol]) || {};
                        return { ...base, ...r };
                    });
                } else {
                    const { map, keyFor } = await prefetchExistingByKeys(schema, table, [key], rows);
                    mergedRows = rows.map(r => {
                        const base = map.get(keyFor(r)) || {};
                        return { ...base, ...r };
                    });
                }
            } else {
                const { map, keyFor } = await prefetchExistingByKeys(schema, table, conflictKeys, rows);
                mergedRows = rows.map(r => {
                    const base = map.get(keyFor(r)) || {};
                    return { ...base, ...r };
                });
            }
        } catch (prefetchErr) {
            console.error('[upsert isFatal check]', {
                code: prefetchErr?.code,
                message: prefetchErr?.message,
                isFatalResult: isFatal(prefetchErr)
            });
            if (isFatal(prefetchErr)) throw prefetchErr;
            console.error('[upsert_data] prefetch/merge failed; proceeding without merge:', prefetchErr?.message || prefetchErr);
            mergedRows = rows;
        }

        // ---- Normalize merged rows to include all columns ------------------------
        try {
            const allCols = await getAllColumns(schema, table);
            if (allCols.length) {
                mergedRows = mergedRows.map(r => {
                    const out = {};
                    for (const c of allCols) {
                        if (r[c] !== undefined) out[c] = r[c];
                    }
                    return out;
                });
            }
        } catch (normErr) {
            if (isFatal(normErr)) throw normErr;
            console.error('[upsert_data] column normalization failed:', normErr?.message || normErr);
        }

        const onConflictCsv =
            Array.isArray(on_conflict) && on_conflict.length
                ? on_conflict.join(',')
                : (on_conflict || pkCol);

        // --- build safe projection string ---
        let projection = '*';
        try {
            const built = buildProjection(select || '*', expand);
            projection = typeof built === 'string' ? built : '*';
        } catch {
            projection = '*';
        }

        const collected = [];

        for (const chunk of chunkBy(mergedRows, DBWRITE_MAX_BATCH)) {
            try {
                const base = supabase
                    .schema(schema)
                    .from(table)
                    .upsert(chunk, { onConflict: onConflictCsv, ignoreDuplicates: !!ignore_duplicates });

                const resp = await execOrThrow(base.select(projection));
                if (resp?.error) throw mapApiError(resp.error); // ← add this line
                const part = resp?.data ?? [];
                if (part?.length) collected.push(...part);
            } catch (err) {
                if (isFatal(err)) throw err;
                console.error('[upsert_data] batch upsert failed, attempting per-row fallback:', err?.message || err);

                for (const row of chunk) {
                    try {
                        const single = supabase
                            .schema(schema)
                            .from(table)
                            .upsert(row, { onConflict: onConflictCsv, ignoreDuplicates: !!ignore_duplicates });

                        const r = await execOrThrow((select || expand) ? single.select(projection) : single.select());
                        const d = r?.data ?? [];
                        if (d?.length) collected.push(...d);
                    } catch (inner) {
                        console.error('[upsert_data] single-row fallback failed', inner?.message || inner);
                        throw structuredError('verify_failed_upsert', {
                            tool: 'upsert_data',
                            table: fqtn,
                            row,
                            error: inner?.message || inner
                        });
                    }
                }
            }
        }

        // Post-write verification by PK values
        if (collected.length) {
            const ids = collected.map(r => r?.[pkCol]).filter(v => v != null);
            if (ids.length) await verifyRowsChanged(schema, table, pkCol, ids, 'upsert_data');
        }

        const result = {
            rows: collected,
            ...(buildWriteMeta(collected, count) ? { meta: buildWriteMeta(collected, count) } : {})
        };

        await idempoStore(idempotency_key, 'upsert', fqtn, args, result);
        await logEventRow('upsert', fqtn, Date.now() - t0, collected.length);

        return asJsonContent(result);

    } catch (e) {
        const msg = (e && typeof e === 'object' && e.message) ? e.message : String(e);
        const details = (e && typeof e === 'object' && e.details) ? e.details : null;
        return asJsonContent({
            error: e?.code || 'upsert_error',
            message: msg,
            details: details,
            hint: details?.hint || null,
            stack: process.env.NODE_ENV !== 'production' ? e?.stack || null : null
        });
    }
}

//////////////////////////////
// CRUD: update_data (multi-row support + batching, Supabase JS v2)
//////////////////////////////
async function tool_update_data(args) {
    try {
        const t0 = Date.now();
        args = normalizeWriteArgs(args);
        const {
            schema: sArg,
            table: tArg,
            data,
            where,
            orderBy,
            limit,
            idempotency_key,
            expected_updated_at,
            select,
            expand,
            count,
            // Keys / options
            pk                  // string | string[]  (required for per-row multi-update)
        } = args || {};

        const { schema, table } = parseTable(tArg, sArg);
        const fqtn = `${schema}.${table}`;

            // ============================================================================
            // Guardrail: require WHERE for set-based updates (but allow per-row mode without WHERE)
            // STRENGTHENED: Now always requires WHERE or PK, regardless of env var
            // ============================================================================
            if (!Array.isArray(data)) {
                // Set-based update mode
                const hasWhere = where && typeof where === "object" && Object.keys(where).length > 0;
                const hasPk = pk && (Array.isArray(pk) ? pk.length > 0 : true);

                // ALWAYS require either WHERE or PK (env var only makes error message stricter)
                if (!hasWhere && !hasPk) {
                    const envMsg = REQUIRE_WHERE_UPD_DEL
                        ? " (DBWRITE_REQUIRE_WHERE_FOR_UPDATE_DELETE=1)"
                        : "";
                    throw new Error(
                        `unsafe_write: Set-based update requires non-empty 'where' clause OR 'pk' parameter${envMsg}. ` +
                        `Received: where=${JSON.stringify(where)}, pk=${pk}`
                    );
                }
            }
            // ============================================================================

        enforceWriteTableAllow(fqtn);


        // Normalize pk columns (never assume 'id')
        const pkCols = Array.isArray(pk) ? pk : (pk ? [pk] : []);

        // Utility: build WHERE from PK(s)
        function buildPkWhere(rowOrWhere) {
            if (!pkCols.length) return null;
            const w = {};
            for (const c of pkCols) {
                let v = rowOrWhere?.[c] ?? where?.[c];
                // Unwrap {op, value} filter objects to get the scalar
                if (v && typeof v === 'object' && 'value' in v) v = v.value;
                if (v && typeof v === 'object' && 'eq' in v) v = v.eq;
                if (v === undefined || v === null) return null;
                w[c] = v;
            }
            return w;
        }

        // Utility: projection string
        const projection = buildProjection(select || "*", expand);

        // Idempotency
        const hit = await idempoCheck(idempotency_key, "update", fqtn, args);
        if (hit) return asJsonContent(hit);

        // =========================
        // BRANCH 1: PER-ROW MULTI-UPDATE
        // =========================
        if (Array.isArray(data)) {
            if (!pkCols.length) throw new Error("multi-row update requires 'pk' (string or string[])");
            // Validate PK presence on each row
            for (const row of data) {
            for (const c of pkCols) {
                if (row[c] == null) throw new Error(`multi-row update: missing PK field '${c}'`);
            }
            }

            enforceWriteColsAllow(fqtn, data);

            const DBWRITE_MAX_BATCH = Number(process.env.DBWRITE_MAX_BATCH || 200);
            const collected = [];

            for (const chunk of chunkBy(data, DBWRITE_MAX_BATCH)) {
            for (const row of chunk) {
                // Build PK where
                const wherePK = {};
                for (const c of pkCols) wherePK[c] = row[c];

                // Build patch (exclude PK fields)
                const patch = {};
                for (const [k, v] of Object.entries(row)) {
                if (!pkCols.includes(k)) {
                    // Pass values through as-is and let Postgres cast — no
                    // silent ""→null or numeric-string→Number coercion
                    patch[k] = v === undefined ? null : v;
                }
                }

                // Skip no-op patches
                if (!Object.keys(patch).length) continue;

                // v2: update().select() to get rows back
                let q = supabase.schema(schema).from(table).update(patch).select(projection);
                for (const c of pkCols) q = q.eq(c, wherePK[c]);
                const r = await execOrThrow(q);
                const rows = r?.data ?? [];
                if (rows.length) collected.push(...rows);
            }
            }

            // Optional verification by the first PK (best-effort)
            if (collected.length && pkCols.length === 1) {
            const ids = collected.map(r => r?.[pkCols[0]]).filter(v => v != null);
            if (ids.length) await verifyRowsChanged(schema, table, pkCols[0], ids, "update_data");
            }

            const result = {
            rows: collected,
            ...(buildWriteMeta(collected, count) ? { meta: buildWriteMeta(collected, count) } : {})
            };

            await idempoStore(idempotency_key, "update", fqtn, args, result);
            await logEventRow("update", fqtn, Date.now() - t0, collected.length);
            return asJsonContent(result);
        }

        // =========================
        // BRANCH 2: SET-BASED SINGLE PATCH (your advanced logic, v2-correct)
        // =========================

        // Helper: detect math ops
        function hasMathOpsLocal(p) {
            return Object.values(p || {}).some(
            v => v && typeof v === "object" && (v.op === "inc" || v.op === "dec")
            );
        }

        // Normalize data payload (single object) — values pass through as-is
        // and Postgres casts; math ops ({op:'inc'|'dec'}) handled in two-phase below
        const normData = {};
        for (const [k, v] of Object.entries(data || {})) {
            normData[k] = v === undefined ? null : v;
        }

        enforceWriteColsAllow(fqtn, normData);

        // Two-phase needed for math ops / order / limit / optimistic lock
        const needTwoPhase = !!limit || !!orderBy || hasMathOpsLocal(normData);

        // Pre-fetch candidate rows if needed (deterministic)
        let targetRows = [];
        if (needTwoPhase) {
            let rq = supabase.schema(schema).from(table).select("*");
            if (where) rq = applyWhere(rq, where);

            const seq = Array.isArray(orderBy) ? orderBy : orderBy ? [orderBy] : [];
            for (const item of seq) {
            const col = item.column || item.field;
            const desc = item.ascending === false || item.desc === true;
            rq = rq.order(col, { ascending: !desc });
            }
            if (limit) rq = rq.limit(Number(limit));

            const pre = await execOrThrow(rq);
            targetRows = pre?.data ?? [];
            if (!targetRows.length) {
            const empty = { rows: [], meta: buildWriteMeta([], count) };
            await idempoStore(idempotency_key, "update", fqtn, args, empty);
            await logEventRow("update", fqtn, Date.now() - t0, 0);
            return asJsonContent({ rows: [], meta: buildWriteMeta([], count) });
            }
        } else {
            // If no prefetch, still try to gather PKs for verification
            if (pkCols.length) {
            const w = buildPkWhere(where);
                if (!w) {
                    // SAFETY: if no PK can be built from where, require that where is non-empty
                    // to avoid fetching all rows as update candidates
                    if (!where || Object.keys(where).length === 0) {
                        throw new Error(
                            `SAFETY_VIOLATION: cannot resolve PK from args and no WHERE clause provided. ` +
                            `This would update every row in ${fqtn}. ` +
                            `Provide 'where' containing PK columns, or pass the PK value inside 'where', not as a top-level arg.`
                        );
                    }
                    let rq = supabase.schema(schema).from(table).select(pkCols.join(","));
                    if (where) rq = applyWhere(rq, where);
                    const pre = await execOrThrow(rq);
                    targetRows = pre?.data ?? [];
                } else {
                targetRows = [w]; // carry just PKs forward
            }
            }
        }

        // Helper to apply the patch to a single row scope, with post-write verification
        async function updateOne(pkeyValues, baseRow) {
            // Resolve math ops using baseRow when available
            const patch = {};
            for (const [k, v] of Object.entries(normData)) {
            if (v && typeof v === "object" && (v.op === "inc" || v.op === "dec")) {
                const current = baseRow ? Number(baseRow[k] ?? 0) : 0;
                const delta = Number(v.value || 0) * (v.op === "dec" ? -1 : 1);
                patch[k] = current + delta;
            } else patch[k] = v;
            }
            if (baseRow && "updated_at" in baseRow) patch.updated_at = nowIso();

            // ============================================================================
            // CRITICAL SAFETY: Verify we have a filter before executing update
            // ============================================================================
            const hasPkFilter = pkCols.length > 0 && pkeyValues &&
                pkCols.every(c => pkeyValues[c] !== undefined && pkeyValues[c] !== null);
            const hasWhereFilter = where && typeof where === "object" && Object.keys(where).length > 0;

            if (!hasPkFilter && !hasWhereFilter) {
                throw new Error(
                    `SAFETY_VIOLATION: updateOne() called without valid PK or WHERE filter. ` +
                    `This would update all rows in ${fqtn}. ` +
                    `pkeyValues=${JSON.stringify(pkeyValues)}, where=${JSON.stringify(where)}`
                );
            }
            // ============================================================================

            // Execute update (v2: chain .select())
            let q = supabase.schema(schema).from(table).update(patch).select();
            if (pkCols.length && pkeyValues) {
            for (const c of pkCols) q = q.eq(c, pkeyValues[c]);
            } else if (where) {
            q = applyWhere(q, where);
            }
            const r = await execOrThrow(q);
            let rows = r?.data ?? [];

            // Deterministic verification by PK(s) when available. On mismatch this
            // throws — it must never fall back to an upsert, which could insert a
            // row the update didn't match (e.g. resurrecting a deleted row).
            const pkWhere = pkCols.length ? (pkeyValues || buildPkWhere(where)) : null;
            if (pkWhere) {
                const proj = await execOrThrow(
                    supabase.schema(schema).from(table).select("*").match(pkWhere)
                );
                const got = proj?.data ?? [];
                if (!got.length) {
                    if (rows.length) {
                        throw structuredError("verify_failed", {
                            tool: "update_data",
                            table: fqtn,
                            pkWhere,
                            patch,
                            reason: "updated rows not found on re-select"
                        });
                    }
                    // Target row doesn't exist: a 0-row update, not an error
                    return [];
                }
                if (got.length === 1) {
                    const g = got[0];
                    const verified = Object.entries(patch).every(([k, v]) => {
                        if (k === "updated_at" || k === "created_at") return true;
                        if (v && typeof v === "object") return true;
                        if (v === null || v === undefined) return g[k] === null || g[k] === undefined;
                        const dbVal = g[k];
                        if (dbVal === v) return true;
                        // Timestamps may come back normalized; compare as instants
                        try { const dA = new Date(dbVal), dB = new Date(v); if (!isNaN(dA) && !isNaN(dB) && dA.getTime() === dB.getTime()) return true; } catch {}
                        return String(dbVal) === String(v);
                    });
                    if (!verified) {
                        throw structuredError("verify_failed", {
                            tool: "update_data",
                            table: fqtn,
                            pkWhere,
                            patch,
                            reason: "row values do not match patch after update"
                        });
                    }
                    rows = got;
                }
            }

            return rows;
        }

        // Execute with ≤5 batch groups, per-row verification
        const collected = [];
        if (needTwoPhase) {
            for (const grp of chunkBy(targetRows, 5)) {
            for (const base of grp) {
                const pkWhere = pkCols.length ? Object.fromEntries(pkCols.map(c => [c, base[c]])) : null;
                const rows = await updateOne(pkWhere, base);
                if (rows?.length) collected.push(...rows);
            }
            }
        } else {
            const candidates = targetRows.length ? targetRows : [buildPkWhere(where) || null];

            // ============================================================================
            // CRITICAL SAFETY: Verify candidates are valid before batch execution
            // ============================================================================
            if (candidates.some(c => c === null || (typeof c === "object" && Object.keys(c).length === 0))) {
                throw new Error(
                    `SAFETY_VIOLATION: Generated null or empty candidate for update. ` +
                    `This indicates missing PK values in where clause. ` +
                    `Provide 'pk' parameter or ensure 'where' contains all PK columns. ` +
                    `where=${JSON.stringify(where)}, pk=${JSON.stringify(pk)}`
                );
            }
            // ============================================================================

            for (const grp of chunkBy(candidates, 5)) {
            for (const pkw of grp) {
                const rows = await updateOne(pkw, null);
                if (rows?.length) collected.push(...rows);
            }
            }
        }

        // Optional projection (expand/select)
        let finalRows = collected;
        if (finalRows.length && (expand || select)) {
            const sel = projection;
            if (pkCols.length) {
            // dedupe by composite PK key
            const keys = new Map();
            for (const r of finalRows) {
                const key = pkCols.map(c => r?.[c]).join("::");
                if (!keys.has(key)) keys.set(key, r);
            }
            const anyPk = pkCols[0];
            const anyVals = Array.from(keys.values()).map(r => r?.[anyPk]).filter(v => v != null);
            const proj = await execOrThrow(
                supabase.schema(schema).from(table).select(sel).in(anyPk, anyVals)
            );
            finalRows = proj?.data ?? finalRows;
            } else {
            let rq = supabase.schema(schema).from(table).select(sel);
            if (where) rq = applyWhere(rq, where);
            const proj = await execOrThrow(rq);
            finalRows = proj?.data ?? finalRows;
            }
        }

        const result = {
            rows: finalRows,
            ...(buildWriteMeta(finalRows, count) ? { meta: buildWriteMeta(finalRows, count) } : {})
        };

        await idempoStore(idempotency_key, "update", fqtn, args, result);
        await logEventRow("update", fqtn, Date.now() - t0, finalRows.length);

        return asJsonContent(result);
    } catch (e) {
        const msg = (e && typeof e === 'object' && e.message) ? e.message : String(e);
        const details = (e && typeof e === 'object' && e.details) ? e.details : null;
        return asJsonContent({
            error: e?.code || "update_error",
            message: msg,
            details: details,
            hint: details?.hint || null,
            stack: process.env.NODE_ENV !== 'production' ? e?.stack || null : null
        });
    }
}

async function tool_delete_data(args) {
    try {
        const t0 = Date.now();
        const {
            schema: sArg,
            table: tArg,
            where,
            orderBy,
            limit,
            count,
            pk,
            idempotency_key
        } = args || {};

        const { schema, table } = parseTable(tArg, sArg);
        const fqtn = `${schema}.${table}`;
        const pkCol = pk || 'id';

        // Always require where or pk regardless of env var
        const hasWhere = where && typeof where === 'object' && Object.keys(where).length > 0;
        const hasPk = pk && (Array.isArray(pk) ? pk.length > 0 : true);
        if (!hasWhere && !hasPk) {
            throw new Error(
                'unsafe_write: delete requires a non-empty where clause or pk parameter to prevent full-table deletion'
            );
        }

        enforceWriteTableAllow(fqtn);

        // Idempotency
        const hit = await idempoCheck(idempotency_key, 'delete', fqtn, args);
        if (hit) return asJsonContent(hit);

        const needTwoPhase = !!limit || !!orderBy;
        let out = [];

        if (needTwoPhase) {
            let rq = supabase.schema(schema).from(table).select(pkCol);
            if (where) rq = applyWhere(rq, where);
            const seq = Array.isArray(orderBy) ? orderBy : orderBy ? [orderBy] : [];
            for (const item of seq) {
                const col = item.column || item.field;
                const desc = item.ascending === false || item.desc === true;
                rq = rq.order(col, { ascending: !desc });
            }
            if (limit) rq = rq.limit(Number(limit));

            const pre = await execOrThrow(rq);
            const ids = (pre?.data ?? []).map(r => r[pkCol]).filter(v => v != null);

            if (ids.length) {
                const dq = await execOrThrow(
                    supabase.schema(schema).from(table).delete().in(pkCol, ids).select()
                );
                out = dq?.data ?? [];

                // Post-delete verification
                const verify = await supabase.schema(schema).from(table).select(pkCol).in(pkCol, ids);
                if (verify?.data?.length) {
                    throw new Error(`delete_verify_failed: ${verify.data.length} rows still exist after delete`);
                }
            }
        } else {
            let q = supabase.schema(schema).from(table).delete().select();
            if (where) q = applyWhere(q, where);
            const resp = await execOrThrow(q);
            out = resp?.data ?? [];
        }

        const result = {
            rows: out,
            ...(buildWriteMeta(out, count) ? { meta: buildWriteMeta(out, count) } : {})
        };

        await idempoStore(idempotency_key, 'delete', fqtn, args, result);
        await logEventRow('delete', fqtn, Date.now() - t0, out.length);

        return asJsonContent(result);

    } catch (e) {
        const msg = (e && typeof e === 'object' && e.message) ? e.message : String(e);
        const details = (e && typeof e === 'object' && e.details) ? e.details : null;
        return asJsonContent({
            error: e?.code || 'delete_error',
            message: msg,
            details: details,
            hint: details?.hint || null,
            stack: process.env.NODE_ENV !== 'production' ? e?.stack || null : null
        });
    }
}

//////////////////////////////
// Discovery: list_* tools
//////////////////////////////
// Fallback schema list when the list_schemas RPC is unavailable.
// Override with MCP_ALLOWED_SCHEMAS (comma-separated).
function parseAllowedSchemas(){
  const env=(process.env.MCP_ALLOWED_SCHEMAS||'').split(',').map(s=>s.trim()).filter(Boolean);
  if(env.length) return env;
  return ['public','gmail','calendar','health','finance','professional_profile','genealogy'];
}
async function tool_list_schemas(){
  try{
    const {data,error}=await supabase.rpc('list_schemas');
    if(error) throw error;
    if(Array.isArray(data)) return asJsonContent(data);
  }catch(e){
    console.warn('[list_schemas] RPC failed; falling back:', e?.message||e);
  }
  const schemas=parseAllowedSchemas().map(s=>({schema_name:s}));
  return asJsonContent(schemas);
}

async function tool_list_tables(args){
  const schema=args?.schema; if(!schema) throw new Error('Missing "schema"');
  try{
    const {data,error}=await supabase.rpc('list_tables',{p_schema:schema});
    if(!error&&Array.isArray(data)) return asJsonContent(data);
    if(error) throw error;
  }catch(e){
    console.warn('[list_tables] RPC failed; trying information_schema:', e?.message||e);
  }
  try{
    const {data,error}=await supabase.from('information_schema.tables')
      .select('table_schema,table_name')
      .eq('table_schema',schema)
      .eq('table_type','BASE TABLE')
      .order('table_name',{ascending:true});
    if(error) throw error;
    return asJsonContent(data ?? []);
  }catch(e){
    const msg=`[list_tables] fallback failed: ${e?.message||String(e)}. Hint: create RPC public.list_tables(p_schema) or expose information_schema.`;
    console.error(msg); return asJsonContent({ error: msg });
  }
}

async function tool_list_columns(args){
  const schema=args?.schema, table=args?.table; if(!schema||!table) throw new Error('Missing "schema" and/or "table"');
  try{
    const {data,error}=await supabase.rpc('list_columns',{p_schema:schema,p_table:table});
    if(!error&&Array.isArray(data)) return asJsonContent(data);
    if(error) throw error;
  }catch(e){
    console.warn('[list_columns] RPC failed; trying information_schema:', e?.message||e);
  }
  try{
    const {data,error}=await supabase.from('information_schema.columns')
      .select('table_schema,table_name,column_name,data_type,is_nullable,column_default,ordinal_position')
      .eq('table_schema',schema).eq('table_name',table)
      .order('ordinal_position',{ascending:true});
    if(error) throw error;
    return asJsonContent(data ?? []);
  }catch(e){
    const msg=`[list_columns] fallback failed: ${e?.message||String(e)}. Hint: create RPC public.list_columns(p_schema,p_table) or expose information_schema.`;
    console.error(msg); return asJsonContent({ error: msg });
  }
}

async function tool_list_rpcs(args) {
    const p_schema = args?.p_schema ?? null;
    const { data, error } = await supabase.rpc('list_rpcs', { p_schema });
    if (error) throw error;
    // Ensure data is not null/undefined
    const result = Array.isArray(data) && data.length > 0 ? data : [];
    return asJsonContent(result);
}

async function tool_get_function_definition(args) {
    const p_schema = args?.p_schema ?? args?.schema;
    const p_name = args?.p_name ?? args?.name;
    const p_arg_types = args?.p_arg_types ?? args?.arg_types ?? null;

    if (!p_schema || !p_name)
        throw new Error("Missing required parameters: p_schema and p_name");

    const { data, error } = await supabase.rpc('get_function_definition', {
        p_schema,
        p_name,
        p_arg_types
    });

    if (error) {
        console.error("[get_function_definition] RPC error:", error);
        throw error;
    }

    // More defensive handling
    const result = data ? (Array.isArray(data) ? data : [data]) : [];
    console.error("[get_function_definition] returning:", JSON.stringify(result).slice(0, 200));
    return asJsonContent(result);
}


async function tool_list_functions(args) {
    const p_schema = args?.p_schema ?? null;
    const { data, error } = await supabase.rpc('list_functions', { p_schema });
    if (error) throw error;
    return asJsonContent(Array.isArray(data) ? data : []);
}

async function tool_list_triggers(args) {
    const p_schema = args?.p_schema ?? null;
    const { data, error } = await supabase.rpc('list_triggers', { p_schema });
    if (error) throw error;
    return asJsonContent(Array.isArray(data) ? data : []);
}

async function tool_list_event_triggers(_args) {
    const { data, error } = await supabase.rpc('list_event_triggers');
    if (error) throw error;
    return asJsonContent(Array.isArray(data) ? data : []);
}

async function tool_list_views(args) {
    const p_schema = args?.p_schema ?? args?.schema ?? null;
    const { data, error } = await supabase.rpc('list_views', { p_schema });
    if (error) throw error;
    return asJsonContent(Array.isArray(data) ? data : []);
}

async function tool_list_matviews(args) {
    const p_schema = args?.p_schema ?? args?.schema ?? null;
    const { data, error } = await supabase.rpc('list_matviews', { p_schema });
    if (error) throw error;
    return asJsonContent(Array.isArray(data) ? data : []);
}

async function tool_get_view_definition(args) {
    const p_schema = args?.p_schema ?? args?.schema ?? null;
    const p_view = args?.p_view ?? args?.view ?? args?.name ?? null;
    if (!p_schema || !p_view) throw new Error('get_view_definition requires p_schema and p_view/name');
    const { data, error } = await supabase.rpc('get_view_definition', { p_schema, p_view });
    if (error) throw error;
    return asJsonContent({ schema: p_schema, view: p_view, definition: data ?? null });
}

async function tool_get_trigger_definition(args) {
    const p_schema = args?.p_schema ?? args?.schema ?? null;
    const p_trigger = args?.p_trigger ?? args?.trigger ?? args?.name ?? null;
    if (!p_schema || !p_trigger) throw new Error('get_trigger_definition requires p_schema and p_trigger/name');
    const { data, error } = await supabase.rpc('get_trigger_definition', { p_schema, p_trigger });
    if (error) throw error;
    // data is a row or null; normalize to object or null
    const row = Array.isArray(data) ? (data[0] ?? null) : data ?? null;
    return asJsonContent(row ?? { schema: p_schema, trigger: p_trigger, definition: null });
}

//////////////////////////////
// tool_send_email (WITH ATTACHMENT SUPPORT - FIXED)
// ✅ Creates drafts with tracking headers (X-Agent-Tag)
// ✅ Sends emails directly with full tracking
// ✅ Supports file attachments (PDF, etc.)
// ❌ NO send_draft mode - use Gmail API directly to send drafts
// ✅ Ingest cron handles all tracking activation
// 🔧 FIX: No longer defaults To: field to user's own email
// 🔧 FIX: Parses attachments if received as JSON string
//////////////////////////////
// Facebook Marketplace Messenger
//////////////////////////////
const FB_GRAPH = 'https://graph.facebook.com/v25.0';

async function fbGet(path, params = {}) {
    const token = process.env.FB_API_Key;
    if (!token) throw new Error('FB_API_Key not set in environment');
    const qs = new URLSearchParams({ ...params, access_token: token }).toString();
    const res = await fetch(`${FB_GRAPH}${path}?${qs}`);
    const json = await res.json();
    if (json.error) throw new Error(`FB API error: ${json.error.message} (code ${json.error.code})`);
    return json;
}

async function fbPost(path, body = {}) {
    const token = process.env.FB_API_Key;
    if (!token) throw new Error('FB_API_Key not set in environment');
    const res = await fetch(`${FB_GRAPH}${path}?access_token=${token}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
    });
    const json = await res.json();
    if (json.error) throw new Error(`FB API error: ${json.error.message} (code ${json.error.code})`);
    return json;
}

async function tool_facebook_messages(args) {
    try {
        const { action, page_id = '1116933241495616', conversation_id, recipient_id, message, user_id, limit = 20, after } = args || {};

        if (action === 'list_conversations') {
            // Fetch Page's Marketplace conversations
            const params = {
                fields: 'id,updated_time,snippet,participants,tags',
                limit,
            };
            if (after) params.after = after;
            const data = await fbGet(`/${page_id}/conversations`, params);
            // Filter to Marketplace threads only (tag = MARKETPLACE or MARKET)
            const threads = (data.data || []).filter(c => {
                const tags = c.tags?.data?.map(t => t.name) || [];
                return tags.some(t => /market/i.test(t)) || true; // include all if no tag filter needed
            });
            return asJsonContent({ conversations: threads, paging: data.paging });
        }

        if (action === 'get_thread') {
            if (!conversation_id) throw new Error('conversation_id required for get_thread');
            const data = await fbGet(`/${conversation_id}/messages`, {
                fields: 'id,message,from,created_time,attachments',
                limit,
                ...(after ? { after } : {}),
            });
            return asJsonContent({ messages: data.data || [], paging: data.paging });
        }

        if (action === 'send_reply') {
            if (!recipient_id) throw new Error('recipient_id (buyer PSID) required for send_reply');
            if (!message) throw new Error('message required for send_reply');
            const data = await fbPost('/me/messages', {
                recipient: { id: recipient_id },
                message: { text: message },
                messaging_type: 'RESPONSE',
            });

            // Log sent message to finance.fb_messages
            try {
                const MY_PAGE_ID = '1116933241495616';
                const now = new Date().toISOString();

                // Inherit listing_id from existing thread rows if available
                let existingListingId = null;
                if (conversation_id) {
                    try {
                        const listingCheck = await callTool('query_table', {
                            schema: 'finance', table: 'fb_messages',
                            select: ['listing_id'],
                            where: { fb_conversation_id: { eq: conversation_id }, listing_id: { not_null: true } },
                            limit: 1,
                        });
                        existingListingId = listingCheck?.content?.[0]
                            ? JSON.parse(listingCheck.content[0].text)?.rows?.[0]?.listing_id || null
                            : null;
                    } catch { /* no existing rows */ }
                }

                await callTool('upsert_data', {
                    schema: 'finance',
                    table: 'fb_messages',
                    data: {
                        fb_message_id: data.message_id,
                        fb_conversation_id: conversation_id || null,
                        listing_id: existingListingId,
                        from_name: 'Apartment Sale - Furniture & Household Items',
                        from_fb_id: MY_PAGE_ID,
                        body: message,
                        sent_at: now,
                        is_from_me: true,
                        notified_at: now, // no need to notify on own messages
                        source: 'send_reply',
                    },
                    on_conflict: 'fb_message_id',
                    pk: 'fb_message_id',
                });
                console.log(`[facebook_messages] Logged send_reply to DB: ${data.message_id}`);
            } catch (dbErr) {
                console.error(`[facebook_messages] DB log failed (send still succeeded): ${dbErr.message}`);
            }

            return asJsonContent({ ok: true, message_id: data.message_id, recipient_id: data.recipient_id });
        }

        if (action === 'get_profile') {
            if (!user_id) throw new Error('user_id (buyer PSID) required for get_profile');
            const data = await fbGet(`/${user_id}`, {
                fields: 'name,profile_pic,first_name,last_name',
            });
            return asJsonContent(data);
        }

        throw new Error(`Unknown action: ${action}. Valid: list_conversations, get_thread, send_reply, get_profile`);

    } catch (e) {
        return asJsonContent({ error: 'facebook_messages_error', message: e.message });
    }
}
// 🔧 FIX: HTML formatting now works correctly with attachments
//////////////////////////////
// --- Reply threading ---------------------------------------------------------
// Gmail's internal message IDs (e.g. 1a217f863d2820ad) mean nothing to the
// recipient's mailbox; In-Reply-To/References must carry the RFC 5322
// Message-ID header of the parent, or Gmail recipients see a new conversation.
const REFERENCES_TAIL = 15; // References = first ID + last 15

function stripAngles(id) {
    return String(id || "").trim().replace(/^<+/, "").replace(/>+$/, "").trim();
}

function headerOf(msg, name) {
    const h = (msg?.payload?.headers || []).find(x => x.name.toLowerCase() === name.toLowerCase());
    return h ? h.value : null;
}

function buildReferences(parentReferences, parentMsgId) {
    const ids = [];
    for (const raw of String(parentReferences || "").split(/\s+/)) {
        const id = stripAngles(raw);
        if (id && !ids.includes(id)) ids.push(id);
    }
    if (!ids.includes(parentMsgId)) ids.push(parentMsgId);
    const capped = ids.length > REFERENCES_TAIL + 1
        ? [ids[0], ...ids.slice(-REFERENCES_TAIL)]
        : ids;
    return capped.map(id => `<${id}>`).join(" ");
}

async function gmailGetJson(accessToken, path) {
    const res = await fetch(`https://gmail.googleapis.com/gmail/v1/users/me/${path}`, {
        headers: { Authorization: `Bearer ${accessToken}` },
    });
    const json = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(`Gmail ${res.status} on ${path.split("?")[0]}: ${json?.error?.message || "unknown error"}`);
    return json;
}

/**
 * Resolve the parent message of a reply.
 * Returns { status: "ok", parent_rfc_id, parent_gmail_id, inReplyTo, references, parentSubject, source }
 *      or { status: "degraded", reason }.
 */
async function resolveReplyThreading(accessToken, threadId, inReplyToArg) {
    const META = "format=metadata&metadataHeaders=Message-ID&metadataHeaders=References&metadataHeaders=Subject";
    const ok = (msg, rfcId, source) => {
        const id = stripAngles(rfcId);
        return {
            status: "ok",
            source,
            parent_rfc_id: id,
            parent_gmail_id: msg?.id || null,
            inReplyTo: `<${id}>`,
            references: buildReferences(msg ? headerOf(msg, "References") : null, id),
            parentSubject: msg ? headerOf(msg, "Subject") : null,
        };
    };

    try {
        const arg = inReplyToArg ? stripAngles(inReplyToArg) : null;
        let thread = null;
        const loadThread = async () => {
            if (!thread) thread = await gmailGetJson(accessToken, `threads/${encodeURIComponent(threadId)}?${META}`);
            return thread;
        };

        // 1) Caller passed a real Message-ID: use it, and find it in the thread for References/Subject.
        if (arg && arg.includes("@")) {
            let match = null;
            try {
                match = ((await loadThread()).messages || [])
                    .find(m => stripAngles(headerOf(m, "Message-ID")) === arg) || null;
            } catch (e) {
                console.warn(`[send_email] threading: thread lookup failed (${e.message}); using passed Message-ID alone`);
            }
            return ok(match, arg, match ? "message_id_arg" : "message_id_arg_not_in_thread");
        }

        // 2) Caller passed a Gmail internal ID: look up its real Message-ID.
        if (arg) {
            const msg = await gmailGetJson(accessToken, `messages/${encodeURIComponent(arg)}?${META}`);
            const rfc = headerOf(msg, "Message-ID");
            if (!rfc) return { status: "degraded", reason: `message ${arg} has no Message-ID header` };
            if (msg.threadId && msg.threadId !== threadId) {
                console.warn(`[send_email] threading: in_reply_to ${arg} belongs to thread ${msg.threadId}, not ${threadId}`);
            }
            return ok(msg, rfc, "gmail_id_lookup");
        }

        // 3) No in_reply_to: newest received message, else newest sent.
        const msgs = ((await loadThread()).messages || [])
            .filter(m => !(m.labelIds || []).includes("DRAFT") && headerOf(m, "Message-ID"))
            .sort((a, b) => Number(a.internalDate || 0) - Number(b.internalDate || 0));
        const received = msgs.filter(m => !(m.labelIds || []).includes("SENT"));
        const parent = received[received.length - 1] || msgs[msgs.length - 1];
        if (!parent) return { status: "degraded", reason: `no message with a Message-ID in thread ${threadId}` };
        return ok(parent, headerOf(parent, "Message-ID"),
            received.length ? "newest_received" : "newest_sent_fallback");
    } catch (e) {
        return { status: "degraded", reason: e.message };
    }
}

// --- Send guard (used by http_fetch) ----------------------------------------
// Matches only POSTs to Gmail's send endpoints; every other request is untouched.
const GMAIL_SEND_PATH_RE = /^(\/upload)?\/gmail\/v1\/users\/me\/(drafts\/send|messages\/send)$/;

function isGmailSendRequest(u, method) {
    return u.hostname === "gmail.googleapis.com"
        && String(method || "GET").toUpperCase() === "POST"
        && GMAIL_SEND_PATH_RE.test(u.pathname);
}

function parseMimeHeaders(mime) {
    const head = String(mime).split(/\r?\n\r?\n/)[0].replace(/\r?\n[ \t]+/g, " ");
    const out = {};
    for (const line of head.split(/\r?\n/)) {
        const i = line.indexOf(":");
        if (i > 0) out[line.slice(0, i).trim().toLowerCase()] = line.slice(i + 1).trim();
    }
    return out;
}

/**
 * Decide whether a Gmail send is a reply with valid threading headers.
 * Returns { ok: true, reason } or { ok: false, reason }. Any lookup failure → ok: false.
 */
async function checkReplyThreading(pathname, body, accessToken) {
    try {
        let parsed = body;
        if (typeof body === "string") {
            try { parsed = JSON.parse(body); } catch { parsed = { __rawMime: body }; } // upload form sends raw RFC 822
        }
        parsed = parsed || {};

        let threadId = null;
        let inReplyTo = null;
        let excludeDraftMsgId = null;

        if (pathname.endsWith("/drafts/send")) {
            const draftId = parsed.id;
            if (!draftId) return { ok: false, reason: "drafts/send body has no draft id" };
            const d = await gmailGetJson(accessToken,
                `drafts/${encodeURIComponent(draftId)}?format=metadata&metadataHeaders=In-Reply-To`);
            threadId = d.message?.threadId || null;
            inReplyTo = headerOf(d.message, "In-Reply-To");
            excludeDraftMsgId = d.message?.id || null;
        } else {
            const raw = parsed.__rawMime
                ?? (parsed.raw ? Buffer.from(String(parsed.raw).replace(/-/g, "+").replace(/_/g, "/"), "base64").toString("utf8") : "");
            inReplyTo = parseMimeHeaders(raw)["in-reply-to"] || null;
            threadId = parsed.threadId || null;
        }

        // Reply = thread already holds a non-draft message (a new email's thread holds only itself).
        let isReply = false;
        if (threadId) {
            const t = await gmailGetJson(accessToken, `threads/${encodeURIComponent(threadId)}?format=minimal`);
            isReply = (t.messages || []).some(m => m.id !== excludeDraftMsgId && !(m.labelIds || []).includes("DRAFT"));
        }
        if (!isReply && !inReplyTo) return { ok: true, reason: "new message, not a reply" };

        if (!inReplyTo) return { ok: false, reason: `reply in thread ${threadId} has no In-Reply-To header` };
        const id = stripAngles(inReplyTo);
        if (!id.includes("@")) return { ok: false, reason: `In-Reply-To ${inReplyTo} is a Gmail internal ID, not a Message-ID` };
        if (/^<{2,}|>{2,}$/.test(inReplyTo.trim())) return { ok: false, reason: `In-Reply-To ${inReplyTo} has doubled angle brackets` };
        return { ok: true, reason: "reply with valid In-Reply-To" };
    } catch (e) {
        return { ok: false, reason: `threading check failed: ${e.message}` };
    }
}

async function tool_send_email(args) {
    const {
        to,
        cc,
        bcc,
        subject,
        body,
        track = true, // Always default to tracking
        mode = "draft", // "send" | "draft" (send_draft removed)
        attachments = [], // NEW: Array of {filename, filepath, mimeType} or {filename, content, mimeType}
        signature_template = "none",  // ← NEW
        include_signature = false,             // ← NEW
        sender_template = "basic",
        create_followup_event = false,
        followup_days = 7,
        followup_time = "16:00:00"        
        
    } = args || {};

    if (mode === "send") throw new Error("Direct send temporarily disabled");

    // 🔧 FIX: Parse attachments if it comes as a JSON string
    let parsedAttachments = attachments;
    if (typeof attachments === 'string') {
        try {
            parsedAttachments = JSON.parse(attachments);
        } catch (e) {
            console.error('[send_email] Failed to parse attachments:', e);
            parsedAttachments = [];
        }
    }

    console.log('[send_email] DEBUG: received attachments =', JSON.stringify(parsedAttachments, null, 2));
    if (parsedAttachments.length > 0) {
        console.log('[send_email] DEBUG: first attachment =', parsedAttachments[0]);
        console.log('[send_email] DEBUG: filepath =', parsedAttachments[0]?.filepath);
        console.log('[send_email] DEBUG: content =', parsedAttachments[0]?.content);
    }

    // ✅ Validate send_draft is not used
    if (mode === "send_draft") {
        throw new Error(
            "send_draft mode is deprecated. Use Gmail API directly to send drafts:\n" +
            "http_fetch with url: 'https://gmail.googleapis.com/gmail/v1/users/me/drafts/send' and body: {id: 'draft_id'}"
        );
    }

    // ✅ Validate input based on mode
    if (
        ((mode === "send" && (!to || (!subject && !(args.thread_id || args.threadId)) || !body)) ||
            (mode === "draft" && !subject && !body))
    ) {
        throw new Error("Missing required fields: subject, body (and to if sending)");
    }

    console.log(`[send_email] Preparing email (${mode}): ${to || "(no recipient)"} (${subject})`);

    // --- Load Gmail token ---
    const tokenFile = "/opt/supabase-mcp/secrets/gmail_token.json";
    if (!fs.existsSync(tokenFile)) throw new Error("Missing Gmail token file at " + tokenFile);

    const tokenData = JSON.parse(fs.readFileSync(tokenFile, "utf8"));
    const accessToken = tokenData.access_token || tokenData.token;
    if (!accessToken) throw new Error("No access_token in Gmail token file");

    // --- Reply threading: resolve the parent's real Message-ID ---
    const threadIdArg = args.thread_id || args.threadId || null;
    const inReplyToArg = args.in_reply_to || args.inReplyTo || null;
    let threading = { status: "none" };
    if (threadIdArg) {
        threading = await resolveReplyThreading(accessToken, threadIdArg, inReplyToArg);
        if (threading.status === "degraded") {
            if (mode === "send") {
                throw new Error(`Refusing to send unthreaded reply in thread ${threadIdArg}: ${threading.reason}. ` +
                    `Pass in_reply_to as the parent's Message-ID header, or create a draft.`);
            }
            console.warn(`[send_email] ⚠️ threading degraded (draft created without reply headers): ${threading.reason}`);
        } else {
            console.log(`[send_email] threading: In-Reply-To ${threading.inReplyTo} (${threading.source})`);
        }
    }

    // --- Build unique tag ---
    const tag = "REQ-" + Math.random().toString(36).slice(2, 8).toUpperCase();

    // --- From Address Templates ---
    const SENDER_TEMPLATES = {
        consulting: {
            name: "Steve Elliott (Harvard University, Statistics)",
            email: process.env.SIGNATURE_EMAIL
        },
        professional: {
            name: "Steve Elliott",
            email: process.env.MCP_FROM_EMAIL_HARVARD
        },
        basic: {
            name: "Steve Elliott",
            email: process.env.MCP_FROM_EMAIL_GMAIL
        }
    };

    // --- Select from address template ---
    let fromName, fromEmail;

    const senderTemplate = (sender_template || 'professional').toLowerCase().trim();

    if (SENDER_TEMPLATES.hasOwnProperty(senderTemplate)) {
        fromName = SENDER_TEMPLATES[senderTemplate].name;
        fromEmail = SENDER_TEMPLATES[senderTemplate].email;
    } else {
        console.warn(`[send_email] Unknown from template: "${senderTemplate}", using professional`);
        fromName = SENDER_TEMPLATES.professional.name;
        fromEmail = SENDER_TEMPLATES.professional.email;
    }

    console.log(`[send_email] Using from address: ${fromName} <${fromEmail}>`);

    // --- Subject sanitization utility (prevents UTF-8/Latin-1 dash issues) ---
    function sanitizeSubject(text = "") {
        // First, do the basic sanitization
        const sanitized = text
            .normalize("NFKC")
            .replace(/[–—]/g, "-") // replace en dash / em dash
            .replace(/[""]/g, '"') // replace curly quotes
            .replace(/['']/g, "'") // replace curly apostrophes
            .replace(/\s+/g, " ")  // collapse double spaces
            .trim();

        // Then, check if it contains non-ASCII characters
        const hasNonAscii = /[^\x00-\x7F]/.test(sanitized);

        if (hasNonAscii) {
            // Encode using RFC 2047 format: =?UTF-8?B?base64?=
            const base64 = Buffer.from(sanitized, 'utf8').toString('base64');
            return `=?UTF-8?B?${base64}?=`;
        }

        return sanitized;
    }

    // --- Body sanitization utility (HTML-safe) ---
    function sanitizeBody(html = "") {
        if (!html) return "";

        // Normalize Unicode
        let sanitized = html.normalize("NFKC");

        // Replace problematic punctuation
        sanitized = sanitized
            .replace(/[–—]/g, "-")
            .replace(/[""]/g, '"')
            .replace(/['']/g, "'");

        // Optional: fix any non-breaking spaces that Gmail often misreads
        sanitized = sanitized.replace(/\u00A0/g, " ");

        return sanitized.trim();
    }

    // --- Signature Templates ---
    const SIGNATURE_TEMPLATES = {
        professional: `
<br><br>
--<br>
<b style="font-family: Georgia, serif; font-size: 11pt; line-height: 1.3;">Steve Elliott</b><br>
<i style="font-family: Arial, Helvetica, sans-serif; font-size: 10.5pt; line-height: 1.3;">Independent Statistical Consultant — Research & Evaluation</i><br>
<span style="font-family: Georgia, serif; font-size: 10.5pt; line-height: 1.3;">A.B., Harvard University — Statistics</span><br>
<span style="font-family: Arial, Helvetica, sans-serif; font-size: 10pt; line-height: 1.3;">
📧 <a href="mailto:${process.env.SIGNATURE_EMAIL}" style="color:#1a0dab; text-decoration:underline;">${process.env.SIGNATURE_EMAIL}</a><br>
🔗 <a href="${process.env.SIGNATURE_LINKEDIN}" target="_blank" style="color:#1a0dab; text-decoration:underline;">LinkedIn</a>
</span>
`,

        basic: `
<br>Best,
<br>
Steve Elliott
`,

        none: ''  // Allow signature-less emails
    };

    // --- Tracking logic ---
    const shouldTrack = track !== false; // Respect explicit false

    // ✅ Enable reply tracking by default
    const shouldMarkReplyTracked = args.reply_tracking !== false;

    // Mark as reply-to-sent only if explicitly passed
    const shouldMarkReplySent = args.reply_to_sent === true;

    // --- Pre-escaped input guard ---
    // Real incident (2026-07-21, tag REQ-RSXFFG): a client composed the tool call
    // with HTML-entity-escaped args (&lt;p&gt; body, &lt;&gt; subject). With no real
    // tags present, the plain-text wrap branch shipped the entities visibly to the
    // recipient. If the body looks like escaped HTML (escaped tags, no real ones),
    // decode entities once before HTML detection; same for entity-bearing subjects.
    function decodeHtmlEntities(text = "") {
        return text
            .replace(/&#x([0-9a-f]+);/gi, (_, h) => String.fromCodePoint(parseInt(h, 16)))
            .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(Number(d)))
            .replace(/&lt;/g, "<").replace(/&gt;/g, ">")
            .replace(/&quot;/g, '"').replace(/&apos;/g, "'")
            .replace(/&nbsp;/g, " ")
            .replace(/&mdash;/g, "—").replace(/&ndash;/g, "–")
            .replace(/&rsquo;/g, "'").replace(/&lsquo;/g, "'")
            .replace(/&rdquo;/g, '"').replace(/&ldquo;/g, '"')
            .replace(/&amp;/g, "&"); // last, so &amp;lt; can't double-decode
    }

    let bodyArg = body;
    if (typeof bodyArg === 'string'
        && /&lt;\/?[a-z]/i.test(bodyArg)
        && !/<\/?[a-z][\s\S]*>/i.test(bodyArg)) {
        console.warn('[send_email] ⚠️ body arrived HTML-entity-escaped with no real tags — decoding before HTML detection');
        bodyArg = decodeHtmlEntities(bodyArg);
    }
    let subjectArg = subject;
    if (!subjectArg && threading.status === "ok" && threading.parentSubject) {
        const ps = threading.parentSubject.trim();
        subjectArg = /^re\s*:/i.test(ps) ? ps : `Re: ${ps}`;
    }
    if (typeof subjectArg === 'string' && /&(lt|gt|amp|quot|apos|nbsp|mdash|ndash|#\d+|#x[0-9a-f]+);/i.test(subjectArg)) {
        console.warn('[send_email] ⚠️ subject contains HTML entities — decoding');
        subjectArg = decodeHtmlEntities(subjectArg);
    }

    // 5️⃣ Add subject/body sanitization before MIME
    const originalSubject = subjectArg || "(no subject)"; // ← ADD THIS LINE
    const safeSubject = sanitizeSubject(subjectArg || "(no subject)");
    const safeBody = sanitizeBody(bodyArg || "(empty message)");
    let finalBody = safeBody;
    // Ensure the sanitized body remains valid UTF-8 text
    finalBody = Buffer.from(finalBody, "utf8").toString("utf8");

    // --- Select signature template ---
    let selectedSignature = '';

    if (include_signature !== false) {
        const template = (signature_template || 'professional').toLowerCase().trim();

        if (SIGNATURE_TEMPLATES.hasOwnProperty(template)) {
            selectedSignature = SIGNATURE_TEMPLATES[template];
        } else {
            console.warn(`[send_email] Unknown signature template: "${template}", using professional`);
            selectedSignature = SIGNATURE_TEMPLATES.professional;
        }
    }

    // --- Detect or wrap HTML content ---
    let isHtml = /<\/?[a-z][\s\S]*>/i.test(finalBody);

    // If not already HTML, wrap body and convert paragraphs properly
    if (!isHtml) {
        // Split on double newlines to get paragraphs
        const paragraphs = finalBody.split(/\n\n+/);
        // Wrap each paragraph in <p> tags, converting single newlines to <br>
        const htmlParagraphs = paragraphs
            .map(p => `<p>${p.trim().replace(/\n/g, "<br>")}</p>`)
            .join('\n');
        finalBody = `<html><body>${htmlParagraphs}</body></html>`;
        isHtml = true;
    }

    const contentType = "text/html; charset=UTF-8";

    // --- Inject signature (only if not empty) ---
    if (selectedSignature) {
        if (/<\/body>/i.test(finalBody)) {
            finalBody = finalBody.replace(/<\/body>/i, `${selectedSignature}</body>`);
        } else {
            finalBody += selectedSignature;
        }
    }

    // --- Add tracking pixel if tracking is enabled ---
    if (shouldTrack) {
        const pixelUrl = `https://${process.env.SUPABASE_PROJECT_REF}.supabase.co/functions/v1/track_email_open?tag=${tag}`;
        const pixelHtml = `<img src="${pixelUrl}" width="1" height="1" style="display:none;" alt="">`;

        if (/<\/body>/i.test(finalBody)) {
            finalBody = finalBody.replace(/<\/body>/i, `${pixelHtml}</body>`);
        } else {
            finalBody += `\n\n${pixelHtml}`;
        }
    }




    // --- Process attachments ---
    const processedAttachments = [];

    for (const att of parsedAttachments) {
        let content;

        if (att.content) {
            // Content already provided (base64)
            content = att.content;
        } else if (att.filepath) {
            // Read file and convert to base64
            if (!fs.existsSync(att.filepath)) {
                throw new Error(`Attachment file not found: ${att.filepath}`);
            }
            const fileBuffer = fs.readFileSync(att.filepath);
            content = fileBuffer.toString("base64");
        } else {
            throw new Error("Attachment must have either 'content' or 'filepath'");
        }

        processedAttachments.push({
            filename: att.filename,
            mimeType: att.mimeType || "application/octet-stream",
            content: content
        });

        console.log(`[send_email] Attached: ${att.filename} (${att.mimeType || "application/octet-stream"})`);
    }

    // --- Build MIME message ---
    const boundary = "----=_Part_" + Math.random().toString(36).slice(2, 15);
    const hasAttachments = processedAttachments.length > 0;

    // 🔧 FIX: Build headers conditionally - only add To: if provided
    const mimeLines = [
        `From: "${fromName}" <${fromEmail}>`,
        `Reply-To: "${fromName}" <${fromEmail}>`,
    ];

    // Only add To: header if recipient is provided
    if (to) {
        mimeLines.push(`To: ${to}`);
    }

    // Add CC header if provided
    if (cc) {
        mimeLines.push(`Cc: ${cc}`);
    }

    // Add BCC header if provided
    if (bcc) {
        mimeLines.push(`Bcc: ${bcc}`);
    }

    mimeLines.push(`Subject: ${safeSubject}`);

    // ✅ Always add X-Agent-Tag header if tracking is enabled (even for drafts)
    if (shouldTrack) {
        mimeLines.push(`X-Agent-Tag: ${tag}`);
    }

    if (create_followup_event) {
        mimeLines.push(`X-Followup-Enabled: true`);
        mimeLines.push(`X-Followup-Days: ${followup_days}`);
        mimeLines.push(`X-Followup-Time: ${followup_time}`);
        mimeLines.push(`X-Sender-Template: ${senderTemplate}`);
        mimeLines.push(`X-Signature-Template: ${signature_template || 'none'}`);
    }

    // Add reply headers if in reply mode
    if (threading.status === "ok") {
        mimeLines.push(`In-Reply-To: ${threading.inReplyTo}`);
        mimeLines.push(`References: ${threading.references}`);
    }

    if (hasAttachments) {
        // Multipart MIME with attachments - 🔧 FIXED HTML encoding
        mimeLines.push(`MIME-Version: 1.0`);
        mimeLines.push(`Content-Type: multipart/mixed; boundary="${boundary}"`);
        mimeLines.push("");
        mimeLines.push(`--${boundary}`);
        mimeLines.push(`Content-Type: ${contentType}`);
        mimeLines.push("");
        mimeLines.push(finalBody);

        // Add each attachment
        for (const att of processedAttachments) {
            mimeLines.push("");
            mimeLines.push(`--${boundary}`);
            mimeLines.push(`Content-Type: ${att.mimeType}; name="${att.filename}"`);
            mimeLines.push(`Content-Disposition: attachment; filename="${att.filename}"`);
            mimeLines.push(`Content-Transfer-Encoding: base64`);
            mimeLines.push(`Content-ID: <${Math.random().toString(36).slice(2, 12)}>`);
            mimeLines.push("");

            // Split base64 into 76-char lines (RFC 2045)
            const lines = att.content.match(/.{1,76}/g) || [];
            mimeLines.push(...lines);
        }

        mimeLines.push(`--${boundary}--`);
    } else {
        // Simple MIME without attachments
        mimeLines.push(`Content-Type: ${contentType}`);
        mimeLines.push("");
        mimeLines.push(finalBody);
    }

    const mime = mimeLines.join("\r\n");

    const raw = Buffer.from(mime)
        .toString("base64")
        .replace(/\+/g, "-")
        .replace(/\//g, "_")
        .replace(/=+$/, "");

    // --- Determine Gmail endpoint ---
    const endpoint =
        mode === "draft"
            ? "https://gmail.googleapis.com/gmail/v1/users/me/drafts"
            : "https://gmail.googleapis.com/gmail/v1/users/me/messages/send";

    // --- Build payload for Gmail API ---
    const payload =
        mode === "draft"
            ? {
                message: {
                    raw,
                    ...(threadIdArg ? { threadId: threadIdArg } : {}),
                },
            }
            : {
                raw,
                ...(threadIdArg ? { threadId: threadIdArg } : {}),
            };

    // --- Send or create draft ---
    const res = await fetch(endpoint, {
        method: "POST",
        headers: {
            Authorization: `Bearer ${accessToken}`,
            "Content-Type": "application/json",
        },
        body: JSON.stringify(payload),
    });

    const json = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(`Gmail API error: ${res.status} ${JSON.stringify(json)}`);

    // --- Extract IDs from response ---
    let messageId = json.id || json.message?.id || null;
    let draftId = mode === "draft" ? json.id : null;
    let threadId =
        mode === "draft"
            ? json.message?.threadId || threadIdArg || null
            : json.threadId || threadIdArg || null;
    if (!threadId && json.thread?.id) threadId = json.thread.id;

    console.log(`[send_email] ✅ ${mode === "draft" ? "Draft created" : "Sent"} (tag: ${shouldTrack ? tag : "none"}, message_id: ${messageId})`);

    // --- Tracking & logging (ONLY for direct sends, NOT drafts) ---
    async function insertWithRetry(toolName, args, retries = 2, delayMs = 800) {
        for (let attempt = 1; attempt <= retries + 1; attempt++) {
            try {
                return await callTool(toolName, args);
            } catch (err) {
                if (attempt <= retries) {
                    const backoff = delayMs * Math.pow(2, attempt - 1);
                    console.warn(`[send_email] ⚠️ ${toolName} attempt ${attempt} failed: ${err.message}. Retrying in ${backoff}ms...`);
                    await new Promise((r) => setTimeout(r, backoff));
                } else {
                    throw err;
                }
            }
        }
    }

    // ✅ ONLY log tracking for direct sends (mode === "send")
    // ✅ For drafts, the ingest cron will handle tracking when sent from Gmail UI
    if (shouldTrack && mode === "send") {
        try {
            const now = new Date().toISOString();

            console.log(`[send_email] 🧩 Logging tracking data for direct send (tag: ${tag})...`);

            await insertWithRetry("upsert_data", {
                schema: "gmail",
                table: "all_emails",
                data: {
                    message_id: messageId,
                    thread_id: threadId,
                    subject: originalSubject,
                    from_email: fromEmail,
                    to_email: to,
                    cc_email: cc || null,             
                    bcc_email: bcc || null,            
                    body_html: finalBody, // ← ADD THIS
                    body_text: safeBody.replace(/<[^>]+>/g, ''), // ← ADD THIS (strip HTML)
                    tracked_tag: tag,
                    gmail_date: now,
                    created_at: now,
                    updated_at: now,

                    // Tracking + reply logic
                    is_tracked: true,
                    tracking_active: true, // Active immediately for direct sends
                    is_reply_to_tracked: shouldMarkReplyTracked || false,
                    is_reply_to_sent: shouldMarkReplySent || false,
                    last_checked_at: null,
                    is_read: false,
                    is_starred: false,
                    is_important: false,
                    labels: ["SENT"],
                    opened_at: null,
                    message_type: "sent",
                    source: "tool_send_email",
                },
                on_conflict: "message_id",
                pk: "message_id",
                returning: "representation",
            });

            console.log(`[send_email] ✅ Tracking logged successfully (tag: ${tag}, message_id: ${messageId})`);
        } catch (err) {
            console.error(`[send_email] ⚠️ Tracking logging failed: ${err.message}`);
            console.error(`[send_email] ⚠️ Error stack:`, err.stack);
            // Don't throw - email was sent successfully, tracking can be picked up by ingest cron
        }
    } else if (shouldTrack && mode === "draft") {
        console.log(`[send_email] 📝 Draft created with tracking tag ${tag}. Ingest cron will activate tracking when sent.`);
    }

    // --- Return comprehensive metadata ---
    return asJsonContent({
        ok: true,
        mode,
        message_id: messageId,
        draft_id: draftId, // Only set for drafts
        thread_id: threadId,
        threading: threading.status,
        ...(threading.status === "ok" ? {
            in_reply_to: threading.inReplyTo,
            threading_source: threading.source,
        } : {}),
        ...(threading.status === "degraded" ? { threading_reason: threading.reason } : {}),
        tag: shouldTrack ? tag : null,
        to,
        cc: cc || null,                          
        bcc: bcc || null,                         
        subject: originalSubject,
        from: fromEmail,
        from_name: fromName,                    
        sender_template_used: senderTemplate,       
        tracked: shouldTrack,
        tracking_active: shouldTrack && mode === "send", // Only active for direct sends
        is_reply_to_tracked: shouldMarkReplyTracked || false,
        is_reply_to_sent: shouldMarkReplySent || false,
        attachments_count: processedAttachments.length,
        signature_used: include_signature !== false ? (signature_template || 'professional') : 'none',
        followup_event_enabled: create_followup_event, 
        followup_days: create_followup_event ? followup_days : null, 
    });
}



/* ========================= PART 2/4 END =========================
   Next: PART 3/4 will implement the Advanced HTTP fetch adapter:
   - per-host token bucket, retries/backoff, redirect policy
   - host allow/deny + local/priv IP blocking
   - max_bytes clamp, streaming save, destination saving (GitHub/Supabase)
   - pagination helpers, conditional headers/auth tokens
================================================================== */
/**
 * MCP Supabase HTTP Server — Extended (PART 3/4, Completed)
 * (historical banner — single file now, deployed at /opt/supabase-mcp/custom)
 *
 * This part implements the Advanced HTTP Fetch adapter:
 *  - Per-host token bucket rate limiting
 *  - Retries with exponential backoff + jitter
 *  - Redirect policy (any | same_host | same_site | allow_hosts_only)
 *  - Host allow/deny lists + localhost/private-IP blocking
 *  - Response size clamping (max_bytes)
 *  - Streaming save to file
 *  - Destinations: GitHub, Supabase Storage, Supabase Table
 *  - Destination chains (sequential saves w/ templating)
 *  - Pagination via Link rel=next, page numbers, cursors
 *  - Cache/auth headers (ETag, If-Modified-Since, Authorization per host)
 *  - UA/Accept-Language pools
 *  - Trace/debug metadata
 */

/* ---------- Local imports from previous parts ---------- */
/* (We assume the following are available from PART 1):
   - supabase (client)
   - SUPABASE_URL, SUPABASE_SERVICE_ROLE, SUPABASE_STORAGE_BUCKET
   - GITHUB_TOKEN, GITHUB_REPO, GITHUB_BRANCH
   - FETCH_* env knobs
   - encodeToken, nowIso, splitFqtn, safelyParseJSON
*/

//////////////////////////////
// Host/IP safety helpers
//////////////////////////////
function isPrivateHost(host){
  const ipVer = net.isIP(host);
  if (ipVer === 4) {
    const parts = host.split('.').map(Number);
    if (parts[0] === 0) return true;
    if (parts[0] === 10) return true;
    if (parts[0] === 127) return true;                       // whole 127/8
    if (parts[0] === 169 && parts[1] === 254) return true;   // link-local / cloud metadata
    if (parts[0] === 172 && parts[1] >= 16 && parts[1] <= 31) return true;
    if (parts[0] === 192 && parts[1] === 168) return true;
  } else if (ipVer === 6) {
    const h = host.toLowerCase();
    if (h === '::' || h === '::1') return true;
    if (h.startsWith('fe80') || h.startsWith('fc') || h.startsWith('fd')) return true;
    if (h.startsWith('::ffff:')) return isPrivateHost(h.slice(7)); // v4-mapped
  }
  return false;
}
async function resolveHostIPs(host){
  try { const recs = await dns.lookup(host, { all:true }); return recs.map(r=>r.address); }
  catch { return []; }
}

// dns.lookup-compatible resolver that rejects private/localhost addresses at
// the exact moment a connection is opened. Passed into an undici Agent as
// connect.lookup so the address validated is guaranteed to be the address
// actually connected to — closing the TOCTOU/DNS-rebinding gap that a
// separate "resolve, check, then fetch (re-resolves)" pattern leaves open.
function safeLookup(hostname, options, callback) {
  // Must use the callback-style node:dns API here, not the node:dns/promises
  // import used elsewhere in this file (`dns`) — passing a callback to the
  // promise version silently no-ops and undici's connect hook never fires.
  dnsLookupCallback(hostname, options, (err, address, family) => {
    if (err) return callback(err);
    if (BROWSER_DENY_LOCALHOST) {
      const addrs = Array.isArray(address) ? address.map(a => a.address) : [address];
      if (addrs.some(isPrivateHost)) {
        return callback(new Error(`refusing to connect: ${hostname} resolved to a private/localhost IP`));
      }
    }
    callback(null, address, family);
  });
}
// Shared dispatcher for all outbound fetches in tool_http_fetch — pools
// connections normally when BROWSER_DENY_LOCALHOST is off (pure passthrough).
const SAFE_FETCH_DISPATCHER = new UndiciAgent({ connect: { lookup: safeLookup } });
function sameSite(u1,u2){
  try{
    const a=new URL(u1), b=new URL(u2);
    const tailA=a.hostname.split('.').slice(-2).join('.');
    const tailB=b.hostname.split('.').slice(-2).join('.');
    return tailA===tailB;
  }catch{return false;}
}
function canRedirect(fromUrl, toUrl, policy, allowRedirectHosts=[]){
  if (policy==='any') return true;
  try{
    const a=new URL(fromUrl), b=new URL(toUrl);
    if (policy==='same_host') return a.host===b.host;
    if (policy==='same_site') return sameSite(fromUrl,toUrl);
    if (policy==='allow_hosts_only') return allowRedirectHosts.includes(b.hostname);
    return true;
  }catch{return false;}
}

//////////////////////////////
// Per-host token-bucket
//////////////////////////////
const __hostBuckets = new Map();
function getBucket(host){
  let b = __hostBuckets.get(host);
  if (!b) {
    b = { tokens: FETCH_PER_HOST_CAPACITY, last: Date.now(), cap: FETCH_PER_HOST_CAPACITY, refill: FETCH_PER_HOST_REFILL };
    __hostBuckets.set(host, b);
  }
  return b;
}
function bucketTake(host, maxWaitMs){
  const b = getBucket(host);
  const now = Date.now();
  const elapsedSec = (now - b.last) / 1000;
  b.tokens = Math.min(b.cap, b.tokens + elapsedSec * b.refill);
  b.last = now;
  if (b.tokens >= 1) { b.tokens -= 1; return 0; }
  const needMs = ((1 - b.tokens) / b.refill) * 1000;
  if (needMs > maxWaitMs) return -1;
  return needMs;
}

//////////////////////////////
// Redirect policy helpers
//////////////////////////////
function normalizeHostsList(v){ if (Array.isArray(v)) return v; if (!v) return []; return [v]; }

//////////////////////////////
// Simple in-memory HTTP cache
//////////////////////////////
const __fetchCache = new Map(); // url -> { etag, last_modified }

//////////////////////////////
// Destinations (GitHub / Supabase)
//////////////////////////////
// ============================================================
// Destinations helper (Supabase Storage, Supabase Table, GitHub)
// ============================================================
async function saveToDestination(dest, bytes, opts = {}) {
    // ---- entry log (we always print one line when called)
    console.error('[storage ENTRY]', {
        dest,
        hasBytes: !!bytes,
        byteType: Object.prototype.toString.call(bytes),
        opts
    });

    try {
        // No destination specified
        if (!dest || dest === 'none') {
            console.error('[storage BYPASS] no destination provided');
            return { saved: false };
        }

        // --------------------------------------------------------
        // Destination: Supabase Storage
        // --------------------------------------------------------
        if (dest === 'supabase_storage') {
            // bucket may come from opts.bucket OR env
            const bucket =
                opts.bucket ||
                (typeof SUPABASE_STORAGE_BUCKET !== 'undefined' ? SUPABASE_STORAGE_BUCKET : undefined);

            // NOTE: key (i.e. “path” inside bucket) defaults to a dated file name
            const key =
                opts.path ||
                `uploads/${Date.now()}-${Math.random().toString(36).slice(2)}.png`;

            if (!bucket) {
                console.error('[storage ERROR] missing bucket', {
                    envBucket: typeof SUPABASE_STORAGE_BUCKET !== 'undefined' ? SUPABASE_STORAGE_BUCKET : null
                });
                throw new Error('supabase_storage destination requires bucket');
            }

            console.error('[storage DEBUG] destination handler reached', { bucket, key });

            // Prefer service-role client for uploads (bypasses RLS)
            const sb = SUPABASE_SERVICE_ROLE
                ? createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE)
                : supabase;

            const buf = Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes || []);
            const bytesLength = buf.length || 0;
            console.error('[storage DEBUG] uploading to Supabase', {
                bucket,
                key,
                bytesLength
            });

            const { data, error } = await sb
                .storage
                .from(bucket)
                .upload(key, buf, {
                    upsert: true,
                    contentType: opts.contentType || 'image/png'
                });

            if (error) {
                console.error('[storage ERROR]', {
                    message: error.message,
                    name: error.name,
                    status: error.status,
                    statusText: error.statusText
                });
                throw error;
            }

            // Default public-style object URL; optionally return a signed URL
            let url = `${SUPABASE_URL}/storage/v1/object/${bucket}/${key}`;

            if (opts.signedSeconds) {
                const { data: signed, error: signErr } = await sb
                    .storage
                    .from(bucket)
                    .createSignedUrl(key, Number(opts.signedSeconds));

                if (!signErr && signed?.signedUrl) {
                    url = signed.signedUrl;
                    console.error('[storage DEBUG] signed URL generated');
                } else if (signErr) {
                    console.error('[storage WARN] signed URL failed', { signErr: signErr.message || signErr });
                }
            }

            console.error('[storage SUCCESS]', { bucket, key, url });
            return { saved: true, bucket, key, url };
        }

        // --------------------------------------------------------
        // Destination: Supabase Table (store bytes into a row)
        //   opts.table:  'schema.table'  or just 'table' (defaults to 'public')
        //   opts.row:    additional columns to store
        // --------------------------------------------------------
        if (dest === 'supabase_table') {
            const fqtn = opts.table;
            if (!fqtn) throw new Error('supabase_table destination requires table (schema.table)');

            const [schema, table] = fqtn.includes('.')
                ? fqtn.split('.', 2)
                : ['public', fqtn];

            const sb = SUPABASE_SERVICE_ROLE
                ? createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE)
                : supabase;

            const row = {
                ...(opts.row || {}),
                data: Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes || []),
                created_at: new Date().toISOString()
            };

            console.error('[storage DEBUG] table insert', { schema, table, rowKeys: Object.keys(row) });

            const { data, error } = await sb
                .schema(schema)
                .from(table)
                .insert(row)
                .select();

            if (error) {
                console.error('[storage ERROR] table insert', {
                    message: error.message,
                    name: error.name,
                    status: error.status
                });
                throw error;
            }

            console.error('[storage SUCCESS] table insert', { rows: Array.isArray(data) ? data.length : 0 });
            return { saved: true, rows: data };
        }

        // --------------------------------------------------------
        // Destination: GitHub (disabled here by default)
        //   If you want to enable, make sure GITHUB_TOKEN & GITHUB_REPO are set,
        //   then implement your upload call below.
        // --------------------------------------------------------
        if (dest === 'github') {
            console.error('[storage INFO] GitHub destination reached');
            if (!GITHUB_TOKEN || !GITHUB_REPO) {
                throw new Error('GitHub destination requires GITHUB_TOKEN and GITHUB_REPO');
            }
            const path = opts.path || `uploads/${Date.now()}-${Math.random().toString(36).slice(2)}.bin`;
            const message = opts.message || 'upload artifact';
            const content = Buffer.isBuffer(bytes)
                ? bytes.toString('base64')
                : Buffer.from(bytes || []).toString('base64');

            const [owner, repo] = GITHUB_REPO.split('/');
            const res = await fetch(`https://api.github.com/repos/${owner}/${repo}/contents/${encodeURIComponent(path)}`, {
                method: 'PUT',
                headers: {
                    'Authorization': `Bearer ${GITHUB_TOKEN}`,
                    'Content-Type': 'application/json',
                    'Accept': 'application/vnd.github+json'
                },
                body: JSON.stringify({ message, content, branch: GITHUB_BRANCH || 'main' })
            });

            const j = await res.json().catch(() => ({}));
            if (!res.ok) {
                console.error('[storage ERROR] github upload failed', { status: res.status, body: j });
                throw new Error(`github upload failed: ${res.status}`);
            }
            console.error('[storage SUCCESS] github upload', { path: j?.content?.path, html: j?.content?.html_url });
            return { saved: true, path: j?.content?.path, html_url: j?.content?.html_url };
        }

        // --------------------------------------------------------
        // Unknown destination
        // --------------------------------------------------------
        console.error('[storage ERROR] unknown destination', { dest });
        return { saved: false, error: `Unknown destination: ${dest}` };

    } catch (err) {
        // one last safety-net log
        console.error('[storage FATAL]', err?.message || err);
        return { saved: false, error: err?.message || String(err) };
    }
}

//////////////////////////////
// Streaming save to file
//////////////////////////////
async function streamToFile(stream, filepath, maxBytes){
  await fsp.mkdir(path.dirname(filepath), { recursive:true });
  const tmp = filepath + '.part-' + Date.now();
  const out = fs.createWriteStream(tmp, { flags:'w', mode:0o600 });
  let written = 0;
  await new Promise((resolve, reject)=>{
    stream.on('data', chunk=>{
      written += chunk.length;
      if (maxBytes && written > maxBytes){
        out.destroy(); try{ fs.unlinkSync(tmp); }catch{}; return reject(new Error(`max_bytes exceeded (${written})`));
      }
      out.write(chunk);
    });
    stream.on('end', ()=>{ out.end(); resolve(); });
    stream.on('error', e=>{ out.destroy(); try{ fs.unlinkSync(tmp); }catch{} reject(e); });
  });
  await fsp.rename(tmp, filepath);
  return { path: filepath, bytes: written };
}

//////////////////////////////
// Helpers for pagination & JSON parsing
//////////////////////////////
function parseLinkNext(linkHeader){ if (!linkHeader) return null;
  const parts=linkHeader.split(',').map(s=>s.trim());
  for (const p of parts){ const m=p.match(/<([^>]+)>;\s*rel="([^"]+)"/i); if(m && m[2]==='next') return m[1]; }
  return null;
}
function tryParseJSON(buf){ try{ return JSON.parse(buf.toString('utf-8')); }catch{return null;} }

//////////////////////////////
// Host allow/deny helper
//////////////////////////////
function hostAllowed(host, allowHosts, denyHosts){ if (allowHosts.length && !allowHosts.includes(host)) return false; if (denyHosts.length && denyHosts.includes(host)) return false; return true; }

//////////////////////////////
// Semantic search tool
//////////////////////////////
// Server-side proxy to the search Edge Functions. The own-host guard in
// tool_http_fetch strips bearer tokens for our Supabase project, so those
// functions can't be reached through http_fetch. This tool holds the auth
// server-side and exposes only the three search functions — callers never
// see the key.
const SEMANTIC_SEARCH_FUNCTIONS = {
    generic: 'semantic-search',
    gmail: 'gmail-semantic-search',
    screenplay: 'screenplay-semantic-search',
};

async function tool_semantic_search(args = {}) {
    const { target = 'generic', timeout_ms, ...body } = args;
    const fn = SEMANTIC_SEARCH_FUNCTIONS[target];
    if (!fn) throw new Error(`unknown target '${target}' — expected one of: ${Object.keys(SEMANTIC_SEARCH_FUNCTIONS).join(', ')}`);
    if (!body.query_text && !body.query) throw new Error('query_text is required');
    const res = await fetch(`${SUPABASE_URL}/functions/v1/${fn}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'Authorization': `Bearer ${SUPABASE_ANON_KEY}` },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(Math.min(Number(timeout_ms) || 30000, 120000)),
    });
    const text = await res.text();
    let data; try { data = JSON.parse(text); } catch { data = text; }
    if (!res.ok) throw new Error(`${fn} failed: HTTP ${res.status} — ${(typeof data === 'string' ? data : JSON.stringify(data)).slice(0, 500)}`);
    return asJsonContent(data);
}

//////////////////////////////
// Agentic RAG tool (rag-service subprocess)
//////////////////////////////
// Spawns the Python rag-service (FastAPI/LangGraph core) as a short-lived
// subprocess: writes the question as JSON to stdin, reads the JSON answer from
// stdout, then the process exits — so RAM is consumed only while a query runs.
// The agent can pass only a question (+ match_count), never SQL/schema/table,
// so its reachable capability stays "retrieve and answer" over the allowlisted
// corpus. Overridable via RAG_SERVICE_DIR / RAG_SERVICE_PYTHON.
async function tool_agentic_rag_query(args = {}) {
    const { question, match_count } = args || {};
    if (!question || typeof question !== 'string') throw new Error('question (string) is required');
    const ragDir = process.env.RAG_SERVICE_DIR || new URL('./rag-service', import.meta.url).pathname;
    const py = process.env.RAG_SERVICE_PYTHON || path.join(ragDir, '.venv', 'bin', 'python');
    const { spawn } = await import('child_process');
    const payload = JSON.stringify({ question, match_count });
    return await new Promise((resolve, reject) => {
        const child = spawn(py, ['-m', 'app'], { cwd: ragDir });
        let out = '', err = '';
        const timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch {} reject(new Error('agentic_rag_query timed out')); }, 90000);
        child.stdout.on('data', d => { out += d; });
        child.stderr.on('data', d => { err += d; });
        child.on('error', e => { clearTimeout(timer); reject(new Error(`rag-service spawn failed: ${e.message}`)); });
        child.on('close', code => {
            clearTimeout(timer);
            if (code !== 0) return reject(new Error(`rag-service exited ${code}: ${(err || out).slice(0, 500)}`));
            let data; try { data = JSON.parse(out); } catch { return reject(new Error(`rag-service returned invalid JSON: ${out.slice(0, 300)}`)); }
            if (data && data.error) return reject(new Error(`rag-service error: ${data.error}`));
            resolve(asJsonContent(data));
        });
        child.stdin.write(payload);
        child.stdin.end();
    });
}

//////////////////////////////
// Screenplay RPC tool
//////////////////////////////
// Server-side proxy for the screenplay positioning RPCs. These were
// documented as raw http_fetch calls carrying the service_role key in the
// client's context; the allowlist plus the server-held client means callers
// never need a project key.
const SCREENPLAY_RPCS = new Set(['insert_element', 'insert_scene', 'move_element']);

async function tool_screenplay_rpc(args = {}) {
    const { function: fnName, args: rpcArgs = {} } = args;
    if (!SCREENPLAY_RPCS.has(fnName)) throw new Error(`unknown function '${fnName}' — expected one of: ${[...SCREENPLAY_RPCS].join(', ')}`);
    const { data, error } = await supabase.schema('screenplay').rpc(fnName, rpcArgs);
    if (error) throw new Error(`${fnName} failed: ${error.message}`);
    return asJsonContent(data);
}

//////////////////////////////
// HTTP Fetch tool
//////////////////////////////
async function tool_http_fetch(args){
  args = await maybeInjectGmailToken(args);
  args = await maybeInjectGithubToken(args);
  args = await maybeInjectAviasalesToken(args);
  args = await maybeInjectFacebookToken(args);

  const started = Date.now();
  const {
    url, method='GET', headers={}, body, timeout_ms=15000, response_type='text',
    allow_hosts, deny_hosts, redirect_policy=FETCH_REDIRECT_POLICY, allow_redirect_hosts,
    max_bytes=FETCH_MAX_BYTES_DEFAULT, save_to, paginate=false,
    destination='none', destination_opts={}, destination_chain=[],
    ua_pool=[], lang_pool=[], trace=false
  } = args || {};

  if (!url) throw new Error('Missing url');

  // Parse URL and safety checks
  const u = new URL(url);
  // The .env lists are the ceiling: a per-call allow_hosts can only narrow
  // HTTP_FETCH_ALLOW_HOSTS and a per-call deny_hosts only adds to the deny list.
  const envAllow  = normalizeHostsList(FETCH_ALLOW_HOSTS);
  const callAllow = normalizeHostsList(allow_hosts);
  const denyHosts = [...normalizeHostsList(FETCH_DENY_HOSTS), ...normalizeHostsList(deny_hosts)];
  const hostOk = (h) => hostAllowed(h, envAllow, denyHosts) && (!callAllow.length || callAllow.includes(h));
  if (!hostOk(u.hostname)) throw new Error(`host not allowed: ${u.hostname}`);

  if (BROWSER_DENY_LOCALHOST) {
    if (u.hostname==='localhost' || isPrivateHost(u.hostname)) throw new Error('localhost/private IPs are blocked');
    const resolved = await resolveHostIPs(u.hostname);
    if (resolved.some(isPrivateHost)) throw new Error('resolved to private IP — blocked');
  }

  // Apply per-host token bucket
  const wait = bucketTake(u.hostname, FETCH_PER_HOST_MAX_WAIT);
  if (wait < 0) throw new Error('rate limited (bucket)');
  if (wait > 0) await new Promise(r=>setTimeout(r, wait));

  // Build request headers (handle headers arriving as a JSON string from some MCP clients)
  const parsedHeaders = typeof headers === 'string' ? (() => { try { return JSON.parse(headers); } catch { return {}; } })() : (headers || {});
  const h = { ...parsedHeaders };
  if (ua_pool.length) h['User-Agent'] = ua_pool[Math.floor(Math.random()*ua_pool.length)];
  if (lang_pool.length) h['Accept-Language'] = lang_pool[Math.floor(Math.random()*lang_pool.length)];
  if (FETCH_CACHE_ENABLED){
    const c = __fetchCache.get(url);
    if (c?.etag) h['If-None-Match'] = c.etag;
    if (c?.last_modified) h['If-Modified-Since'] = c.last_modified;
  }
  // Never auto-attach a configured bearer token to our own Supabase project host:
  // FETCH_HOST_TOKENS can carry a service_role JWT, and the CRUD tools already
  // provide RLS-enforced (anon key) access to that host — letting http_fetch
  // attach service_role there would let any caller bypass RLS entirely.
  const isOwnSupabaseHost = SUPABASE_HOSTNAME && u.hostname === SUPABASE_HOSTNAME;
  if (isOwnSupabaseHost && FETCH_HOST_TOKENS[u.hostname]) {
    console.error(`[http_fetch] blocked auto-injected token for own Supabase host ${u.hostname} — use the CRUD tools instead`);
  }
  const token = isOwnSupabaseHost ? undefined : FETCH_HOST_TOKENS[u.hostname];
  if (token && !h['Authorization']) h['Authorization'] = token;

  // Gmail send guard: refuse replies without a real In-Reply-To. Non-send requests skip this.
  if (isGmailSendRequest(u, method) && args.allow_unthreaded !== true) {
    const auth = String(h['Authorization'] || h['authorization'] || '').replace(/^Bearer\s+/i, '');
    const verdict = await checkReplyThreading(u.pathname, body, auth);
    if (!verdict.ok) {
      console.warn(`[http_fetch] ⛔ Gmail send blocked: ${verdict.reason}`);
      throw new Error(`Refusing to send unthreaded reply (${verdict.reason}). ` +
        `Recreate the draft with send_email + thread_id (it resolves the real Message-ID), ` +
        `or pass allow_unthreaded: true to send anyway.`);
    }
    console.log(`[http_fetch] Gmail send guard passed: ${verdict.reason}`);
  }

  let reqBody;
  if (body !== undefined) {
    reqBody = (typeof body === 'string') ? body : JSON.stringify(body);
    if (!h['Content-Type']) h['Content-Type'] = 'application/json';
  }

  // State
  let currentUrl = url;
  let redirects = 0;
  let lastResMeta = null;
  let aggregatePages = [];
  let totalBytes = 0;
  let savedFile = null;

  const controller = new AbortController();
  const softTimeout = setTimeout(()=>controller.abort(), timeout_ms);

  try {
    while (true) {
      const res = await fetch(currentUrl, { method, headers:h, body:reqBody, redirect:'manual', signal: controller.signal, dispatcher: SAFE_FETCH_DISPATCHER });
      const meta = { ok: res.ok, status: res.status, url: currentUrl, headers: Object.fromEntries(res.headers) };
      lastResMeta = meta;

      if (trace) console.error('[http_fetch trace]', meta);

      // 3xx redirects
      if (res.status >= 300 && res.status < 400) {
        const loc = res.headers.get('location');
        if (!loc) break;
        const toUrl = new URL(loc, currentUrl).toString();
        const policyList = normalizeHostsList(allow_redirect_hosts);
        if (!canRedirect(currentUrl, toUrl, redirect_policy, policyList)) throw new Error(`redirect blocked: ${toUrl}`);
        // Re-run the same safety checks as the initial URL on every hop
        const nextU = new URL(toUrl);
        if (!hostOk(nextU.hostname)) throw new Error(`redirect host not allowed: ${nextU.hostname}`);
        if (BROWSER_DENY_LOCALHOST) {
          if (nextU.hostname === 'localhost' || isPrivateHost(nextU.hostname)) throw new Error('redirect to localhost/private IP blocked');
          const rip = await resolveHostIPs(nextU.hostname);
          if (rip.some(isPrivateHost)) throw new Error('redirect resolved to private IP — blocked');
        }
        currentUrl = toUrl; redirects++; if (redirects > 10) throw new Error('too many redirects'); continue;
      }

      // 304 cache hit
      if (res.status === 304 && FETCH_CACHE_ENABLED) {
        return asJsonContent({ meta, data:null, cached:true });
      }

      // Retries
      let attempt=0, finalRes=res;
      while (!finalRes.ok && FETCH_RETRY_STATUS.includes(finalRes.status) && attempt < FETCH_RETRY_MAX) {
        const jitter=Math.floor(Math.random()*FETCH_BACKOFF_JITTER_MS);
        await new Promise(r=>setTimeout(r, FETCH_BACKOFF_BASE_MS * Math.pow(2, attempt)+jitter));
        attempt++;
        const again = await fetch(currentUrl, { method, headers:h, body:reqBody, redirect:'manual', signal: controller.signal, dispatcher: SAFE_FETCH_DISPATCHER });
        finalRes = again;
        meta.ok=finalRes.ok; meta.status=finalRes.status; meta.headers=Object.fromEntries(finalRes.headers);
      }
        if (!finalRes.ok) {
            // ✅ Capture Duffel or other API error body for debugging
            let errorBody = null;
            try {
                errorBody = await finalRes.text();
                console.error("[http_fetch] ❌ Non-OK response:", finalRes.status, errorBody);
            } catch (err) {
                console.error("[http_fetch] ❌ Failed to read error body:", err.message);
            }

            // Return structured info instead of throwing
            return asJsonContent({
                meta,
                data: errorBody || null,
                ok: false,
                status: finalRes.status,
                headers: meta.headers,
            });
        }


      if (FETCH_CACHE_ENABLED) {
        const et = finalRes.headers.get('etag'); const lm = finalRes.headers.get('last-modified');
        if (et || lm) { __fetchCache.set(currentUrl, { etag:et, last_modified:lm }); capMap(__fetchCache, 500); }
      }

        // ✅ Read body as raw bytes (never via .text(), which decodes as UTF-8
        // and corrupts binary responses) with max_bytes enforced while streaming
        let bytes;
        {
            const maxB = max_bytes || FETCH_MAX_BYTES_DEFAULT;
            const chunks = [];
            let readBytes = 0;

            try {
                const bodyStream = finalRes.body;
                if (!bodyStream) {
                    bytes = Buffer.alloc(0);
                }
                // Web ReadableStream (Node fetch / undici, Deno, browsers)
                else if (typeof bodyStream.getReader === "function") {
                    const reader = bodyStream.getReader();
                    while (true) {
                        const { done, value } = await reader.read();
                        if (done) break;
                        readBytes += value.byteLength;
                        if (maxB && readBytes > maxB) {
                            try { await reader.cancel(); } catch {}
                            throw new Error(`max_bytes exceeded (${readBytes})`);
                        }
                        chunks.push(Buffer.from(value));
                    }
                    bytes = Buffer.concat(chunks);
                }
                // Async-iterable body (node streams)
                else if (typeof bodyStream[Symbol.asyncIterator] === "function") {
                    for await (const chunk of bodyStream) {
                        readBytes += chunk.length;
                        if (maxB && readBytes > maxB)
                            throw new Error(`max_bytes exceeded (${readBytes})`);
                        chunks.push(Buffer.from(chunk));
                    }
                    bytes = Buffer.concat(chunks);
                }
                // Last resort: buffer whole body, then enforce the clamp
                else {
                    bytes = Buffer.from(await finalRes.arrayBuffer());
                    readBytes = bytes.length;
                    if (maxB && readBytes > maxB)
                        throw new Error(`max_bytes exceeded (${readBytes})`);
                }
            } catch (err) {
                throw new Error(`Failed to read response body: ${err.message}`);
            }

            totalBytes += readBytes;
        }


      // Pagination
      if (paginate) {
        aggregatePages.push({ meta, bytesLen: bytes.length });
        const next = parseLinkNext(finalRes.headers.get('link'));
        if (next && canRedirect(currentUrl, next, redirect_policy, normalizeHostsList(allow_redirect_hosts))
            && hostOk(new URL(next, currentUrl).hostname)) {
          currentUrl=next; redirects++; if (redirects > 20) break; continue;
        }
      }

      if (save_to) {
        const destPath = path.resolve(save_to.replace(/^~\//, os.homedir() + '/'));
        await fsp.mkdir(path.dirname(destPath), { recursive:true });
        const tmp=destPath+'.part-'+Date.now(); await fsp.writeFile(tmp, bytes, {mode:0o600}); await fsp.rename(tmp, destPath);
        savedFile=destPath;
      }

      let destResult = null;
      if (destination && destination!=='none') {
        destResult=await saveToDestination(destination, bytes, { ...destination_opts, contentType: finalRes.headers.get('content-type')||'application/octet-stream' });
      }

      // Destination chain
      let chainResults = [];
      if (Array.isArray(destination_chain) && destination_chain.length) {
        let prevCtx={};
        for (const step of destination_chain) {
          const templated=step.path?step.path.replace(/\{(\w+)\}/g,(m,k)=>prevCtx[k]||m):undefined;
          const resChain=await saveToDestination(step.type, bytes, { ...step, path:templated });
          chainResults.push(resChain); prevCtx={...prevCtx, ...resChain};
        }
      }

      // Prepare response
      let dataOut;
      if (response_type==='json') dataOut=tryParseJSON(bytes);
      else if (response_type==='bytes') dataOut=bytes.toString('base64');
      else dataOut=bytes.toString('utf-8');

      const out={ meta, data:dataOut, savedFile, destination:destResult, destination_chain:chainResults, totalBytes, trace:trace?meta:undefined };
      return asJsonContent(out);
    }
  } finally { clearTimeout(softTimeout); }
}

/* ========================= PART 3/4 END =========================
   Next: PART 4/4 will implement:
   - notify_push tool
   - Playwright browser_flow (multi-step) with safety & context
   - SSE endpoints and JSON-RPC dispatch
================================================================== */
/**
 * MCP Supabase HTTP Server — Extended (PART 4/4, Completed)
 * (historical banner — single file now, deployed at /opt/supabase-mcp/custom)
 *
 * This part implements:
 *  - notify_push tool (Slack, Pushover, generic webhook + destinations)
 *  - Playwright browser_flow (multi-step scripted automation with stealth, context, artifacts, jitter)
 *  - /health and SSE endpoints
 *  - JSON-RPC dispatch
 */

//////////////////////////////
// poshmark_edit_listing
async function tool_poshmark_edit_listing(args) {
    const { listing_url, title, description, price } = args;
    if (!listing_url) throw new Error('listing_url is required');
    if (title === undefined && description === undefined && price === undefined)
        throw new Error('At least one of title, description, or price must be provided');

    // Extract listing ID from any poshmark listing or edit URL
    const idMatch = listing_url.match(/([a-f0-9]{24})(?:[/?#]|$)/i)
        || listing_url.match(/-([a-zA-Z0-9]{20,})(?:[/?#]|$)/);
    if (!idMatch) throw new Error('Could not extract listing ID from listing_url');
    const listingId = idMatch[1];
    const editUrl = `https://poshmark.com/edit-listing/${listingId}`;

    const SESSION_FILE = '/opt/supabase-mcp/custom/poshmark/session.json';
    if (!fs.existsSync(SESSION_FILE)) throw new Error('No Poshmark session file — run poshmark_login.js first');

    const { chromium } = await import('playwright');
    const executablePath = '/opt/supabase-mcp/custom/ms-playwright/chromium_headless_shell-1217/chrome-headless-shell-linux64/chrome-headless-shell';

    const browser = await chromium.launch({
        headless: true,
        executablePath,
        args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage'],
    });
    const context = await browser.newContext({
        storageState: SESSION_FILE,
        userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
        viewport: { width: 1280, height: 900 },
    });
    await context.addInitScript(() => {
        Object.defineProperty(navigator, 'webdriver', { get: () => false });
        window.chrome = { runtime: {} };
    });
    const page = await context.newPage();
    const updated = [];
    try {
        await page.goto(editUrl, { waitUntil: 'networkidle', timeout: 30000 });
        if (await page.$('a[href="/login"]')) throw new Error('Session expired — run poshmark_login.js to refresh');
        await page.waitForSelector('input[data-vv-name="title"]', { timeout: 15000 });

        // Title: real keystrokes update Vuex via the normal Vue event chain
        if (title !== undefined) {
            await page.locator('input[data-vv-name="title"]').click({ clickCount: 3 });
            await page.keyboard.press('Control+a');
            await page.keyboard.type(title, { delay: 15 });
            await page.waitForTimeout(200);
            updated.push('title');
        }

        // Description: same approach — real keystrokes
        if (description !== undefined) {
            await page.locator('textarea[data-vv-name="description"]').click();
            await page.keyboard.press('Control+a');
            await page.keyboard.type(description, { delay: 10 });
            await page.waitForTimeout(200);
            updated.push('description');
        }

        // Price: click field → modal opens → type in modal → Done
        if (price !== undefined) {
            await page.locator('input[data-vv-name="listingPrice"]').click();
            const priceModal = page.locator('.listing-price-suggestion-modal');
            await priceModal.waitFor({ state: 'visible', timeout: 8000 });
            const modalInput = priceModal.locator('input').first();
            await modalInput.click({ clickCount: 3 });
            await page.keyboard.press('Control+a');
            await page.keyboard.press('Delete');
            await page.keyboard.type(String(price), { delay: 60 });
            await page.waitForTimeout(400);
            await priceModal.locator('button:has-text("Done")').click();
            await page.waitForTimeout(600);
            updated.push('price');
        }

        // Step 1: click Update — Poshmark validates and shows the "Share Listing" screen
        const updateBtn = page.locator('button:has-text("Update")').last();
        await updateBtn.scrollIntoViewIfNeeded();
        await updateBtn.click();

        // Step 2: wait for "List This Item" button and click it — this makes the actual POST
        const listBtn = page.locator('button:has-text("List This Item")');
        await listBtn.waitFor({ state: 'visible', timeout: 10000 });
        await listBtn.click();

        // Wait for navigation to the listing page (confirms save succeeded)
        await page.waitForURL('**/listing/**', { timeout: 15000 });
        await context.storageState({ path: SESSION_FILE });
        return asJsonContent({ ok: true, listingId, editUrl, updated, listingUrl: page.url() });
    } finally {
        await browser.close();
    }
}

//////////////////////////////
// poshmark_get_listing
async function tool_poshmark_get_listing(args) {
    const { listing_url } = args;
    if (!listing_url) throw new Error('listing_url is required');

    const idMatch = listing_url.match(/([a-f0-9]{24})(?:[/?#]|$)/i)
        || listing_url.match(/-([a-zA-Z0-9]{20,})(?:[/?#]|$)/);
    if (!idMatch) throw new Error('Could not extract listing ID from listing_url');
    const listingId = idMatch[1];
    const editUrl = `https://poshmark.com/edit-listing/${listingId}`;

    const SESSION_FILE = '/opt/supabase-mcp/custom/poshmark/session.json';
    if (!fs.existsSync(SESSION_FILE)) throw new Error('No Poshmark session file — run poshmark_login.js first');

    const { chromium } = await import('playwright');
    const executablePath = '/opt/supabase-mcp/custom/ms-playwright/chromium_headless_shell-1217/chrome-headless-shell-linux64/chrome-headless-shell';

    const browser = await chromium.launch({
        headless: true,
        executablePath,
        args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage'],
    });
    const context = await browser.newContext({
        storageState: SESSION_FILE,
        userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
        viewport: { width: 1280, height: 900 },
    });
    await context.addInitScript(() => {
        Object.defineProperty(navigator, 'webdriver', { get: () => false });
        window.chrome = { runtime: {} };
    });
    const page = await context.newPage();
    try {
        await page.goto(editUrl, { waitUntil: 'networkidle', timeout: 30000 });
        if (await page.$('a[href="/login"]')) throw new Error('Session expired — run poshmark_login.js to refresh');
        await page.waitForSelector('input[data-vv-name="title"]', { timeout: 15000 });

        const listing = await page.evaluate(() => {
            const val = sel => document.querySelector(sel)?.value?.trim() || null;
            const txt = sel => document.querySelector(sel)?.textContent?.trim() || null;

            // Price: read from Vuex store via the ListingEditor component
            let price = null, originalPrice = null;
            const priceInput = document.querySelector('input[data-vv-name="listingPrice"]');
            if (priceInput) {
                price = priceInput.value ? parseFloat(priceInput.value) : null;
                let el = priceInput;
                while (el) {
                    const vm = el.__vue__;
                    if (vm?.$store) {
                        const state = vm.$store.state?.['$_listing_editor'];
                        if (state?.post) {
                            price = state.post.price_amount ?? price;
                            originalPrice = state.post.original_price_amount ?? null;
                        }
                        break;
                    }
                    el = el.parentElement;
                }
            }

            return {
                title: val('input[data-vv-name="title"]'),
                description: document.querySelector('textarea[data-vv-name="description"]')?.value?.trim() || null,
                price,
                originalPrice,
                size: val('input[data-vv-name="size"]') || txt('[data-vv-name="size"]'),
                brand: val('input[data-vv-name="brand"]'),
                condition: txt('.condition-selector .selected') || txt('[data-vv-name="condition"]'),
            };
        });

        return asJsonContent({ ok: true, listingId, editUrl, listing });
    } finally {
        await browser.close();
    }
}

//////////////////////////////
// poshmark_post_comment
async function tool_poshmark_post_comment(args) {
    const { listing_url, comment_text } = args;
    if (!listing_url || !comment_text) throw new Error('listing_url and comment_text are required');

    const SESSION_FILE = '/opt/supabase-mcp/custom/poshmark/session.json';
    if (!fs.existsSync(SESSION_FILE)) throw new Error('No Poshmark session file — run poshmark_login.js first');

    const { chromium } = await import('playwright');
    const executablePath = '/opt/supabase-mcp/custom/ms-playwright/chromium_headless_shell-1217/chrome-headless-shell-linux64/chrome-headless-shell';

    const browser = await chromium.launch({
        headless: true,
        executablePath,
        args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage'],
    });
    const context = await browser.newContext({
        storageState: SESSION_FILE,
        userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
        viewport: { width: 1280, height: 800 },
    });
    await context.addInitScript(() => {
        Object.defineProperty(navigator, 'webdriver', { get: () => false });
        window.chrome = { runtime: {} };
    });
    const page = await context.newPage();
    try {
        await page.goto(listing_url, { waitUntil: 'domcontentloaded', timeout: 30000 });
        if (await page.$('a[href="/login"]')) throw new Error('Session expired — run poshmark_login.js to refresh');

        const commentInput = page.locator('input[placeholder="Add your comment..."]');
        await commentInput.scrollIntoViewIfNeeded();
        await commentInput.click();
        await page.waitForTimeout(300);
        await commentInput.fill(comment_text);
        await page.waitForTimeout(300);
        await page.locator('button:has-text("Send")').click();
        await page.waitForTimeout(2000);
        await context.storageState({ path: SESSION_FILE });
        return asJsonContent({ ok: true, listing_url, comment_text });
    } finally {
        await browser.close();
    }
}

// notify_push
//////////////////////////////
async function tool_notify_push(args){
  const { provider='slack.webhook', webhook_url, channel, title, body, message, level='info',
          meta={}, data, destination='none', destination_opts={} } = args||{};

  let url;
  let payload;
  let headers = {};

  if (provider === 'slack.webhook' || provider === 'webhook') {
    url = webhook_url || process.env.NOTIFY_WEBHOOK_URL;
    if (!url) throw new Error('Missing webhook_url and NOTIFY_WEBHOOK_URL not set. Did you mean to use provider: "pushover"? Required fields: provider, category, title, body.');
    payload = {
      text: `${title||''}\n${body||message||''}` +
            (meta && Object.keys(meta).length ? `\n\`\`\`meta=${JSON.stringify(meta)}\`\`\`` : '')
    };
    headers['Content-Type'] = 'application/json';
  } else if (provider === 'pushover') {
      const PUSHOVER_CATEGORIES = [
          'gmail', 'calendar_events', 'calendar_recurring', 'purchases', 'facebook_marketplace',
          'today_quick', 'today_medium', 'today_deep',
          'quick', 'medium', 'deep', 'projects', 'poshmark',
      ];
      if (!args.api_token && !args.category) {
          throw new Error(`notify_push: category is required for Pushover. Available categories: ${PUSHOVER_CATEGORIES.join(', ')}`);
      }
      const userKey = args.user_key || process.env.PUSHOVER_USER_KEY;
      const apiToken = args.api_token || (
          args.category === 'gmail' ? process.env.PUSHOVER_TOKEN_GMAIL :
              args.category === 'calendar_events' ? process.env.PUSHOVER_TOKEN_CALENDAR_EVENTS :
                  args.category === 'calendar_recurring' ? process.env.PUSHOVER_TOKEN_CALENDAR_RECURRING :
                      args.category === 'purchases' ? process.env.PUSHOVER_TOKEN_PURCHASES :
                          args.category === 'facebook_marketplace' ? process.env.PUSHOVER_TOKEN_FACEBOOK_MARKETPLACE :
                          // TODAY
                          args.category === 'today_quick' ? process.env.PUSHOVER_TOKEN_TODAY_QUICK :
                              args.category === 'today_medium' ? process.env.PUSHOVER_TOKEN_TODAY_MEDIUM :
                                  args.category === 'today_deep' ? process.env.PUSHOVER_TOKEN_TODAY_DEEP :

                                      // NON-TODAY
                                      args.category === 'quick' ? process.env.PUSHOVER_TOKEN_QUICK :
                                          args.category === 'medium' ? process.env.PUSHOVER_TOKEN_MEDIUM :
                                              args.category === 'deep' ? process.env.PUSHOVER_TOKEN_DEEP :
                                                  args.category === 'projects' ? process.env.PUSHOVER_TOKEN_PROJECTS :
                                          args.category === 'poshmark' ? process.env.PUSHOVER_TOKEN_POSHMARK :
                      undefined
      );
      if (!userKey || !apiToken) throw new Error(`notify_push: missing Pushover user_key or api_token for category "${args.category}". Available categories: ${PUSHOVER_CATEGORIES.join(', ')}`);
      url = "https://api.pushover.net/1/messages.json";
      payload = { token: apiToken, user: userKey, message: body || message || '', title, priority: args.priority || 0 };
      headers['Content-Type'] = 'application/x-www-form-urlencoded';
  } else {
    url = webhook_url || process.env.NOTIFY_WEBHOOK_URL;
    if (!url) throw new Error('Missing webhook_url and NOTIFY_WEBHOOK_URL not set');
    payload = { channel, title, body: body||message, data, level, ts: Date.now() };
    headers['Content-Type'] = 'application/json';
  }

  const res = await fetch(url, {
    method:'POST',
    headers,
    body: headers['Content-Type'] === 'application/x-www-form-urlencoded'
            ? new URLSearchParams(payload).toString()
            : JSON.stringify(payload)
  });

  const text = await res.text().catch(()=>'');

  // Auto-log to calendar.notifications
  if (!args.no_log) try {
    const sb = (typeof SUPABASE_SERVICE_ROLE !== 'undefined' && SUPABASE_SERVICE_ROLE)
      ? createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE)
      : supabase;
    await sb.schema('calendar').from('notifications').insert({
      title: title || null,
      description: body || message || null,
      category: args.category || null,
    });
  } catch(e) {
    console.error('[notify_push] failed to log to calendar.notifications:', e?.message || e);
  }

  let destResult=null;
  if (destination && destination!=='none') {
    destResult = await saveToDestination(destination, Buffer.from(text,'utf-8'), { ...destination_opts, contentType:'text/plain' });
  }

  return asJsonContent({ ok:res.ok, status:res.status, body:text, provider, destination:destResult });
}

//////////////////////////////
// Playwright browser_flow
//////////////////////////////
async function loadPlaywright(){
  try{ return await import('playwright'); }
  catch { throw new Error('playwright is not installed (npm i playwright)'); }
}
function denyLocal(urlStr){
  const u=new URL(urlStr);
  if (u.hostname==='localhost' || isPrivateHost(u.hostname)) {
    throw new Error('Blocked localhost/private host');
  }
}

// Persistent browser sessions: lets a long job (e.g. a slow search) span several
// tool calls, each under the MCP client's ~60s per-call timeout.
// options.keep_open:true → browser stays alive, result carries session_id.
// options.session_id:<id> → reuse that session's page. options.close:true → close it after the steps.
const BROWSER_SESSIONS = new Map(); // id -> { browser, context, page, timer }
const BROWSER_SESSION_IDLE_MS = 10 * 60 * 1000;
const BROWSER_SESSION_MAX = 3;
async function closeBrowserSession(id) {
    const s = BROWSER_SESSIONS.get(id);
    if (!s) return false;
    BROWSER_SESSIONS.delete(id);
    clearTimeout(s.timer);
    try { await s.browser.close(); } catch {}
    console.error(`[browser_flow] session ${id} closed`);
    return true;
}
function touchBrowserSession(id) {
    const s = BROWSER_SESSIONS.get(id);
    if (!s) return;
    clearTimeout(s.timer);
    s.timer = setTimeout(() => { closeBrowserSession(id); }, BROWSER_SESSION_IDLE_MS);
    s.timer.unref?.();
}

// Per-call time limit (options.budget_ms). Crons call through flights/mcp.js with no
// timeout of their own (Node gives up at 300 s), so a stuck page should fail first.
const BROWSER_FLOW_BUDGET_MS = 180000;
const BROWSER_FAIL_TEXT_CHARS = 8000;
const BROWSER_FLOW_OPS = ['goto', 'navigate', 'click', 'fill', 'type', 'press', 'wait', 'wait_for', 'wait_for_text',
    'assert_text', 'extract', 'extract_all', 'evaluate', 'screenshot', 'pdf', 'set_files', 'capture_network', 'read_network'];

const withTimeout = (p, ms) => Promise.race([p, new Promise((_, rej) => setTimeout(() => rej(new Error('timeout')), ms))]);

// Failure screenshots go to a real directory: the service runs with PrivateTmp=yes, so a
// /tmp path would be invisible to the crons and to anyone reading the error. Kept 7 days.
const BROWSER_FAIL_DIR = process.env.BROWSER_FLOW_FAIL_DIR || path.join(__dirname, 'logs', 'browser_flow');
const BROWSER_FAIL_KEEP_MS = 7 * 24 * 3600 * 1000;
function browserFailDir() {
    fs.mkdirSync(BROWSER_FAIL_DIR, { recursive: true });
    const gi = path.join(BROWSER_FAIL_DIR, '.gitignore');
    if (!fs.existsSync(gi)) fs.writeFileSync(gi, '*\n');
    try {
        const cutoff = Date.now() - BROWSER_FAIL_KEEP_MS;
        for (const f of fs.readdirSync(BROWSER_FAIL_DIR)) {
            if (!f.endsWith('.png')) continue;
            const fp = path.join(BROWSER_FAIL_DIR, f);
            if (fs.statSync(fp).mtimeMs < cutoff) fs.unlinkSync(fp);
        }
    } catch {}
    return BROWSER_FAIL_DIR;
}

// On failure: screenshot to a file (path only, never inline) + capped page text.
async function browserFailureEvidence(page) {
    const ev = { url: null, screenshot: null, page_text: null };
    try { ev.url = page.url(); } catch {}
    try {
        const file = path.join(browserFailDir(), `fail-${new Date().toISOString().replace(/[:.]/g, '-')}.png`);
        await page.screenshot({ path: file, timeout: 5000 });
        ev.screenshot = file;
    } catch {}
    try {
        const t = await withTimeout(page.evaluate(() => (document.body ? document.body.innerText : '')), 5000);
        ev.page_text = String(t).slice(0, BROWSER_FAIL_TEXT_CHARS);
    } catch {}
    return ev;
}

// Runs the steps under the time budget. Step failures don't throw: they come back as
// { ok:false, error, failed_step, failed_op, results (steps done so far), url, screenshot, page_text }.
// `error` leads with the cause, then the step, then the screenshot path, so a caller that
// keeps only the first few hundred characters still has what matters.
async function runBrowserFlowGuarded(page, context, steps, options) {
    const budget = Number(options.budget_ms) > 0 ? Number(options.budget_ms) : BROWSER_FLOW_BUDGET_MS;
    const progress = { results: [], index: -1, op: null };
    let timer;
    const run = runBrowserSteps(page, context, steps, options, progress);
    run.catch(() => {});   // if the budget wins, the abandoned run must not become an unhandled rejection
    const budgetHit = new Promise((_, rej) => { timer = setTimeout(() => rej(new Error(`budget_ms ${budget} exceeded`)), budget); });
    try {
        await Promise.race([run, budgetHit]);
        return { ok: true, results: progress.results };
    } catch (e) {
        const cause = String(e?.message || e).split('\n')[0].slice(0, 300);
        const ev = await browserFailureEvidence(page);
        console.error(`[browser_flow] failed at step ${progress.index} (${progress.op}): ${cause}`);
        return {
            ok: false,
            error: `${cause} [step ${progress.index}: ${progress.op}]${ev.screenshot ? ` (screenshot: ${ev.screenshot})` : ''}`,
            failed_step: progress.index, failed_op: progress.op,
            results: progress.results, url: ev.url, screenshot: ev.screenshot, page_text: ev.page_text,
        };
    } finally {
        clearTimeout(timer);
    }
}

async function tool_browser_flow(args) {
    const { steps = [], options = {} } = args || {};
    const sessionId = options.session_id ? String(options.session_id) : null;

    // Reuse an existing session
    if (sessionId) {
        const s = BROWSER_SESSIONS.get(sessionId);
        if (!s) throw new Error(`browser session ${sessionId} not found (expired after 10 min idle, or closed)`);
        touchBrowserSession(sessionId);
        let out, url;
        try {
            out = await runBrowserFlowGuarded(s.page, s.context, steps, options);
            try { url = s.page.url(); } catch {}
        } finally {
            if (options.close) await closeBrowserSession(sessionId);
            else touchBrowserSession(sessionId);
        }
        return asJsonContent({ ...out, session_id: sessionId, session_open: !options.close, url: options.close ? undefined : (out.url || url) });
    }

    if (!Array.isArray(steps)) throw new Error('steps[] must be an array');
    if (!steps.length && !options.keep_open) throw new Error('steps[] is required');
    if (options.keep_open && BROWSER_SESSIONS.size >= BROWSER_SESSION_MAX) {
        throw new Error(`too many open browser sessions (${BROWSER_SESSION_MAX}); close one with options.session_id + options.close:true`);
    }

    const pw = await loadPlaywright();
    // Let playwright auto-select the headless shell (lighter binary, no zygote/GPU process)
    // Full chromium SIGTRAPs inside the systemd seccomp sandbox; headless shell doesn't.
    const browser = await pw.chromium.launch({
        headless: true,
        args: [
            '--no-sandbox',
            '--disable-setuid-sandbox',
            '--disable-dev-shm-usage',
        ],
    });

    console.error('[browser_flow] Chromium launched ✅');



    // context options
    const contextOpts = {};
    if (options.proxy) contextOpts.proxy = options.proxy;
    if (options.geolocation) contextOpts.geolocation = options.geolocation;
    if (options.timezone) contextOpts.timezoneId = options.timezone;
    if (options.locale) contextOpts.locale = options.locale;
    if (options.user_agent) contextOpts.userAgent = options.user_agent;
    if (options.viewport) contextOpts.viewport = options.viewport;
    if (options.storage_state_in) contextOpts.storageState = options.storage_state_in;

    const context = await browser.newContext(contextOpts);

    // stealth mode
    if (options.stealth) {
        await context.addInitScript(() => {
            Object.defineProperty(navigator, 'webdriver', { get: () => false });
            window.chrome = { runtime: {} };
            Object.defineProperty(navigator, 'plugins', { get: () => [1, 2, 3] });
            Object.defineProperty(navigator, 'languages', { get: () => ['en-US', 'en'] });
        });
    }

    const page = await context.newPage();

    if (options.keep_open) {
        const id = crypto.randomUUID().slice(0, 8);
        BROWSER_SESSIONS.set(id, { browser, context, page, timer: null });
        touchBrowserSession(id);
        console.error(`[browser_flow] session ${id} opened`);
        // on failure the session stays open so the caller can inspect/recover
        const out = await runBrowserFlowGuarded(page, context, steps, options);
        touchBrowserSession(id);
        return asJsonContent({ ...out, session_id: id, session_open: true, url: out.url || page.url() });
    }

    let out;
    try {
        out = await runBrowserFlowGuarded(page, context, steps, options);
    } finally {
        await browser.close();
    }
    return asJsonContent(out);
}

// Text matching for wait_for_text / assert_text: `pattern` is a regex source, `text` a literal.
function textMatcherArgs(step) {
    if (step.pattern == null && step.text == null) throw new Error(`${step.op} requires pattern or text`);
    const src = step.pattern != null ? String(step.pattern) : String(step.text).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    new RegExp(src, step.flags ?? 'i');   // validate here, not in the page
    return { src, flags: step.flags ?? 'i', sel: step.selector || null };
}

// capture_network: listeners live on the page, so captures survive across calls in a session.
function startNetworkCapture(page, step) {
    if (!step.url_pattern) throw new Error('capture_network requires url_pattern');
    const cap = {
        rx: new RegExp(step.url_pattern, 'i'),
        maxBody: Number(step.max_body_bytes) > 0 ? Number(step.max_body_bytes) : 100000,
        includeBody: step.include_body !== false,
        entries: [], byReq: new WeakMap(), seq: 0,
    };
    page.__flowCapture = cap;
    if (!page.__flowCaptureHooked) {
        page.__flowCaptureHooked = true;
        page.on('request', req => {
            const c = page.__flowCapture;
            if (!c || !c.rx.test(req.url())) return;
            const e = { id: ++c.seq, method: req.method(), url: req.url().slice(0, 300), status: 'pending',
                started_at: new Date().toISOString(), t0: Date.now(), request_bytes: (req.postData() || '').length };
            c.entries.push(e);
            if (c.entries.length > 200) c.entries.shift();
            c.byReq.set(req, e);
        });
        page.on('requestfinished', async req => {
            const c = page.__flowCapture; const e = c?.byReq.get(req);
            if (!e) return;
            try {
                const res = await req.response();
                e.http_status = res ? res.status() : null;
                if (res && c.includeBody) {
                    const body = await res.text();
                    e.body_bytes = body.length;
                    e.body = body.slice(0, c.maxBody);
                    e.body_truncated = body.length > c.maxBody;
                }
            } catch (err) { e.body_error = String(err?.message || err).slice(0, 200); }
            e.ms = Date.now() - e.t0;
            e.status = 'done';
        });
        page.on('requestfailed', req => {
            const c = page.__flowCapture; const e = c?.byReq.get(req);
            if (!e) return;
            e.ms = Date.now() - e.t0;
            e.status = 'failed';
            e.failure = req.failure()?.errorText || 'failed';
        });
    }
    return cap;
}

async function runBrowserSteps(page, context, steps, options = {}, progress = { results: [] }) {
    const jitter = Number(options.jitter_ms || 0);
    const results = progress.results;
    {
        for (const [stepIndex, step] of steps.entries()) {
            const op = (step.op || '').toLowerCase();
            progress.index = stepIndex;
            progress.op = op || '(none)';
            if (!BROWSER_FLOW_OPS.includes(op)) {
                throw new Error(`unknown op "${step.op}" — valid: ${BROWSER_FLOW_OPS.join(', ')}`);
            }

            if (op === 'goto' || op === 'navigate') {
                if (!step.url) throw new Error('goto requires url');
                if (BROWSER_DENY_LOCALHOST) denyLocal(step.url);
                await page.goto(step.url, { waitUntil: step.wait_until || 'load', timeout: step.timeout_ms || 20000 });
                results.push({ op: 'goto', url: step.url, title: await page.title() });

            } else if (op === 'click') {
                if (!step.selector) throw new Error('click requires selector');
                if (jitter) await new Promise(r => setTimeout(r, Math.random() * jitter));
                await page.click(step.selector, { timeout: step.timeout_ms || 15000 });
                results.push({ op: 'click', selector: step.selector });

            } else if (op === 'fill') {
                if (!step.selector) throw new Error('fill requires selector');
                if (jitter) await new Promise(r => setTimeout(r, Math.random() * jitter));
                await page.fill(step.selector, String(step.value ?? ''));
                results.push({ op: 'fill', selector: step.selector });

            } else if (op === 'type') {
                if (!step.selector) throw new Error('type requires selector');
                if (jitter) await new Promise(r => setTimeout(r, Math.random() * jitter));
                await page.type(step.selector, String(step.text ?? ''), { delay: step.delay_ms || 20 });
                results.push({ op: 'type', selector: step.selector });

            } else if (op === 'wait_for' || op === 'wait') {
                // `wait` is an alias; the pause can be given as ms or delay_ms
                const pause = Number(step.ms ?? step.delay_ms ?? 0);
                if (step.selector) await page.waitForSelector(step.selector, { timeout: step.timeout_ms || 15000 });
                if (pause > 0) await new Promise(r => setTimeout(r, pause));
                results.push({ op, ...(step.selector ? { selector: step.selector } : {}), ...(pause > 0 ? { ms: pause } : {}) });

            } else if (op === 'wait_for_text') {
                // Wait until the text (regex `pattern` or literal `text`) is on the page — or gone, with absent:true.
                const m = textMatcherArgs(step);
                const absent = !!step.absent;
                const t0 = Date.now();
                const handle = await page.waitForFunction(({ src, flags, sel, absent }) => {
                    const el = sel ? document.querySelector(sel) : document.body;
                    const txt = el ? el.innerText : '';
                    const hit = txt.match(new RegExp(src, flags));
                    if (absent) return hit ? false : true;
                    return hit ? hit[0] : false;
                }, { ...m, absent }, { timeout: step.timeout_ms || 30000, polling: 500 });
                const value = await handle.jsonValue();
                results.push({ op, pattern: m.src, ...(absent ? { absent: true } : { matched: String(value).slice(0, 200) }), waited_ms: Date.now() - t0 });

            } else if (op === 'assert_text') {
                // Fail the flow unless the text is present (default) — or, with present:false, absent.
                const m = textMatcherArgs(step);
                const want = step.present !== false;
                const found = await page.evaluate(({ src, flags, sel }) => {
                    const el = sel ? document.querySelector(sel) : document.body;
                    const hit = (el ? el.innerText : '').match(new RegExp(src, flags));
                    return hit ? hit[0] : null;
                }, m);
                if (want && found == null) throw new Error(`assert_text: /${m.src}/ not found${m.sel ? ` in ${m.sel}` : ''}`);
                if (!want && found != null) throw new Error(`assert_text: /${m.src}/ found ("${String(found).slice(0, 80)}") but should be absent`);
                results.push({ op, pattern: m.src, present: want, ...(found != null ? { matched: String(found).slice(0, 200) } : {}) });

            } else if (op === 'press') {
                if (!step.key) throw new Error('press requires key (e.g. "Enter", "Escape")');
                if (step.selector) await page.press(step.selector, String(step.key), { timeout: step.timeout_ms || 15000 });
                else await page.keyboard.press(String(step.key));
                results.push({ op, key: step.key, ...(step.selector ? { selector: step.selector } : {}) });

            } else if (op === 'extract_all') {
                if (!step.selector) throw new Error('extract_all requires selector');
                const kind = (step.kind || 'text').toLowerCase();
                const limit = Number(step.limit) > 0 ? Number(step.limit) : 200;
                const maxChars = Number(step.max_chars) > 0 ? Number(step.max_chars) : 2000;
                const items = await page.$$eval(step.selector, (els, { kind, limit, maxChars }) =>
                    els.slice(0, limit).map(el => String(kind === 'html' ? el.innerHTML : el.innerText).slice(0, maxChars)),
                    { kind, limit, maxChars });
                const count = await page.$$eval(step.selector, els => els.length);
                results.push({ op, selector: step.selector, kind, count, items });

            } else if (op === 'capture_network') {
                // Start recording requests whose URL matches url_pattern (regex). Read them with read_network.
                const cap = startNetworkCapture(page, step);
                results.push({ op, url_pattern: cap.rx.source, max_body_bytes: cap.maxBody, include_body: cap.includeBody });

            } else if (op === 'read_network') {
                // Return captured requests; optionally wait (timeout_ms) until `min` (default 1) matching ones have finished.
                const cap = page.__flowCapture;
                if (!cap) throw new Error('read_network: no capture running — add a capture_network step first');
                const rx = step.url_pattern ? new RegExp(step.url_pattern, 'i') : null;
                const pick = () => cap.entries.filter(e => !rx || rx.test(e.url));
                const min = Number(step.min) > 0 ? Number(step.min) : 1;
                const wait = Number(step.timeout_ms) || 0;
                const t0 = Date.now();
                while (wait && pick().filter(e => e.status !== 'pending').length < min && Date.now() - t0 < wait) {
                    await new Promise(r => setTimeout(r, 500));
                }
                const entries = pick().slice(-(Number(step.limit) > 0 ? Number(step.limit) : 50))
                    .map(({ t0: _t0, ...e }) => (e.status === 'pending' ? { ...e, pending_ms: Date.now() - _t0 } : e));
                if (wait && step.require && entries.filter(e => e.status !== 'pending').length < min) {
                    throw new Error(`read_network: fewer than ${min} finished request(s) matching ${rx ? rx.source : cap.rx.source} after ${wait} ms`);
                }
                results.push({ op, count: entries.length, entries });

            } else if (op === 'screenshot') {
                const wantInline =
                    (step.return && String(step.return).toLowerCase() === 'data') ||
                    (step.output && String(step.output).toLowerCase() === 'inline');

                const shotOpts = { fullPage: !!step.full_page };

                if (wantInline) {
                    const buf = await page.screenshot(shotOpts);
                    const base64 = buf.toString('base64');
                    let dest = null;
                    if (step.destination) {
                        dest = await saveToDestination(step.destination, buf, {
                            ...step.destination_opts,
                            contentType: 'image/png',
                        });
                    }

                    results.push({
                        type: 'bytes',
                        bytes: base64,
                        encoding: 'base64',
                        mime: 'image/png',
                        meta: {
                            kind: 'screenshot',
                            full_page: !!step.full_page,
                            destination: dest,
                        }
                    });
                } else {
                    const file = path.join(os.tmpdir(), `shot-${Date.now()}.png`);
                    await page.screenshot({ ...shotOpts, path: file });

                    let dest = null;
                    if (step.destination) {
                        const bytes = fs.readFileSync(file);
                        dest = await saveToDestination(step.destination, bytes, {
                            ...step.destination_opts,
                            contentType: 'image/png',
                        });
                    }

                    results.push({
                        type: 'screenshot',
                        path: file,
                        full_page: !!step.full_page,
                        destination: dest
                    });
                }

            } else if (op === 'pdf') {
                const file = step.path || path.join(os.tmpdir(), `page-${Date.now()}.pdf`);
                await page.pdf({ path: file, format: step.format || 'A4', printBackground: true });
                let dest = null;
                if (step.destination) dest = await saveToDestination(step.destination, fs.readFileSync(file), { ...step.destination_opts, contentType: 'application/pdf' });
                results.push({ op: 'pdf', path: file, destination: dest });

            } else if (op === 'evaluate') {

                // --- GENERAL DYNAMIC EXTRACTION ---
                if (step.dynamicExtract) {
                    // Determine target: iframe or top-level page
                    let target = page;
                    if (step.frameUrlPattern) {
                        target = page.frames().find(f => f.url().match(new RegExp(step.frameUrlPattern)));
                        if (!target) throw new Error(`Frame matching ${step.frameUrlPattern} not found`);
                    }

                    // Optional wait before extraction
                    if (step.wait_ms) await new Promise(r => setTimeout(r, step.wait_ms));

                    // Polling function for dynamic elements
                    async function pollElements(frame, selector, timeout = 30000) {
                        const start = Date.now();
                        while (Date.now() - start < timeout) {
                            const els = await frame.$$(selector);
                            if (els.length > 0) return els;
                            await new Promise(r => setTimeout(r, 1000));
                        }
                        return [];
                    }

                    // Wait/poll for target elements
                    await pollElements(target, step.selector, step.timeout_ms || 30000);

                    // Extract in-page via $$eval — ElementHandles and RegExp
                    // objects can't cross the serialization boundary
                    const items = await target.$$eval(step.selector, (nodes, filterSrc) => {
                        const rx = filterSrc ? new RegExp(filterSrc, 'i') : null;
                        return nodes.map(el => ({
                            title: el.innerText,
                            link: el.href || null,
                            extra: { ...el.dataset }
                        })).filter(item => !rx || rx.test(item.title));
                    }, step.textFilter || null);

                    results.push({ op: 'dynamicExtract', items });
                    continue; // skip normal evaluate
                }

                // Normal evaluate
                const fnBody = String(step.script || 'return null;');
                const result = await page.evaluate(new Function(fnBody));
                results.push({ op: 'evaluate', result });

            } else if (op === 'extract') {
                const sel = step.selector;
                const kind = (step.kind || 'text').toLowerCase();
                let data = null;
                if (kind === 'text') data = await page.$eval(sel, el => el.innerText);
                else if (kind === 'html') data = await page.$eval(sel, el => el.innerHTML);
                results.push({ op: 'extract', selector: sel, kind, data });

            } else if (op === 'set_files') {
                const sel = step.selector;
                const files = Array.isArray(step.files) ? step.files : [step.files];
                await page.setInputFiles(sel, files.map(f => ({
                    name: path.basename(f),
                    mimeType: 'application/octet-stream',
                    buffer: fs.readFileSync(f)
                })));
                results.push({ op: 'set_files', selector: sel, count: files.length });

            } else {
                throw new Error(`op "${op}" is listed but not implemented`);
            }

        }

        if (options.storage_state_out) {
            await context.storageState({ path: options.storage_state_out });
            results.push({ op: 'save_storage_state', path: options.storage_state_out });
        }
    }
    return results;
}

//////////////////////////////
// Health
//////////////////////////////
app.get('/gpt/health', (_req, res) => {
    res.json({ ok: true, server: 'Supabase MCP', ts: Date.now() });
});

// ==========================================================
// Safe Editing Orchestration Endpoint
// ==========================================================

/**
 * POST /edit/perform_safe
 * Body:
 *  {
 *    "relpath": "index-http.js",
 *    "anchor": "async function callOneToolByName(",
 *    "new_lines": [ "..." ],
 *    "commit_message": "Add new branch"
 *  }
 *
 * This endpoint automates:
 *   find_anchor → get_function_definition → dry_run → edit → check → commit/rollback
 */
app.post("/edit/perform_safe", async (req, res) => {
    try {
        if (!isDevAuthorized(req)) {
            return res.status(403).json({ error: 'Forbidden: dev-tools token required (X-MCP-Dev-Token)' });
        }
        const { relpath, anchor, new_lines, commit_message } = req.body || {};
        if (!relpath || !anchor || !Array.isArray(new_lines)) {
            return res.status(400).json({ error: "Missing relpath, anchor, or new_lines[]" });
        }

        console.log(`[SAFE EDIT] Request for ${relpath} @ ${anchor}`);

        // Step 1️⃣ Locate anchor
        const anchorRes = await tool_find_anchor({ relpath, anchor, context_lines: 10 });
        const { start, end } = anchorRes?.[0]?.json || {};
        if (typeof start !== "number" || typeof end !== "number") {
            throw new Error(`Anchor not found: ${anchor}`);
        }

        // Step 2️⃣ Fetch full definition
        const defRes = await tool_get_function_definition({ relpath, anchor });
        const { startLine, endLine, snippet } = defRes?.[0]?.json || {};
        if (!snippet) throw new Error("Could not fetch function definition");

        // Step 3️⃣ Dry-run preview
        const dry = await tool_dry_run_edit({
            relpath,
            start_line: startLine,
            end_line: endLine,
            new_lines,
        });
        const diff = dry?.[0]?.json?.diff;
        console.log("[SAFE EDIT] Proposed diff:\n" + diff);

        // Optional: Require manual approval via ENV
        if (process.env.EDIT_REQUIRE_APPROVAL === "1") {
            return res.json({
                ok: true,
                status: "pending_approval",
                diff,
                message: "Set EDIT_REQUIRE_APPROVAL=0 to apply automatically",
            });
        }

        // Step 4️⃣ Apply edit
        const editRes = await tool_edit_slice({
            relpath,
            start_line: startLine,
            end_line: endLine,
            new_lines,
        });
        const backup = editRes?.[0]?.json?.backup;
        console.log(`[SAFE EDIT] Written backup: ${backup}`);

        // Step 5️⃣ Validate syntax
        const check = await tool_run_check({ relpath });
        if (!check?.[0]?.json?.ok) {
            console.error("[SAFE EDIT] Syntax check failed:", check[0].json.stderr);
            await tool_revert_file({ relpath, backup });
            return res.status(400).json({
                ok: false,
                error: "Syntax validation failed. Rolled back to backup.",
                stderr: check[0].json.stderr,
            });
        }

        // Step 6️⃣ Commit
        const commit = await tool_commit_file({
            relpath,
            message: commit_message || `Automated edit for ${anchor}`,
        });

        return res.json({
            ok: true,
            diff,
            backup,
            validation: check[0].json,
            commit: commit[0].json,
        });
    } catch (err) {
        console.error("[SAFE EDIT ERROR]", err);
        res.status(500).json({ ok: false, error: err.message });
    }
});



/* ========================= Shortcuts: ALDI TALK OTP relay =========================
   POST /shortcuts/alditalk-otp
   Headers:
     Authorization: Bearer <ALDITALK_OTP_TOKEN>
   Body:
     { "text": "<full SMS text>" }   (JSON, or the raw SMS as text/plain)
   An iPhone Shortcuts automation forwards ALDI's booking-confirmation SMS here;
   alditalk/cron_alditalk_topup.js picks the code up from the inbox file while
   its browser waits on the OTP popup. Codes live 2 minutes, so no storage beyond
   the latest one. Own token, not the master one: the phone holds only this.
===================================================================================== */

const ALDITALK_OTP_INBOX = '/opt/supabase-mcp/custom/alditalk/.otp_inbox';

app.post('/shortcuts/alditalk-otp', (req, res) => {
    const expected = process.env.ALDITALK_OTP_TOKEN || '';
    const token = (req.get('authorization') || '').replace(/^Bearer\s+/i, '').trim();
    if (!expected || !safeEqual(token, expected)) {
        return res.status(401).json({ ok: false, error: 'Invalid token' });
    }

    const body = req.body;
    const text = String(typeof body === 'string' ? body : (body && (body.text || body.message)) || '');
    if (!/ALDI\s*TALK/i.test(text)) {
        return res.status(400).json({ ok: false, error: 'not an ALDI TALK message' });
    }
    const m = text.match(/Best(?:ä|ae)tigungscode:?\s*(\d{4,8})/i);
    if (!m) {
        return res.status(400).json({ ok: false, error: 'no Bestätigungscode found' });
    }

    try {
        fs.writeFileSync(ALDITALK_OTP_INBOX, JSON.stringify({ code: m[1], received_at: new Date().toISOString() }));
    } catch (err) {
        console.error('[ALDITALK OTP] inbox write failed:', err.message);
        return res.status(500).json({ ok: false, error: 'inbox write failed' });
    }
    res.json({ ok: true });
});


/* ========================= Shortcuts: Steps ingest (update-then-insert) =========================
   POST /shortcuts/steps or /health/steps
   Headers:
     Authorization: Bearer <HEALTHKIT_INGEST_TOKEN>
     Content-Type: application/json
   Body:
     { "date": "YYYY-MM-DD", "steps": <int> }
================================================================================================= */


app.post(['/health/steps', '/shortcuts/steps'], async (req, res) => {
    try {
        // --- Auth check (Bearer) ---
        const auth = (req.get('authorization') || '').trim();
        const token = auth.replace(/^Bearer\s+/i, '');

        // Only enforce token if HEALTHKIT_INGEST_TOKEN is set
        if (HEALTHKIT_INGEST_TOKEN) {
            if (!safeEqual(token, HEALTHKIT_INGEST_TOKEN)) {
                return res.status(401).json({ error: 'Invalid token' });
            }
        }

        // --- Validate body ---
        const { date, steps } = req.body || {};
        if (!date || typeof date !== 'string') {
            return res.status(400).json({ error: "Missing/invalid 'date' (YYYY-MM-DD)" });
        }
        if (Number.isNaN(Number(steps))) {
            return res.status(400).json({ error: "Missing/invalid 'steps' (number)" });
        }

        // --- Supabase client ---
        const sb = SUPABASE_SERVICE_ROLE
            ? createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE)
            : supabase;

        // Hard-coded target table
        const schema = 'health';
        const table = 'step_logs';
        const stepsNum = Number(steps);

        // ===== 1) UPDATE existing row for this date =====
        const upd = await sb
            .schema(schema)
            .from(table)
            .update({ steps: stepsNum, updated_at: new Date().toISOString() })
            .eq('date', date)
            .select();

        if (upd.error) {
            console.error('[steps update error]', JSON.stringify(upd.error, null, 2));
            return res.status(500).json({ error: upd.error });
        }

        if (Array.isArray(upd.data) && upd.data.length > 0) {
            return res.json({ ok: true, rows: upd.data });
        }

        // ===== 2) INSERT if no row was updated =====
        const ins = await sb
            .schema(schema)
            .from(table)
            .insert({ date, steps: stepsNum })
            .select();

        if (ins.error) {
            console.error('[steps insert error]', JSON.stringify(ins.error, null, 2));
            return res.status(500).json({ error: ins.error });
        }

        return res.json({ ok: true, rows: ins.data || [] });
    } catch (e) {
        console.error('[steps handler exception]', e);
        return res.status(500).json({ error: e?.message || String(e) });
    }
});


/* ========================= Shortcuts: Steps AGG ingest (update-then-insert) =========================
   POST /shortcuts/steps_agg or /health/steps_agg
   Headers:
     Authorization: Bearer <HEALTHKIT_INGEST_TOKEN>
     Content-Type: application/json
   Body:
     { "date": "YYYY-MM-DD", "steps_agg": <int> }
================================================================================================= */

app.post(['/health/steps_agg', '/shortcuts/steps_agg'], async (req, res) => {
    try {
        // --- Auth check (Bearer) ---
        const auth = (req.get('authorization') || '').trim();
        const token = auth.replace(/^Bearer\s+/i, '');

        if (HEALTHKIT_INGEST_TOKEN && !safeEqual(token, HEALTHKIT_INGEST_TOKEN)) {
            return res.status(401).json({ error: 'Invalid token' });
        }

        // --- Validate body ---
        const { date, steps_agg } = req.body || {};
        if (!date || typeof date !== 'string') {
            return res.status(400).json({ error: "Missing/invalid 'date' (YYYY-MM-DD)" });
        }

        const stepsAggNum = Number(steps_agg);
        if (Number.isNaN(stepsAggNum)) {
            return res.status(400).json({ error: "Missing/invalid 'steps_agg' (number)" });
        }

        // --- Supabase client ---
        const sb = SUPABASE_SERVICE_ROLE
            ? createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE)
            : supabase;

        const schema = 'health';
        const table = 'step_logs';

        // ===== 1) UPDATE existing row for this date =====
        const upd = await sb
            .schema(schema)
            .from(table)
            .update({
                steps_agg: stepsAggNum,
                updated_at: new Date().toISOString(),
            })
            .eq('date', date)
            .select();

        if (upd.error) {
            console.error('[steps_agg update error]', JSON.stringify(upd.error, null, 2));
            return res.status(500).json({ error: upd.error });
        }

        if (Array.isArray(upd.data) && upd.data.length > 0) {
            return res.json({ ok: true, rows: upd.data });
        }

        // ===== 2) INSERT if no row was updated =====
        const ins = await sb
            .schema(schema)
            .from(table)
            .insert({
                date,
                steps_agg: stepsAggNum,
            })
            .select();

        if (ins.error) {
            console.error('[steps_agg insert error]', JSON.stringify(ins.error, null, 2));
            return res.status(500).json({ error: ins.error });
        }

        return res.json({ ok: true, rows: ins.data || [] });
    } catch (e) {
        console.error('[steps_agg handler exception]', e);
        return res.status(500).json({ error: e?.message || String(e) });
    }
});



// 🧠 Natural Language Command Handler for Gmail via MCP
// =======================================================
// Handles alias send, HTML + text, attachments, CRLF, Base64URL-safe
async function buildGmailMime({ to, from, subject, bodyText, bodyHtml = null, attachments = [] }) {
    const boundary = 'mcp-boundary-' + crypto.randomUUID();

    // --- Headers ---
    let mime = '';
    mime += `To: ${to}\r\n`;
    mime += `From: ${from}\r\n`;
    mime += `Subject: =?UTF-8?B?${Buffer.from(subject, 'utf8').toString('base64')}?=\r\n`;
    mime += `MIME-Version: 1.0\r\n`;
    mime += `Content-Type: multipart/mixed; boundary="${boundary}"\r\n\r\n`;

    // --- Text part ---
    mime += `--${boundary}\r\n`;
    mime += `Content-Type: text/plain; charset="UTF-8"\r\n`;
    mime += `Content-Transfer-Encoding: 7bit\r\n\r\n`;
    mime += `${bodyText}\r\n\r\n`;

    // --- HTML part (optional) ---
    if (bodyHtml) {
        mime += `--${boundary}\r\n`;
        mime += `Content-Type: text/html; charset="UTF-8"\r\n`;
        mime += `Content-Transfer-Encoding: 7bit\r\n\r\n`;
        mime += `${bodyHtml}\r\n\r\n`;
    }

    // --- Attachments (optional) ---
    for (const attachment of attachments) {
        let filename;
        let encodedData;
        let mimeType = 'application/octet-stream';

        if (attachment.startsWith('http://') || attachment.startsWith('https://')) {
            // 🔹 Remote file
            console.log(`[ATTACH] Downloading remote file: ${attachment}`);
            const resp = await fetch(attachment);
            if (!resp.ok) throw new Error(`Failed to fetch attachment: ${attachment}`);
            const buf = Buffer.from(await resp.arrayBuffer());
            encodedData = buf.toString('base64');
            const ct = resp.headers.get('content-type');
            if (ct) mimeType = ct;
            filename = path.basename(new URL(attachment).pathname);
        }
        else if (attachment.startsWith('data:')) {
            // 🔹 Already base64 inline (e.g. data URI)
            console.log(`[ATTACH] Using inline data URI`);
            const match = attachment.match(/^data:(.+?);base64,(.+)$/);
            if (match) {
                mimeType = match[1];
                encodedData = match[2];
                filename = `attachment-${Date.now()}`;
            } else {
                console.warn('[ATTACH] Invalid data URI format');
                continue;
            }
        }
        else if (fs.existsSync(attachment)) {
            // 🔹 Local file
            filename = path.basename(attachment);
            const buf = fs.readFileSync(attachment);
            encodedData = buf.toString('base64');
        }
        else {
            console.warn(`[ATTACH] Skipping unknown source: ${attachment}`);
            continue;
        }

        mime += `--${boundary}\r\n`;
        mime += `Content-Type: ${mimeType}; name="${filename}"\r\n`;
        mime += `Content-Disposition: attachment; filename="${filename}"\r\n`;
        mime += `Content-Transfer-Encoding: base64\r\n\r\n`;
        mime += `${encodedData}\r\n\r\n`;
    }



    // --- End boundary ---
    mime += `--${boundary}--\r\n`;

    // --- Force CRLF and Base64URL encoding ---
    const fixedMime = mime.replace(/\r?\n/g, '\r\n').trimEnd() + '\r\n';

    return Buffer.from(fixedMime, 'ascii')
        .toString('base64')
        .replace(/\+/g, '-')
        .replace(/\//g, '_')
        .replace(/=+$/, '');
}


app.post('/nl-command', async (req, res) => {
    // Disabled by default. This is a large, redundant full-power surface — it
    // sends email and reads/searches Gmail via regex NL parsing, duplicating
    // capability already in the /sse tool dispatcher, and it has no callers in
    // the repo. Set MCP_ENABLE_NL_COMMAND=1 to re-enable if you actually use it.
    if ((process.env.MCP_ENABLE_NL_COMMAND || '0') !== '1') {
        return res.status(404).json({ error: 'Not found' });
    }
    try {
        const text = (req.body?.text || '').trim().toLowerCase();
        console.log('[NL COMMAND]', text);

        // --- Helper: simple date phrase parser ---
        function parseDatePhrase(phrase) {
            const now = new Date();
            if (/today/.test(phrase)) return now;
            if (/yesterday/.test(phrase)) return new Date(now.setDate(now.getDate() - 1));
            if (/last week/.test(phrase)) return new Date(now.setDate(now.getDate() - 7));
            if (/last month/.test(phrase)) return new Date(now.setMonth(now.getMonth() - 1));
            if (/this month/.test(phrase)) return new Date(now.getFullYear(), now.getMonth(), 1);
            const parsed = new Date(phrase);
            return isNaN(parsed) ? null : parsed;
        }

        // --- 1️⃣ Check last N emails ---
        if (/check( the)? last \d+ emails?/.test(text)) {
            const count = parseInt(text.match(/last (\d+)/)?.[1] || '5', 10);
            const args = await maybeInjectGmailToken({
                url: `https://gmail.googleapis.com/gmail/v1/users/me/messages?maxResults=${count}`,
                method: 'GET',
                response_type: 'json',
                timeout_ms: 10000,
            });
            const result = await tool_http_fetch(args);
            const messages = result?.data?.messages || [];
            const details = [];

            for (const msg of messages) {
                const detailArgs = await maybeInjectGmailToken({
                    url: `https://gmail.googleapis.com/gmail/v1/users/me/messages/${msg.id}?format=metadata&metadataHeaders=Subject&metadataHeaders=From`,
                    method: 'GET',
                    response_type: 'json',
                });
                const detail = await tool_http_fetch(detailArgs);
                const headers = detail?.data?.payload?.headers || [];
                const subject = headers.find(h => h.name === 'Subject')?.value || '(no subject)';
                const from = headers.find(h => h.name === 'From')?.value || '(unknown sender)';
                details.push({ id: msg.id, from, subject });
            }

            return res.json({ ok: true, command: 'check_last_emails', count, messages: details });
        }

        // --- 2️⃣ Filter / summarize / group emails ---
        else if (/emails? (from|about|with|since|before|after|summary|summarize|group|by)/i.test(text)) {
            const wantSummary = /summary|summarize/.test(text);
            const groupBySender = /by sender/.test(text);
            const groupByTopic = /by topic|by subject/.test(text);

            let q = '';
            if (/from (.+?)(?: since| before| after|$)/i.test(text))
                q = `from:${text.match(/from (.+?)(?: since| before| after|$)/i)[1].trim()}`;
            else if (/about (.+?)(?: since| before| after|$)/i.test(text))
                q = `subject:${text.match(/about (.+?)(?: since| before| after|$)/i)[1].trim()}`;
            else if (/with (.+?)(?: since| before| after|$)/i.test(text))
                q = text.match(/with (.+?)(?: since| before| after|$)/i)[1].trim();

            const sinceMatch = text.match(/since (.+)/i) || text.match(/after (.+)/i);
            const beforeMatch = text.match(/before (.+)/i);
            if (sinceMatch) {
                const d = parseDatePhrase(sinceMatch[1]);
                if (d)
                    q += ` after:${d.getFullYear()}/${(d.getMonth() + 1).toString().padStart(2, "0")}/${d.getDate().toString().padStart(2, "0")}`;
            }
            if (beforeMatch) {
                const d = parseDatePhrase(beforeMatch[1]);
                if (d)
                    q += ` before:${d.getFullYear()}/${(d.getMonth() + 1).toString().padStart(2, "0")}/${d.getDate().toString().padStart(2, "0")}`;
            }

            if (!q) return res.status(400).json({ error: 'Could not parse filter or time range.' });
            console.log(`[FILTER EMAILS] Query: ${q}`);

            // Fetch messages
            let messages = [];
            let pageToken = null;
            const maxPerPage = 100;
            const maxTotal = 300;

            do {
                const args = await maybeInjectGmailToken({
                    url: `https://gmail.googleapis.com/gmail/v1/users/me/messages?q=${encodeURIComponent(q)}&maxResults=${maxPerPage}${pageToken ? `&pageToken=${pageToken}` : ''}`,
                    method: 'GET', response_type: 'json', timeout_ms: 40000
                });
                const result = await tool_http_fetch(args);
                if (result?.data?.messages?.length) messages.push(...result.data.messages);
                pageToken = result?.data?.nextPageToken || null;
                if (pageToken) await new Promise(r => setTimeout(r, 400));
                if (messages.length >= maxTotal) break;
            } while (pageToken);

            if (!messages.length) return res.json({ ok: true, query: q, summary: 'No matching emails found.' });

            // Fetch details
            const details = [];
            for (const msg of messages.slice(0, maxTotal)) {
                try {
                    const detailArgs = await maybeInjectGmailToken({
                        url: `https://gmail.googleapis.com/gmail/v1/users/me/messages/${msg.id}?format=metadata&metadataHeaders=Subject&metadataHeaders=From`,
                        method: 'GET', response_type: 'json', timeout_ms: 15000
                    });
                    const detail = await tool_http_fetch(detailArgs);
                    const headers = detail?.data?.payload?.headers || [];
                    const subject = headers.find(h => h.name === 'Subject')?.value || '(no subject)';
                    const from = headers.find(h => h.name === 'From')?.value || '(unknown sender)';
                    const snippet = detail?.data?.snippet || '';
                    details.push({ id: msg.id, from, subject, snippet });
                } catch (err) {
                    console.error('[FILTER EMAILS] Detail fetch error:', err.message);
                }
            }

            // Group results
            let groups = {};
            if (groupBySender) {
                for (const d of details) {
                    const key = d.from.toLowerCase();
                    if (!groups[key]) groups[key] = [];
                    groups[key].push(d);
                }
            } else if (groupByTopic) {
                function extractTopic(subject) {
                    const words = subject.split(/\s+/).filter(w => w.length > 3);
                    return words[0]?.toLowerCase() || 'misc';
                }
                for (const d of details) {
                    const key = extractTopic(d.subject);
                    if (!groups[key]) groups[key] = [];
                    groups[key].push(d);
                }
            }

            const summaryLines = [];
            if (Object.keys(groups).length) {
                for (const [group, msgs] of Object.entries(groups)) {
                    summaryLines.push(`\n📬 ${group} — ${msgs.length} emails`);
                    for (const m of msgs.slice(0, 5)) summaryLines.push(`  • ${m.subject}`);
                    if (msgs.length > 5) summaryLines.push(`  ... (${msgs.length - 5} more)`);
                }
            } else {
                for (const m of details) summaryLines.push(`• ${m.subject} — ${m.from}`);
            }

            return res.json({ ok: true, query: q, totalFound: messages.length, groups: Object.keys(groups).length || 1, summary: summaryLines.join('\n') });
        }

        // --- 3️⃣ Summarize Gmail conversation threads ---
        else if (/conversation|thread/.test(text)) {
            console.log('[THREAD SUMMARIZE] Intent detected:', text);
            let q = '';
            if (/with (.+?)(?: since| before| after|$)/i.test(text))
                q = `from:${text.match(/with (.+?)(?: since| before| after|$)/i)[1].trim()}`;
            else if (/about (.+?)(?: since| before| after|$)/i.test(text))
                q = `subject:${text.match(/about (.+?)(?: since| before| after|$)/i)[1].trim()}`;
            else if (/conversation (.+)/i.test(text))
                q = text.match(/conversation (.+)/i)[1].trim();

            const sinceMatch = text.match(/since (.+)/i) || text.match(/after (.+)/i);
            const beforeMatch = text.match(/before (.+)/i);
            if (sinceMatch) {
                const d = parseDatePhrase(sinceMatch[1]);
                if (d) q += ` after:${d.getFullYear()}/${(d.getMonth() + 1).toString().padStart(2, "0")}/${d.getDate().toString().padStart(2, "0")}`;
            }
            if (beforeMatch) {
                const d = parseDatePhrase(beforeMatch[1]);
                if (d) q += ` before:${d.getFullYear()}/${(d.getMonth() + 1).toString().padStart(2, "0")}/${d.getDate().toString().padStart(2, "0")}`;
            }

            if (!q) return res.status(400).json({ error: 'Could not parse conversation filter.' });

            // Fetch messages -> group by threadId
            let messages = [];
            let pageToken = null;
            const maxPerPage = 100;
            const maxTotal = 200;
            do {
                const args = await maybeInjectGmailToken({
                    url: `https://gmail.googleapis.com/gmail/v1/users/me/messages?q=${encodeURIComponent(q)}&maxResults=${maxPerPage}${pageToken ? `&pageToken=${pageToken}` : ''}`,
                    method: 'GET', response_type: 'json', timeout_ms: 40000
                });
                const result = await tool_http_fetch(args);
                if (result?.data?.messages?.length) messages.push(...result.data.messages);
                pageToken = result?.data?.nextPageToken || null;
                if (pageToken) await new Promise(r => setTimeout(r, 400));
                if (messages.length >= maxTotal) break;
            } while (pageToken);
            if (!messages.length) return res.json({ ok: true, query: q, summary: 'No matching conversations found.' });

            const threads = {};
            for (const msg of messages) {
                const tid = msg.threadId;
                if (!threads[tid]) threads[tid] = [];
                threads[tid].push(msg.id);
            }

            const threadSummaries = [];
            for (const [threadId] of Object.entries(threads)) {
                try {
                    const threadArgs = await maybeInjectGmailToken({
                        url: `https://gmail.googleapis.com/gmail/v1/users/me/threads/${threadId}`,
                        method: 'GET', response_type: 'json', timeout_ms: 40000
                    });
                    const thread = await tool_http_fetch(threadArgs);
                    const msgs = thread?.data?.messages || [];
                    const subject = msgs[0]?.payload?.headers?.find(h => h.name === 'Subject')?.value || '(no subject)';
                    const participants = Array.from(new Set(
                        msgs.flatMap(m => (m.payload?.headers || [])
                            .filter(h => ['From', 'To', 'Cc'].includes(h.name))
                            .map(h => h.value))
                    ));
                    const snippets = msgs.map(m => m.snippet).filter(Boolean).join('\n');
                    threadSummaries.push({ threadId, subject, participants, messageCount: msgs.length, summary: snippets.slice(0, 2000) });
                } catch (err) {
                    console.error('[THREAD SUMMARY ERROR]', err.message);
                }
            }

            return res.json({ ok: true, query: q, threadCount: threadSummaries.length, threads: threadSummaries });
        }

        // --- 4️⃣ Send email with optional attachments & alias support ---
        else if (/send email|compose email|draft email/.test(text)) {
            console.log('[SEND EMAIL]', text);

            // Extract email fields from natural language
            const toMatch = text.match(/to ([^\s]+@[^\s]+)/i);
            const subjectMatch = text.match(/subject (.+?)(?: with| including| and|$)/i);
            const bodyMatch = text.match(/(?:saying|body|content|message) (.+)/i);
            const aliasMatch = text.match(/from ([^\s]+@[^\s]+)/i);  // 👈 Detect alias

            const to = toMatch ? toMatch[1] : null;
            const subject = subjectMatch ? subjectMatch[1] : 'No subject';
            const bodyText = bodyMatch ? bodyMatch[1] : 'Hello!';
            const sendAs = aliasMatch ? aliasMatch[1] : process.env.SIGNATURE_EMAIL; // 👈 default Gmail

            if (!to) return res.status(400).json({ error: 'Missing recipient (to:)' });

            // Optional attachment path (supports local file)
            const attachmentPaths = [];
            const attachMatch = text.match(/attach(ed|ment)? (.+)/i);
            if (attachMatch) {
                const pathStr = attachMatch[2];
                if (fs.existsSync(pathStr)) attachmentPaths.push(pathStr);
            }

            // --- Build RFC-compliant MIME message ---
            const encodedMessage = await buildGmailMime({
                to,
                from: sendAs,
                subject,
                bodyText,
                bodyHtml: `<p>${bodyText}</p>`,      // 👈 adds HTML version automatically
                attachments: attachmentPaths
            });


            // Optional manual approval lock
            const LOCK_FILE = '/opt/supabase-mcp/secrets/send_lock.flag';
            if (fs.existsSync(LOCK_FILE)) {
                const args = await maybeInjectGmailToken({
                    url: 'https://gmail.googleapis.com/gmail/v1/users/me/drafts',
                    method: 'POST',
                    body: {
                        sendAsEmail: sendAs,        // 👈 tells Gmail which alias to use
                        message: { raw: encodedMessage },
                    },
                    response_type: 'json'
                });
                const result = await tool_http_fetch(args);
                return res.json({
                    ok: true,
                    status: 'draft_created',
                    from: sendAs,
                    message: 'Manual approval required before sending.',
                    draft: result?.data,
                });
            }

            // --- Send directly using native fetch (bypass MCP connector) ---
            try {
                console.log('[GMAIL SEND] Sending via direct Gmail API...');

                const tokenData = JSON.parse(fs.readFileSync('/opt/supabase-mcp/secrets/gmail_token.json', 'utf8'));
                const accessToken = tokenData.access_token || tokenData.token;

                const gmailResponse = await fetch("https://gmail.googleapis.com/gmail/v1/users/me/messages/send", {
                    method: "POST",
                    headers: {
                        "Authorization": `Bearer ${accessToken}`,
                        "Content-Type": "application/json"
                    },
                    body: JSON.stringify({
                        sendAsEmail: sendAs,
                        message: { raw: encodedMessage }
                    })
                });


                if (!gmailResponse.ok) {
                    const errText = await gmailResponse.text();
                    console.error("[GMAIL SEND ERROR]", gmailResponse.status, errText);
                    return res.status(400).json({
                        ok: false,
                        error: `Gmail API returned ${gmailResponse.status}`,
                        details: errText
                    });
                }

                const result = await gmailResponse.json();
                console.log('[GMAIL SEND SUCCESS]', result.id);

                return res.json({
                    ok: true,
                    status: "sent",
                    from: sendAs,
                    messageId: result.id,
                    threadId: result.threadId
                });

            } catch (error) {
                console.error("[GMAIL SEND ERROR]", error);
                return res.status(500).json({ ok: false, error: error.message });
            }

        }


        // --- 5️⃣ Reply to an existing email or thread ---
        else if (/reply to/i.test(text)) {
            console.log('[REPLY EMAIL]', text);
            const bodyMatch = text.match(/saying (.+)/i);
            const replyText = bodyMatch ? bodyMatch[1].trim() : '(no message)';
            const targetMatch = text.match(/reply to (.+?)(?: saying|$)/i);
            const targetQuery = targetMatch ? targetMatch[1].trim() : null;
            if (!targetQuery) return res.status(400).json({ error: 'Could not determine which email to reply to.' });

            const searchArgs = await maybeInjectGmailToken({
                url: `https://gmail.googleapis.com/gmail/v1/users/me/messages?q=${encodeURIComponent(targetQuery)}&maxResults=1`,
                method: 'GET', response_type: 'json'
            });
            const searchRes = await tool_http_fetch(searchArgs);
            const msg = searchRes?.data?.messages?.[0];
            if (!msg) return res.json({ ok: false, message: 'No matching email found to reply to.' });

            const msgId = msg.id;
            const detailArgs = await maybeInjectGmailToken({
                url: `https://gmail.googleapis.com/gmail/v1/users/me/messages/${msgId}?format=metadata&metadataHeaders=Message-ID&metadataHeaders=Subject&metadataHeaders=From&metadataHeaders=To`,
                method: 'GET', response_type: 'json'
            });
            const detail = await tool_http_fetch(detailArgs);
            const headers = detail?.data?.payload?.headers || [];
            const subject = headers.find(h => h.name === 'Subject')?.value || '(no subject)';
            const from = headers.find(h => h.name === 'From')?.value || '(unknown sender)';
            const messageIdHeader = headers.find(h => h.name === 'Message-ID')?.value || null;
            const threadId = detail?.data?.threadId;
            if (!messageIdHeader || !threadId) return res.json({ ok: false, message: 'Missing headers for reply.' });

            const boundary = 'mcp-reply-' + Date.now();
            let mime = `To: ${from}\r\nSubject: Re: ${subject}\r\nIn-Reply-To: ${messageIdHeader}\r\nReferences: ${messageIdHeader}\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset="UTF-8"\r\n\r\n${replyText}\r\n`;

            const encodedMessage = Buffer.from(mime).toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
            const LOCK_FILE = '/opt/supabase-mcp/secrets/send_lock.flag';
            if (fs.existsSync(LOCK_FILE)) {
                const args = await maybeInjectGmailToken({
                    url: 'https://gmail.googleapis.com/gmail/v1/users/me/drafts',
                    method: 'POST', body: { message: { raw: encodedMessage, threadId } }, response_type: 'json'
                });
                const result = await tool_http_fetch(args);
                return res.json({ ok: true, status: 'draft_created', threadId, subject, replyText, message: 'Manual approval required before sending.', draft: result?.data });
            }

            const args = await maybeInjectGmailToken({
                url: 'https://gmail.googleapis.com/gmail/v1/users/me/messages/send',
                method: 'POST', body: { raw: encodedMessage, threadId }, response_type: 'json'
            });
            const result = await tool_http_fetch(args);
            return res.json({ ok: true, status: 'reply_sent', threadId, subject, to: from, message: result?.data });
        }

        else {
            return res.json({ ok: false, message: 'Unrecognized natural language command.' });
        }

    } catch (err) {
        console.error('[NL COMMAND ERROR]', err);
        res.status(500).json({ error: err.message });
    }
});
/* ========================= End Natural Language Command Handler ========================= */


app.use((err, req, res, next) => {
    console.error('[UNCAUGHT ERROR]', err);
    if (!res.headersSent) {
        res.status(500).json({
            error: 'Internal Server Error',
            message: err.message,
            stack: process.env.NODE_ENV !== 'production' ? err.stack || null : null
        });
    }
});


/* ========================= Start server ========================= */

// Log unhandled promise rejections but keep the service up;
// only uncaughtException is fatal
process.on('unhandledRejection', (reason, promise) => {
    console.error('[UNHANDLED REJECTION] at:', promise, 'reason:', reason);
});

// Catch uncaught exceptions
process.on('uncaughtException', (err) => {
    console.error('[FATAL] Uncaught Exception:', err);
    process.exit(1);
});

// Catch graceful exit signals
process.on('exit', (code) => {
    console.error(`[EXIT] Node process exiting with code ${code}`);
}); 
